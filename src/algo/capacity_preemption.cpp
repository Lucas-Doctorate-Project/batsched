#include "capacity_preemption.hpp"

#include "../pempek_assert.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <loguru.hpp>
#include <stdexcept>

namespace
{
double checkpoint_cost_option(const rapidjson::Document &options)
{
    if (!options.HasMember("checkpoint_cost_seconds"))
        return 0;
    const auto &value = options["checkpoint_cost_seconds"];
    if (!value.IsNumber() || !std::isfinite(value.GetDouble()) || value.GetDouble() < 0)
        throw std::invalid_argument("capacity_preemption requires a finite nonnegative checkpoint_cost_seconds");
    return value.GetDouble();
}

bool is_enabled(const rapidjson::Value &batsim_config, const char *name)
{
    return batsim_config.HasMember(name) && batsim_config[name].IsBool() && batsim_config[name].GetBool();
}
}

CapacityPreemption::CapacityPreemption(Workload *workload, SchedulingDecision *decision, Queue *queue,
    ResourceSelector *selector, double rjms_delay, rapidjson::Document *options)
    : CapacityWithholding(workload, decision, queue, selector, rjms_delay, options)
    , _checkpoint_cost(checkpoint_cost_option(*options))
    , _splitter(_checkpoint_cost)
    , _dirty_until(-std::numeric_limits<double>::infinity())
    , _requested_block_begin(-std::numeric_limits<double>::infinity())
{
    // With the blocks ahead withheld, no job runs into a block and there is nothing to pause
    if (options->HasMember("plan_ahead"))
        throw std::invalid_argument("capacity_preemption only withholds the block in progress and takes no plan_ahead");
    _plan_ahead = false;
}

void CapacityPreemption::on_simulation_start(double date, const rapidjson::Value &batsim_config)
{
    if (!is_enabled(batsim_config, "dynamic-jobs-enabled")
        || !is_enabled(batsim_config, "profiles-forwarded-on-submission"))
        throw std::runtime_error(
            "capacity_preemption requires Batsim with --enable-dynamic-jobs and --forward-profiles-on-submission");
    CapacityWithholding::on_simulation_start(date, batsim_config);
}

void CapacityPreemption::on_job_profile(const std::string &job_id, const rapidjson::Value &profile)
{
    _splitter.remember_profile(job_id, profile);
}

void CapacityPreemption::on_job_progress(const std::string &job_id, double progress)
{
    _killed_jobs.at(job_id).stop.progress = progress;
}

// ---------------------------------------------------------------------------------------------------------------
// The event, inside EASY: paused jobs move first, then EASY-CC withholds nodes and EASY starts jobs in the rest.

void CapacityPreemption::on_schedule_present_updated(double date)
{
    hold_killed_jobs(date);
    resume_paused_jobs(date);
    if (const Block *block = enter_block(date))
        pause_excess(*block, date);

    request_wake_up_at_next_block(date);
    finish_registration_after_last_job(date);
    CapacityWithholding::on_schedule_present_updated(date);
}

// ---------------------------------------------------------------------------------------------------------------
// When a block begins: choose the running jobs that pause, and ask Batsim to kill them.

/** The block that began since the last event, or null. The plan issued at midnight cuts a block in progress there, and
 * what remains of it is not a new block. */
const CapacityWithholding::Block *CapacityPreemption::enter_block(double date)
{
    const Block *block = find_block_in_progress(date);
    const bool just_began = block != nullptr && block->begin >= _dirty_until;
    _dirty_until = block != nullptr ? block->end : date;
    return just_began ? block : nullptr;
}

/** Killed jobs keep their nodes in the schedule until Batsim answers. No job starts meanwhile, because with an excess
 * all the free nodes are withheld. */
void CapacityPreemption::pause_excess(const Block &block, double date)
{
    if (!is_worth_pausing(block, date))
        return;

    _killed_jobs.clear();
    std::vector<std::string> job_ids;
    for (const auto &chosen : choose_jobs_to_pause(block, date))
    {
        _killed_jobs[chosen.job->id] = chosen;
        job_ids.push_back(chosen.job->id);
    }
    if (job_ids.empty())
        return;
    _decision->add_kill_job(job_ids, date);
    request_wake_up_at_block_end(block.end, date);
}

/** An hour paused saves about premium hours of the day's mean intensity, and the stop costs checkpoint_cost of it. */
bool CapacityPreemption::is_worth_pausing(const Block &block, double date) const
{
    return block.premium * (block.end - date) > _checkpoint_cost;
}

/** From the shortest walltime to the longest, every job that fits in the excess left by the jobs before it. */
std::vector<CapacityPreemption::RunningJob> CapacityPreemption::choose_jobs_to_pause(
    const Block &block, double date) const
{
    int excess = count_excess_nodes(block);
    std::vector<RunningJob> chosen;
    for (const auto &candidate : find_pausable_jobs(block.end, date))
    {
        if (candidate.job->nb_requested_resources > excess)
            continue;
        excess -= candidate.job->nb_requested_resources;
        chosen.push_back(candidate);
    }
    return chosen;
}

/** How many nodes are in use above the cap of the block. Not positive when the withheld nodes are already free. */
int CapacityPreemption::count_excess_nodes(const Block &block) const
{
    return compute_withheld_nodes(block) - _schedule.begin()->nb_available_machines;
}

/** The deferrable running jobs with walltime left to cover the pause, by walltime and then by id. */
std::vector<CapacityPreemption::RunningJob> CapacityPreemption::find_pausable_jobs(
    double resume_date, double date) const
{
    std::vector<RunningJob> pausable;
    for (const auto &allocation : _schedule.begin()->allocated_jobs) // ordered by id
    {
        const auto running = describe_running_job(allocation.first, allocation.second, resume_date, date);
        if (running.job->deferrable && running.stop.walltime_left >= resume_date - date)
            pausable.push_back(running);
    }
    std::stable_sort(pausable.begin(), pausable.end(),
        [](const RunningJob &a, const RunningJob &b) { return a.job->walltime < b.job->walltime; });
    return pausable;
}

/** The schedule holds a running job until the end of its walltime, plus the RJMS delay that batsched adds to it. */
double CapacityPreemption::find_planned_end(const Job *job) const
{
    Rational planned_end = _schedule.begin()->end;
    for (auto slice = _schedule.begin(); slice != _schedule.end() && slice->allocated_jobs.count(job) == 1; ++slice)
        planned_end = slice->end;
    return double(planned_end);
}

CapacityPreemption::RunningJob CapacityPreemption::describe_running_job(
    const Job *job, const IntervalSet &nodes, double resume_date, double date) const
{
    const double time_left = find_planned_end(job) - date;
    JobStop stop;
    stop.elapsed = double(job->walltime) - time_left;
    stop.walltime_left = time_left - _rjms_delay;
    stop.progress = 0; // Batsim tells it after the kill
    return { job, nodes, stop, resume_date };
}

// ---------------------------------------------------------------------------------------------------------------
// When Batsim confirms the kill, at the same date: what is left of each job waits for the end of the block.

/** The rest of a job runs past the end that the job had asked for, where the head may have been reserved. EASY-CC
 * dropped that reservation as the event began, so the paused jobs are placed before the head. */
void CapacityPreemption::hold_killed_jobs(double date)
{
    if (_jobs_killed_recently.empty())
        return;
    for (const auto &job_id : _jobs_killed_recently)
        hold_rest_of(_killed_jobs.at(job_id), date);
}

void CapacityPreemption::hold_rest_of(const RunningJob &killed, double date)
{
    if (killed.stop.progress >= 1) // it ended at the date of the kill
        return;
    const Job *remainder = register_job(_splitter.split(*killed.job, killed.stop, date), date);
    _paused_jobs.push_back({ remainder, killed.nodes, killed.resume_date });
    reserve_nodes(_paused_jobs.back());
    log_pause(killed, date);
}

/** Batsim does not submit back a job that the scheduler registers, so it is added to the workload here. */
const Job *CapacityPreemption::register_job(const JobRemainder &remainder, double date)
{
    _decision->add_submit_profile(remainder.workload_name, remainder.name, remainder.profile_json, date);
    _decision->add_submit_job(remainder.workload_name, remainder.name, remainder.name, remainder.job_json,
        remainder.profile_json, date, false);
    _workload->add_job_from_json_description_string(remainder.job_json, remainder.id(), date);
    return (*_workload)[remainder.id()];
}

void CapacityPreemption::reserve_nodes(const PausedJob &paused)
{
    LimitedRangeResourceSelector same_nodes(paused.nodes);
    const auto reservation
        = _schedule.add_job_first_fit_after_time(paused.remainder, paused.resume_date, &same_nodes);
    PPK_ASSERT_ERROR(reservation.begin == Rational(paused.resume_date), "The nodes of the paused job '%s' are taken",
        paused.remainder->id.c_str());
}

/** One JSON record per pause, which the analysis reads. */
void CapacityPreemption::log_pause(const RunningJob &killed, double date) const
{
    LOG_F(INFO, R"({"event":"pause","date":%.17g,"resume":%.17g,"job":"%s","nodes":%d,"checkpoint_cost":%.17g})", date,
        killed.resume_date, killed.job->id.c_str(), killed.job->nb_requested_resources, _checkpoint_cost);
}

// ---------------------------------------------------------------------------------------------------------------
// When the block ends: paused jobs start again before EASY looks at the queue.

void CapacityPreemption::resume_paused_jobs(double date)
{
    std::vector<PausedJob> still_paused;
    for (const auto &paused : _paused_jobs)
    {
        if (paused.resume_date <= date)
            resume(paused, date);
        else
            still_paused.push_back(paused);
    }
    _paused_jobs = still_paused;
}

/** The job is placed again from now, so that the first slice of the schedule includes it, as EASY does with a head. */
void CapacityPreemption::resume(const PausedJob &paused, double date)
{
    LimitedRangeResourceSelector same_nodes(paused.nodes);
    _schedule.remove_job(paused.remainder);
    const auto start = _schedule.add_job_first_fit(paused.remainder, &same_nodes);
    PPK_ASSERT_ERROR(start.started_in_first_slice, "The nodes of the paused job '%s' are still in use",
        paused.remainder->id.c_str());
    _decision->add_execute_job(paused.remainder->id, start.used_machines, date);
}

// ---------------------------------------------------------------------------------------------------------------
// What Batsim needs to know: when to wake the scheduler up, and when no other job will be registered.

/** Jobs only pause at an event, so a block needs one at its beginning. With no job left, no wake-ups. */
void CapacityPreemption::request_wake_up_at_next_block(double date)
{
    const Block *next = find_next_block(date);
    if (next == nullptr || next->begin == _requested_block_begin || !has_jobs())
        return;
    _requested_block_begin = next->begin;
    _decision->add_call_me_later(next->begin, date);
}

/** Batsim only ends the simulation once the scheduler says that it will register no other job. */
void CapacityPreemption::finish_registration_after_last_job(double date)
{
    if (_registration_finished || !_no_more_static_job_to_submit_received || has_jobs())
        return;
    _registration_finished = true;
    _decision->add_scheduler_finished_submitting_jobs(date);
}

/** Whether any job waits, runs or is paused. */
bool CapacityPreemption::has_jobs() const
{
    return !_queue->is_empty() || !_paused_jobs.empty() || !_schedule.begin()->allocated_jobs.empty();
}
