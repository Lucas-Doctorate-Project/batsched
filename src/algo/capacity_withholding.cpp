#include "capacity_withholding.hpp"
#include "decision_signal.hpp"
#include "forecast_mode.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <loguru.hpp>
#include <numeric>
#include <stdexcept>

namespace
{
constexpr double day = 86400;

std::string required_string(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name) || !options[name].IsString())
        throw std::invalid_argument(std::string("capacity_withholding requires a string ") + name);
    return options[name].GetString();
}

int withheld_nodes_option(const rapidjson::Document &options)
{
    if (!options.HasMember("withheld_nodes"))
        return 0;
    if (!options["withheld_nodes"].IsUint())
        throw std::invalid_argument("capacity_withholding requires a nonnegative integer withheld_nodes");
    return options["withheld_nodes"].GetUint();
}

double dirty_fraction_option(const rapidjson::Document &options)
{
    if (!options.HasMember("dirty_fraction"))
        return 0.25;
    const auto &value = options["dirty_fraction"];
    if (!value.IsNumber() || !(value.GetDouble() > 0) || value.GetDouble() > 1)
        throw std::invalid_argument("capacity_withholding requires dirty_fraction in (0, 1]");
    return value.GetDouble();
}

bool plan_ahead_option(const rapidjson::Document &options)
{
    if (!options.HasMember("plan_ahead"))
        return true;
    if (!options["plan_ahead"].IsBool())
        throw std::invalid_argument("capacity_withholding requires a boolean plan_ahead");
    return options["plan_ahead"].GetBool();
}

double start_of_day(double date)
{
    return std::floor(date / day) * day;
}

/** The round(dirty_fraction * n) slots with the highest forecast. The earliest of equal slots is dirtier. */
std::vector<bool> find_dirty_slots(const std::vector<double> &forecast, double dirty_fraction)
{
    std::vector<size_t> order(forecast.size());
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) { return forecast[a] > forecast[b]; });

    std::vector<bool> dirty(forecast.size(), false);
    const auto nb_dirty = std::lround(dirty_fraction * forecast.size());
    for (long i = 0; i < nb_dirty; ++i)
        dirty[order[i]] = true;
    return dirty;
}

/** The first clean slot after the dirty stretch that starts at first, or the end of the day. */
size_t find_stretch_end(const std::vector<bool> &dirty, size_t first)
{
    size_t stop = first;
    while (stop < dirty.size() && dirty[stop])
        ++stop;
    return stop;
}
}

CapacityWithholding::CapacityWithholding(Workload *workload, SchedulingDecision *decision, Queue *queue,
    ResourceSelector *selector, double rjms_delay, rapidjson::Document *options)
    : EasyBackfilling(workload, decision, queue, selector, rjms_delay, options)
    , _trace(required_string(*options, "intensity_trace"), required_string(*options, "intensity_zone"))
    , _property(select_decision_signal(*options, _trace))
    , _previous_day(uses_previous_day(*options, false))
    , _withheld_nodes(withheld_nodes_option(*options))
    , _dirty_fraction(dirty_fraction_option(*options))
    , _plan_ahead(plan_ahead_option(*options))
    , _step(_trace.get_sampling_period(_property))
    , _issued(std::numeric_limits<double>::quiet_NaN())
{
    check_trace_grid();
}

void CapacityWithholding::check_trace_grid() const
{
    if (!std::isfinite(_step) || _step <= 0 || std::fmod(day, _step) != 0)
        throw std::invalid_argument("capacity_withholding requires a regular " + _property + " grid dividing 24 hours");
}

// ---------------------------------------------------------------------------------------------------------------
// The event: clear the last withholding, plan the day if it is new, and let EASY run (it calls back below).

void CapacityWithholding::make_decisions(
    double date, SortableJobOrder::UpdateInformation *update_info, SortableJobOrder::CompareInformation *compare_info)
{
    if (_withheld_nodes == 0)
        return EasyBackfilling::make_decisions(date, update_info, compare_info);

    remove_fake_jobs();
    const bool block_ended = forget_passed_block_ends(date);
    const bool reservation_dropped = drop_stale_reservations(date);
    const bool plan_issued = issue_plan_on_new_day(date);
    // capacity that came back without a job ending: EASY would only try the new arrivals otherwise
    _capacity_returned = block_ended || reservation_dropped || plan_issued;
    EasyBackfilling::make_decisions(date, update_info, compare_info);
}

/** Fake jobs are rebuilt at every event. update_first_slice rejects a first slice that ended in the past, as an
 * old fake job's may have. */
void CapacityWithholding::remove_fake_jobs()
{
    for (const auto &job : _fake_jobs)
        _schedule.remove_job(job.get());
    _fake_jobs.clear();
}

/** Whether a block ended since the last event, which returns its withheld nodes to the waiting jobs. */
bool CapacityWithholding::forget_passed_block_ends(double date)
{
    const auto passed = _pending_block_ends.upper_bound(date);
    const bool any_passed = passed != _pending_block_ends.begin();
    _pending_block_ends.erase(_pending_block_ends.begin(), passed);
    return any_passed;
}

/** EASY skips the traversal when withheld nodes leave none free, so the head may keep a start that passed without
 * an event (the walltime end of a job that ended early). Its reservation is dropped, to be placed again from now. */
bool CapacityWithholding::drop_stale_reservations(double date)
{
    if (_schedule.begin()->end >= date)
        return false;
    for (auto it = _queue->begin(); it != _queue->end(); ++it)
        _schedule.remove_job_if_exists((*it)->job);
    return true;
}

// ---------------------------------------------------------------------------------------------------------------
// The day-ahead plan: at the first event of each day, the dirty blocks of that day and the next.

bool CapacityWithholding::issue_plan_on_new_day(double date)
{
    const double today = start_of_day(date);
    if (today == _issued)
        return false;
    _issued = today;
    _blocks.clear();
    plan_day(today);
    plan_day(today + day);
    log_plan();
    return true;
}

/** Appends the dirty blocks of one day. Only a known-future plan for tomorrow may run past the trace's end. */
void CapacityWithholding::plan_day(double day_begin)
{
    const auto forecast = forecast_day(day_begin);
    if (!forecast.empty())
        return append_dirty_blocks(find_dirty_slots(forecast, _dirty_fraction), day_begin);

    if (_previous_day || day_begin == _issued)
        throw std::runtime_error(
            "capacity_withholding: no " + _property + " forecast for the day at " + std::to_string(day_begin));
    LOG_F(WARNING, "capacity_withholding: trace ends before %.17g, no plan for that day", day_begin);
}

/** One value per trace step of the day, or none if the trace does not cover it. The known future reads the day itself.
 * The previous day repeats the 24 h of complete samples before the issue, for today and for tomorrow. */
std::vector<double> CapacityWithholding::forecast_day(double day_begin) const
{
    const double source = _previous_day ? _issued - day : day_begin;
    if (!_trace.covers(_property, source, source + day))
        return {};
    std::vector<double> forecast;
    for (double offset = 0; offset < day; offset += _step)
        forecast.push_back(_trace.get_value(source + offset, _property));
    return forecast;
}

/** Each stretch of contiguous dirty slots makes one block. */
void CapacityWithholding::append_dirty_blocks(const std::vector<bool> &dirty, double day_begin)
{
    for (size_t slot = 0; slot < dirty.size(); ++slot)
    {
        if (!dirty[slot])
            continue;
        const size_t stop = find_stretch_end(dirty, slot);
        append_block(day_begin + slot * _step, day_begin + stop * _step);
        slot = stop; // clean, or the end of the day
    }
}

/** A block that starts where the last one ends, at midnight, extends it. */
void CapacityWithholding::append_block(double begin, double end)
{
    if (!_blocks.empty() && _blocks.back().end == begin)
        _blocks.back().end = end;
    else
        _blocks.push_back({ begin, end });
}

/** [[begin,end],...] in whole seconds, as the analysis reads it from the plan log. */
std::string CapacityWithholding::format_blocks_json() const
{
    std::string json;
    for (const auto &block : _blocks)
        json += (json.empty() ? "[" : ",[") + std::to_string(static_cast<long long>(block.begin)) + ","
            + std::to_string(static_cast<long long>(block.end)) + "]";
    return "[" + json + "]";
}

void CapacityWithholding::log_plan() const
{
    const char *mode = _plan_ahead ? "" : R"(,"plan_ahead":false)";
    LOG_F(INFO, R"({"event":"capacity_blocks","issued":%.17g,"withheld_nodes":%d,"blocks":%s%s})", _issued,
        _withheld_nodes, format_blocks_json().c_str(), mode);
}

// ---------------------------------------------------------------------------------------------------------------
// Inside EASY, right after it moved the schedule's present: fake jobs fill the withheld nodes of the blocks in force.

void CapacityWithholding::on_schedule_present_updated(double date)
{
    if (_withheld_nodes == 0)
        return;
    const int nodes = update_withheld_nodes();
    if (nodes == 0)
        return;
    for (const auto &block : _blocks)
    {
        if (!is_withheld_at(block, date))
            continue;
        withhold(Rational(std::max(block.begin, date)), Rational(block.end), nodes);
        request_wake_up_at_block_end(block.end, date);
    }
}

/** Every block ahead counts, so that walltimes plan around it, or only the one in progress without plan_ahead. */
bool CapacityWithholding::is_withheld_at(const Block &block, double date) const
{
    const bool in_progress = block.begin <= date;
    return block.end > date && (in_progress || _plan_ahead);
}

/** r_eff for this event. Fewer withheld nodes than at the last event return capacity to the waiting jobs. */
int CapacityWithholding::update_withheld_nodes()
{
    const int nodes = compute_withheld_nodes();
    _capacity_returned = _capacity_returned || nodes < _last_withheld;
    _last_withheld = nodes;
    return nodes;
}

/** r_eff = min(r, N - head nodes), or none while a non-deferrable job waits. A head wider than N - r shrinks the
 * cap, so it can always start once the running jobs end. */
int CapacityWithholding::compute_withheld_nodes() const
{
    const Job *head = _queue->first_job_or_nullptr();
    if (head == nullptr)
        return std::min(_withheld_nodes, _nb_machines);
    if (has_non_deferrable_job_waiting())
        return 0;
    return std::max(0, std::min(_withheld_nodes, _nb_machines - head->nb_requested_resources));
}

bool CapacityWithholding::has_non_deferrable_job_waiting() const
{
    for (auto it = _queue->begin(); it != _queue->end(); ++it)
        if (!(*it)->job->deferrable)
            return true;
    return false;
}

/** Takes up to nodes free nodes in [begin, end), with one fake job per slice of the schedule, since a job keeps the
 * same machines in every slice it spans. Where running jobs leave fewer free, it takes what is free. */
void CapacityWithholding::withhold(Rational begin, Rational end, int nodes)
{
    for (auto slice = _schedule.begin(); slice != _schedule.end() && slice->begin < end; ++slice)
    {
        const int free_nodes = std::min(nodes, slice->nb_available_machines);
        // a split without a fake job would outlive it, and update_first_slice cannot pass a stale boundary
        if (slice->end <= begin || free_nodes == 0)
            continue;
        slice = isolate_slice_part(slice, begin, end);
        fill_with_fake_job(slice, free_nodes);
    }
}

/** Splits the slice at begin and end, when they fall inside it, and returns the part between them. */
Schedule::TimeSliceIterator CapacityWithholding::isolate_slice_part(
    Schedule::TimeSliceIterator slice, Rational begin, Rational end)
{
    Schedule::TimeSliceIterator before, after;
    _schedule.split_slice(slice, begin, before, slice);
    _schedule.split_slice(slice, end, slice, after);
    return slice;
}

/** A fake job on the lowest-numbered free nodes of the slice. The schedule orders jobs by id, hence a unique one. */
void CapacityWithholding::fill_with_fake_job(Schedule::TimeSliceIterator slice, int nodes)
{
    auto job = std::make_unique<Job>();
    job->id = "fakejob_capacity_" + std::to_string(_fake_job_count++);
    job->nb_requested_resources = nodes;
    job->walltime = slice->length;
    const IntervalSet machines = slice->available_machines.left(nodes);
    slice->available_machines -= machines;
    slice->nb_available_machines -= nodes;
    slice->allocated_jobs[job.get()] = machines;
    _fake_jobs.push_back(std::move(job));
}

/** Withheld capacity only reaches waiting jobs at an event. With none waiting, no wake-ups past the workload. */
void CapacityWithholding::request_wake_up_at_block_end(double block_end, double date)
{
    if (!_queue->is_empty() && _pending_block_ends.insert(block_end).second)
        _decision->add_call_me_later(block_end, date);
}

// ---------------------------------------------------------------------------------------------------------------
// While EASY runs: whether the jobs blocked at earlier events get another chance.

bool CapacityWithholding::must_traverse_whole_queue() const
{
    return EasyBackfilling::must_traverse_whole_queue() || _capacity_returned || head_lacks_reservation();
}

/** A head whose reservation was dropped must be placed again before anything backfills. */
bool CapacityWithholding::head_lacks_reservation() const
{
    const Job *head = _queue->first_job_or_nullptr();
    return head != nullptr && !_schedule.contains_job(head);
}
