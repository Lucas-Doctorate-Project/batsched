#include "greenfilling.hpp"
#include "decision_signal.hpp"

#include <cmath>
#include <loguru.hpp>
#include <stdexcept>

#include "../pempek_assert.hpp"

using namespace std;

namespace
{
constexpr double day = 86400;

bool past_day_mean_option(const rapidjson::Document & options)
{
    if (!options.HasMember("backfill_reference"))
        return false;
    const auto & value = options["backfill_reference"];
    if (value.IsString())
    {
        const string reference = value.GetString();
        if (reference == "past_day_mean")
            return true;
        if (reference == "moving_average")
            return false;
    }
    throw invalid_argument("greenfilling: backfill_reference must be moving_average or past_day_mean");
}

double exempt_walltime_option(const rapidjson::Document & options)
{
    if (!options.HasMember("exempt_walltime_seconds"))
        return 0;
    const auto & value = options["exempt_walltime_seconds"];
    if (!value.IsNumber() || !isfinite(value.GetDouble()) || value.GetDouble() < 0)
        throw invalid_argument("greenfilling: exempt_walltime_seconds must be finite and nonnegative");
    return value.GetDouble();
}
}

Greenfilling::Greenfilling(Workload * workload,
                           SchedulingDecision * decision,
                           Queue * queue,
                           ResourceSelector * selector,
                           double rjms_delay,
                           rapidjson::Document * variant_options) :
    EasyBackfilling(workload, decision, queue, selector, rjms_delay, variant_options)
{
    PPK_ASSERT_ERROR(variant_options->HasMember("intensity_trace"),
                     "Greenfilling: required option 'intensity_trace' (CSV path) is missing");
    PPK_ASSERT_ERROR((*variant_options)["intensity_trace"].IsString(),
                     "Greenfilling: option 'intensity_trace' must be a string");
    string intensity_trace = (*variant_options)["intensity_trace"].GetString();

    PPK_ASSERT_ERROR(variant_options->HasMember("intensity_zone"),
                     "Greenfilling: required option 'intensity_zone' is missing");
    PPK_ASSERT_ERROR((*variant_options)["intensity_zone"].IsString(),
                     "Greenfilling: option 'intensity_zone' must be a string");
    string intensity_zone = (*variant_options)["intensity_zone"].GetString();

    _intensity_source = std::make_unique<CSV_Parser>(intensity_trace, intensity_zone);

    _signal_property = select_decision_signal(*variant_options, *_intensity_source, true);
    _signal_name = _signal_property.substr(0, _signal_property.find('_'));

    if (variant_options->HasMember("smoothing_factor"))
        _smoothing_factor = (*variant_options)["smoothing_factor"].GetDouble();

    _uses_past_day_mean = past_day_mean_option(*variant_options);
    _exempt_walltime = exempt_walltime_option(*variant_options);
    _trace_step = _intensity_source->get_sampling_period(_signal_property);
    if (_uses_past_day_mean && (!isfinite(_trace_step) || _trace_step <= 0 || fmod(day, _trace_step) != 0))
        throw invalid_argument("greenfilling: past_day_mean requires a regular " + _signal_property
                               + " grid dividing 24 hours");

    if (variant_options->HasMember("greenfilling_debug"))
        _greenfilling_debug = (*variant_options)["greenfilling_debug"].GetBool();

    if (_greenfilling_debug)
        LOG_F(INFO, "Greenfilling initialized with intensity_trace='%s', intensity_zone='%s', signal=%s, smoothing_factor=%g",
              intensity_trace.c_str(), intensity_zone.c_str(),
              _signal_name.c_str(), _smoothing_factor);
}

Greenfilling::~Greenfilling()
{
}

void Greenfilling::on_simulation_start(double date, const rapidjson::Value & batsim_config)
{
    EasyBackfilling::on_simulation_start(date, batsim_config);
    sample_intensity(date);
}

void Greenfilling::update_ema(double intensity)
{
    if (!_ema_initialized)
    {
        _ema = intensity;
        _ema_initialized = true;
        if (_greenfilling_debug)
            LOG_F(INFO, "EMA initialized to %g", _ema);
    }
    else
    {
        _ema = _smoothing_factor * intensity + (1.0 - _smoothing_factor) * _ema;
        if (_greenfilling_debug)
            LOG_F(INFO, "EMA updated to %g (current=%g)", _ema, intensity);
    }
}

void Greenfilling::sample_intensity(double date)
{
    double value = _intensity_source->get_value(date, _signal_property);

    if (!std::isnan(value))
    {
        _intensity = value;
        if (_uses_past_day_mean)
            _past_day_mean = compute_past_day_mean(date);
        else
            update_ema(value);
    }
}

double Greenfilling::start_of_trace_step(double date) const
{
    return floor(date / _trace_step) * _trace_step;
}

// The mean of the 24 h of completed samples before the current trace step. It changes only
// with the step, and so does the decision. No sample from the future enters it.
double Greenfilling::compute_past_day_mean(double date) const
{
    const double end = start_of_trace_step(date);
    if (!_intensity_source->covers(_signal_property, end - day, end))
        throw runtime_error("greenfilling: past_day_mean needs the 24 hours of " + _signal_property
                            + " before " + to_string(end) + " in the trace");

    const double mean = _intensity_source->get_sum(_signal_property, end - day, end) / day;
    // Prefix sums leave rounding noise in the mean, which would block backfilling under a flat signal.
    return mean + 1e-9 * fabs(mean);
}

bool Greenfilling::should_allow_backfilling() const
{
    if (_uses_past_day_mean)
        return _intensity <= _past_day_mean;

    if (!_ema_initialized)
        return true;

    return _intensity <= _ema;
}

bool Greenfilling::can_backfill(const Job * job, bool allow_backfilling) const
{
    // The scheduler plans by walltime plus the RJMS delay. The exemption reads the requested walltime.
    const double requested_walltime = static_cast<double>(job->walltime) - _rjms_delay;
    return allow_backfilling || !job->deferrable || requested_walltime <= _exempt_walltime;
}

// The end of a dirty period is not an event, so blocked jobs would wait for the next arrival or completion.
void Greenfilling::request_wake_up_at_next_trace_step(double date)
{
    const double next_step = start_of_trace_step(date) + _trace_step;
    if (next_step > _requested_wake_up)
    {
        _decision->add_call_me_later(next_step, date);
        _requested_wake_up = next_step;
    }
}

void Greenfilling::make_decisions(double date,
                                  SortableJobOrder::UpdateInformation * update_info,
                                  SortableJobOrder::CompareInformation * compare_info)
{
    sample_intensity(date);

    const Job * priority_job_before = _queue->first_job_or_nullptr();

    // Remove finished jobs from the schedule
    for (const string & ended_job_id : _jobs_ended_recently)
        _schedule.remove_job((*_workload)[ended_job_id]);

    // Handle recently released jobs
    std::vector<std::string> recently_queued_jobs;
    for (const string & new_job_id : _jobs_released_recently)
    {
        const Job * new_job = (*_workload)[new_job_id];

        if (new_job->nb_requested_resources > _nb_machines)
        {
            _decision->add_reject_job(new_job_id, date);
        }
        else if (!new_job->has_walltime)
        {
            LOG_SCOPE_FUNCTION(INFO);
            LOG_F(INFO, "Date=%g. Rejecting job '%s' as it has no walltime", date, new_job_id.c_str());
            _decision->add_reject_job(new_job_id, date);
        }
        else
        {
            _queue->append_job(new_job, update_info);
            recently_queued_jobs.push_back(new_job_id);
        }
    }

    // Update the schedule's present
    _schedule.update_first_slice(date);

    // Queue sorting and priority job handling
    const Job * priority_job_after = nullptr;
    sort_queue_while_handling_priority_job(priority_job_before, priority_job_after, update_info, compare_info);

    // Determine whether backfilling is allowed based on intensity
    bool allow_backfilling = should_allow_backfilling();

    // The jobs blocked so far get their chance when the intensity falls to the past day's mean
    const bool backfilling_resumed = _uses_past_day_mean && allow_backfilling && !_backfilling_was_allowed;
    _backfilling_was_allowed = allow_backfilling;

    if (_greenfilling_debug)
    {
        LOG_F(INFO, "Greenfilling decision at date=%g: allow_backfilling=%d (signal=%s)",
              date, (int)allow_backfilling, _signal_name.c_str());
        if (_uses_past_day_mean)
            LOG_F(INFO, "  intensity=%g, past_day_mean=%g", _intensity, _past_day_mean);
        else
            LOG_F(INFO, "  intensity=%g, ema=%g, initialized=%d", _intensity, _ema, (int)_ema_initialized);
    }

    // If no resources have been released, try to backfill newly-queued jobs
    // (if allowed). Non-deferrable and exempt jobs backfill as under EASY, whatever the intensity.
    if (_jobs_ended_recently.empty() && !backfilling_resumed)
    {
        int nb_available_machines = _schedule.begin()->available_machines.size();

        for (unsigned int i = 0; i < recently_queued_jobs.size() && nb_available_machines > 0; ++i)
        {
            const string & new_job_id = recently_queued_jobs[i];
            const Job * new_job = (*_workload)[new_job_id];

            if (can_backfill(new_job, allow_backfilling) &&
                _queue->contains_job(new_job) &&
                new_job != priority_job_after &&
                new_job->nb_requested_resources <= nb_available_machines)
            {
                Schedule::JobAlloc alloc = _schedule.add_job_first_fit(new_job, _selector);
                if (alloc.started_in_first_slice)
                {
                    _decision->add_execute_job(new_job_id, alloc.used_machines, date);
                    _queue->remove_job(new_job);
                    nb_available_machines -= new_job->nb_requested_resources;
                }
                else
                    _schedule.remove_job(new_job);
            }
        }
    }
    else
    {
        // Some resources have been released, or backfilling resumed; traverse the whole queue.
        auto job_it = _queue->begin();
        int nb_available_machines = _schedule.begin()->available_machines.size();

        while (job_it != _queue->end() && nb_available_machines > 0)
        {
            const Job * job = (*job_it)->job;

            if (_schedule.contains_job(job))
                _schedule.remove_job(job);

            if (job == priority_job_after) // Priority job: always schedule
            {
                Schedule::JobAlloc alloc = _schedule.add_job_first_fit(job, _selector);

                if (alloc.started_in_first_slice)
                {
                    _decision->add_execute_job(job->id, alloc.used_machines, date);
                    job_it = _queue->remove_job(job_it);
                    priority_job_after = _queue->first_job_or_nullptr();
                }
                else
                    ++job_it;
            }
            else if (can_backfill(job, allow_backfilling)) // Non-priority job: only if backfilling allowed
            {
                Schedule::JobAlloc alloc = _schedule.add_job_first_fit(job, _selector);

                if (alloc.started_in_first_slice)
                {
                    _decision->add_execute_job(job->id, alloc.used_machines, date);
                    job_it = _queue->remove_job(job_it);
                }
                else
                {
                    _schedule.remove_job(job);
                    ++job_it;
                }
            }
            else // Backfilling blocked: skip non-priority job
            {
                ++job_it;
            }
        }
    }

    if (_uses_past_day_mean && !allow_backfilling && !_queue->is_empty())
        request_wake_up_at_next_trace_step(date);
}
