#include "greenfilling.hpp"
#include "decision_signal.hpp"

#include <cmath>
#include <limits>
#include <loguru.hpp>
#include <stdexcept>

namespace
{
constexpr double day = 86400;

std::string required_string(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name) || !options[name].IsString())
        throw std::invalid_argument(std::string("greenfilling requires a string ") + name);
    return options[name].GetString();
}

bool past_day_mean_option(const rapidjson::Document &options)
{
    if (!options.HasMember("backfill_reference"))
        return false;
    const auto &value = options["backfill_reference"];
    if (value.IsString())
    {
        const std::string reference = value.GetString();
        if (reference == "past_day_mean")
            return true;
        if (reference == "moving_average")
            return false;
    }
    throw std::invalid_argument("greenfilling: backfill_reference must be moving_average or past_day_mean");
}

double smoothing_factor_option(const rapidjson::Document &options)
{
    return options.HasMember("smoothing_factor") ? options["smoothing_factor"].GetDouble() : 0.3;
}

double exempt_walltime_option(const rapidjson::Document &options)
{
    if (!options.HasMember("exempt_walltime_seconds"))
        return 0;
    const auto &value = options["exempt_walltime_seconds"];
    if (!value.IsNumber() || !std::isfinite(value.GetDouble()) || value.GetDouble() < 0)
        throw std::invalid_argument("greenfilling: exempt_walltime_seconds must be finite and nonnegative");
    return value.GetDouble();
}

bool debug_option(const rapidjson::Document &options)
{
    return options.HasMember("greenfilling_debug") && options["greenfilling_debug"].GetBool();
}

/** carbon, water or joint, from the name of the series. */
std::string signal_name(const std::string &property)
{
    return property.substr(0, property.find('_'));
}
}

Greenfilling::Greenfilling(Workload *workload, SchedulingDecision *decision, Queue *queue, ResourceSelector *selector,
    double rjms_delay, rapidjson::Document *options)
    : EasyBackfilling(workload, decision, queue, selector, rjms_delay, options)
    , _trace(required_string(*options, "intensity_trace"), required_string(*options, "intensity_zone"))
    , _property(select_decision_signal(*options, _trace, true))
    , _uses_past_day_mean(past_day_mean_option(*options))
    , _smoothing_factor(smoothing_factor_option(*options))
    , _exempt_walltime(exempt_walltime_option(*options))
    , _step(_trace.get_sampling_period(_property))
    , _greenfilling_debug(debug_option(*options))
    , _reference(std::numeric_limits<double>::quiet_NaN())
{
    if (_uses_past_day_mean && (!std::isfinite(_step) || _step <= 0 || std::fmod(day, _step) != 0))
        throw std::invalid_argument(
            "greenfilling: past_day_mean requires a regular " + _property + " grid dividing 24 hours");
    if (_greenfilling_debug)
        LOG_F(INFO,
            "Greenfilling initialized with intensity_trace='%s', intensity_zone='%s', signal=%s, smoothing_factor=%g",
            required_string(*options, "intensity_trace").c_str(), required_string(*options, "intensity_zone").c_str(),
            signal_name(_property).c_str(), _smoothing_factor);
}

void Greenfilling::on_simulation_start(double date, const rapidjson::Value &batsim_config)
{
    EasyBackfilling::on_simulation_start(date, batsim_config);
    observe_intensity(date);
}

// ---------------------------------------------------------------------------------------------------------------
// The event: open or close the gate, let EASY run (it calls back below), and ask to see the gate open.

void Greenfilling::make_decisions(
    double date, SortableJobOrder::UpdateInformation *update_info, SortableJobOrder::CompareInformation *compare_info)
{
    update_gate(date);
    EasyBackfilling::make_decisions(date, update_info, compare_info);
    if (_uses_past_day_mean && is_gate_keeping_jobs_waiting())
        request_wake_up_at_next_trace_step(date);
}

void Greenfilling::update_gate(double date)
{
    observe_intensity(date);
    const bool was_open = _gate_open;
    _gate_open = is_intensity_low();
    _gate_reopened = _gate_open && !was_open;
    if (_greenfilling_debug)
        log_gate(date);
}

/** Reads the current intensity and brings the reference up to it. A trace without the signal observes nothing. */
void Greenfilling::observe_intensity(double date)
{
    const double intensity = _trace.get_value(date, _property);
    if (std::isnan(intensity))
        return;
    _intensity = intensity;
    if (_uses_past_day_mean)
        _reference = compute_past_day_mean(date);
    else
        update_moving_average();
}

bool Greenfilling::is_intensity_low() const
{
    return std::isnan(_reference) || _intensity <= _reference;
}

// ---------------------------------------------------------------------------------------------------------------
// The reference: a moving average over the scheduler events, or the mean of the last 24 h of the trace.

void Greenfilling::update_moving_average()
{
    const bool is_first = std::isnan(_reference);
    _reference = is_first ? _intensity : _smoothing_factor * _intensity + (1.0 - _smoothing_factor) * _reference;
    if (_greenfilling_debug && is_first)
        LOG_F(INFO, "EMA initialized to %g", _reference);
    else if (_greenfilling_debug)
        LOG_F(INFO, "EMA updated to %g (current=%g)", _reference, _intensity);
}

/** The mean of the 24 h of completed samples before the current trace step. It changes only with the step, and so
 * does the gate. No sample from the future enters it. */
double Greenfilling::compute_past_day_mean(double date) const
{
    const double end = start_of_trace_step(date);
    if (!_trace.covers(_property, end - day, end))
        throw std::runtime_error("greenfilling: past_day_mean needs the 24 hours of " + _property + " before "
            + std::to_string(end) + " in the trace");
    const double mean = _trace.get_sum(_property, end - day, end) / day;
    // prefix sums leave rounding noise in the mean, which would close the gate under a flat signal
    return mean + 1e-9 * std::fabs(mean);
}

double Greenfilling::start_of_trace_step(double date) const
{
    return std::floor(date / _step) * _step;
}

// ---------------------------------------------------------------------------------------------------------------
// Inside EASY: which jobs may backfill, and whether jobs blocked at earlier events get another chance.

bool Greenfilling::can_backfill(const Job *job) const
{
    return _gate_open || !job->deferrable || is_exempt(job);
}

/** The plan adds the RJMS delay to each walltime. The exemption reads the walltime that the user requested. */
bool Greenfilling::is_exempt(const Job *job) const
{
    return static_cast<double>(job->walltime) - _rjms_delay <= _exempt_walltime;
}

/** The moving average keeps the original rule, in which blocked jobs wait for the next completion. */
bool Greenfilling::must_traverse_whole_queue() const
{
    return EasyBackfilling::must_traverse_whole_queue() || (_uses_past_day_mean && _gate_reopened);
}

// ---------------------------------------------------------------------------------------------------------------
// After EASY: the end of a dirty period is not an event, so the scheduler asks to look again at the next trace step.

bool Greenfilling::is_gate_keeping_jobs_waiting() const
{
    return !_gate_open && !_queue->is_empty();
}

void Greenfilling::request_wake_up_at_next_trace_step(double date)
{
    const double next_step = start_of_trace_step(date) + _step;
    if (next_step <= _requested_wake_up)
        return;
    _decision->add_call_me_later(next_step, date);
    _requested_wake_up = next_step;
}

void Greenfilling::log_gate(double date) const
{
    LOG_F(INFO, "Greenfilling decision at date=%g: allow_backfilling=%d (signal=%s)", date, (int)_gate_open,
        signal_name(_property).c_str());
    if (_uses_past_day_mean)
        LOG_F(INFO, "  intensity=%g, past_day_mean=%g", _intensity, _reference);
    else
        LOG_F(INFO, "  intensity=%g, ema=%g, initialized=%d", _intensity, _reference, (int)!std::isnan(_reference));
}
