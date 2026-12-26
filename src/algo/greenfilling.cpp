#include "greenfilling.hpp"
#include "decision_signal.hpp"

#include <cmath>
#include <limits>
#include <loguru.hpp>
#include <stdexcept>

namespace
{
std::string required_string(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name) || !options[name].IsString())
        throw std::invalid_argument(std::string("greenfilling requires a string ") + name);
    return options[name].GetString();
}

double smoothing_factor_option(const rapidjson::Document &options)
{
    return options.HasMember("smoothing_factor") ? options["smoothing_factor"].GetDouble() : 0.3;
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
    , _smoothing_factor(smoothing_factor_option(*options))
    , _greenfilling_debug(debug_option(*options))
    , _reference(std::numeric_limits<double>::quiet_NaN())
{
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
// The event: open or close the gate, and let EASY run (it calls back below).

void Greenfilling::make_decisions(
    double date, SortableJobOrder::UpdateInformation *update_info, SortableJobOrder::CompareInformation *compare_info)
{
    update_gate(date);
    EasyBackfilling::make_decisions(date, update_info, compare_info);
}

void Greenfilling::update_gate(double date)
{
    observe_intensity(date);
    _gate_open = is_intensity_low();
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
    update_moving_average();
}

bool Greenfilling::is_intensity_low() const
{
    return std::isnan(_reference) || _intensity <= _reference;
}

// ---------------------------------------------------------------------------------------------------------------
// The reference: a moving average over the scheduler events.

void Greenfilling::update_moving_average()
{
    const bool is_first = std::isnan(_reference);
    _reference = is_first ? _intensity : _smoothing_factor * _intensity + (1.0 - _smoothing_factor) * _reference;
    if (_greenfilling_debug && is_first)
        LOG_F(INFO, "EMA initialized to %g", _reference);
    else if (_greenfilling_debug)
        LOG_F(INFO, "EMA updated to %g (current=%g)", _reference, _intensity);
}

// ---------------------------------------------------------------------------------------------------------------
// Inside EASY: which jobs may backfill.

bool Greenfilling::can_backfill(const Job *job) const
{
    return _gate_open || !job->deferrable;
}

void Greenfilling::log_gate(double date) const
{
    LOG_F(INFO, "Greenfilling decision at date=%g: allow_backfilling=%d (signal=%s)", date, (int)_gate_open,
        signal_name(_property).c_str());
    LOG_F(INFO, "  intensity=%g, ema=%g, initialized=%d", _intensity, _reference, (int)!std::isnan(_reference));
}
