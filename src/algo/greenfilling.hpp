#pragma once

#include <memory>

#include "csv_parser.hpp"
#include "easy_bf.hpp"

class Greenfilling : public EasyBackfilling
{
public:
    Greenfilling(Workload * workload, SchedulingDecision * decision, Queue * queue, ResourceSelector * selector,
                 double rjms_delay, rapidjson::Document * variant_options);
    virtual ~Greenfilling();

    virtual void on_simulation_start(double date, const rapidjson::Value & batsim_config);

    virtual void make_decisions(double date,
                                SortableJobOrder::UpdateInformation * update_info,
                                SortableJobOrder::CompareInformation * compare_info);

private:
    void update_ema(double intensity);
    void sample_intensity(double date);
    bool should_allow_backfilling() const;
    double compute_past_day_mean(double date) const;
    double start_of_trace_step(double date) const;
    bool can_backfill(const Job * job, bool allow_backfilling) const;
    void request_wake_up_at_next_trace_step(double date);

    std::unique_ptr<CSV_Parser> _intensity_source;
    std::string _signal_property;
    std::string _signal_name;

    double _intensity = 0.0;
    double _ema = 0.0;
    bool _ema_initialized = false;

    double _smoothing_factor = 0.3;

    // With past_day_mean, the intensity is compared with its mean over the last 24 h, not with the moving average.
    bool _uses_past_day_mean = false;
    double _past_day_mean = 0.0;
    double _trace_step = 0.0;
    bool _backfilling_was_allowed = true;
    double _requested_wake_up = 0.0;

    // Jobs that request at most this walltime backfill whatever the intensity. 0 exempts none.
    double _exempt_walltime = 0.0;

    bool _greenfilling_debug = false;
};
