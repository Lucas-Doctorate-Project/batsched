#pragma once

#include <string>

#include "csv_parser.hpp"
#include "easy_bf.hpp"

/**
 * EASY-CB: EASY that backfills only while the intensity is low. The head of the queue starts as under EASY, and so do
 * the jobs that are not deferrable or request at most exempt_walltime_seconds.
 *
 * At each event the gate opens if the current intensity is at most a reference. EASY then runs and asks can_backfill
 * about each job behind the head. The reference is a moving average over the events (default) or the mean of the last
 * 24 h of the trace. With the past day's mean, the scheduler also wakes up at each trace step while the gate keeps
 * jobs waiting, and EASY traverses the whole queue once it opens.
 */
class Greenfilling : public EasyBackfilling
{
public:
    Greenfilling(Workload *workload, SchedulingDecision *decision, Queue *queue, ResourceSelector *selector,
        double rjms_delay, rapidjson::Document *options);

    void on_simulation_start(double date, const rapidjson::Value &batsim_config) override;
    void make_decisions(double date, SortableJobOrder::UpdateInformation *update_info,
        SortableJobOrder::CompareInformation *compare_info) override;

protected:
    bool can_backfill(const Job *job) const override;
    bool must_traverse_whole_queue() const override;

private:
    // Before EASY runs
    void update_gate(double date);
    void observe_intensity(double date);
    bool is_intensity_low() const;

    // The reference
    void update_moving_average();
    double compute_past_day_mean(double date) const;
    double start_of_trace_step(double date) const;

    // While EASY runs
    bool is_exempt(const Job *job) const;

    // After EASY ran
    bool is_gate_keeping_jobs_waiting() const;
    void request_wake_up_at_next_trace_step(double date);

    // The debug log
    void log_gate(double date) const;

    CSV_Parser _trace;
    std::string _property;
    bool _uses_past_day_mean;
    double _smoothing_factor;
    double _exempt_walltime;
    double _step;
    bool _greenfilling_debug;

    double _intensity = 0;
    double _reference; // NaN until the first observation, which leaves the gate open
    bool _gate_open = true;
    bool _gate_reopened = false;
    double _requested_wake_up = 0;
};
