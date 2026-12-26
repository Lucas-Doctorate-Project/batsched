#pragma once

#include <string>

#include "csv_parser.hpp"
#include "easy_bf.hpp"

/**
 * EASY-CB: EASY that backfills only while the intensity is low. The head of the queue starts as under EASY, and so do
 * the jobs that are not deferrable.
 *
 * At each event the gate opens if the current intensity is at most a reference, its moving average over the events.
 * EASY then runs and asks can_backfill about each job behind the head.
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

private:
    // Before EASY runs
    void update_gate(double date);
    void observe_intensity(double date);
    bool is_intensity_low() const;

    // The reference
    void update_moving_average();

    // The debug log
    void log_gate(double date) const;

    CSV_Parser _trace;
    std::string _property;
    double _smoothing_factor;
    bool _greenfilling_debug;

    double _intensity = 0;
    double _reference; // NaN until the first observation, which leaves the gate open
    bool _gate_open = true;
};
