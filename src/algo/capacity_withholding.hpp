#pragma once

#include <memory>
#include <set>
#include <string>
#include <vector>

#include "csv_parser.hpp"
#include "easy_bf.hpp"

/**
 * EASY-CC: EASY that keeps withheld_nodes nodes idle during the dirtiest forecast slots of each day.
 *
 * Planning. At the first event of each day, the dirty_fraction share of a day's trace steps with the highest forecast
 * become dirty blocks, for that day and the next.
 *
 * Withholding. At each event, right after EASY moves the schedule's present, fake jobs take the withheld nodes in every
 * dirty block ahead. EASY plans by walltime around them, so it starts and backfills only what fits in the rest. The
 * fake jobs leave at the next event, to be placed again from the state at that event.
 *
 * Without plan_ahead (EASY-CC current), only the block in progress is withheld. A job may start before a block and run
 * into it, so no node idles ahead of a block for the sake of a walltime.
 */
class CapacityWithholding : public EasyBackfilling
{
public:
    CapacityWithholding(Workload *workload, SchedulingDecision *decision, Queue *queue, ResourceSelector *selector,
        double rjms_delay, rapidjson::Document *options);

    void make_decisions(double date, SortableJobOrder::UpdateInformation *update_info,
        SortableJobOrder::CompareInformation *compare_info) override;

protected:
    void on_schedule_present_updated(double date) override;
    bool must_traverse_whole_queue() const override;

private:
    // Contiguous dirty slots of the plan
    struct Block
    {
        double begin;
        double end;
    };

    void check_trace_grid() const;

    // Before EASY runs
    void remove_fake_jobs();
    bool forget_passed_block_ends(double date);
    bool drop_stale_reservations(double date);
    bool issue_plan_on_new_day(double date);

    // The day-ahead plan
    void plan_day(double day_begin);
    std::vector<double> forecast_day(double day_begin) const;
    void append_dirty_blocks(const std::vector<bool> &dirty, double day_begin);
    void append_block(double begin, double end);
    std::string format_blocks_json() const;
    void log_plan() const;

    // Once EASY has moved the schedule's present
    bool is_withheld_at(const Block &block, double date) const;
    int update_withheld_nodes();
    int compute_withheld_nodes() const;
    bool has_non_deferrable_job_waiting() const;
    void withhold(Rational begin, Rational end, int nodes);
    Schedule::TimeSliceIterator isolate_slice_part(Schedule::TimeSliceIterator slice, Rational begin, Rational end);
    void fill_with_fake_job(Schedule::TimeSliceIterator slice, int nodes);
    void request_wake_up_at_block_end(double block_end, double date);

    // While EASY runs
    bool head_lacks_reservation() const;

    // Options and trace
    CSV_Parser _trace;
    std::string _property;
    bool _previous_day;
    int _withheld_nodes;
    double _dirty_fraction;
    bool _plan_ahead;
    double _step;

    // The plan in force, and the midnight it was issued for (NaN before the first)
    double _issued;
    std::vector<Block> _blocks;
    std::set<double> _pending_block_ends;

    // The withholding of the last event
    std::vector<std::unique_ptr<Job>> _fake_jobs;
    unsigned long _fake_job_count = 0;
    int _last_withheld = 0;
    bool _capacity_returned = false;
};
