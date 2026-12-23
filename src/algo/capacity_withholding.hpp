#pragma once

#include <memory>
#include <set>
#include <string>
#include <vector>

#include "csv_parser.hpp"
#include "easy_bf.hpp"

/**
 * EASY that keeps withheld_nodes nodes out of the plan during the dirtiest forecast slots of each day.
 * The slots are the dirty_fraction share of a day's trace steps with the highest forecast, planned at
 * midnight for that day and the next. Jobs plan by walltime around fake jobs filling the withheld nodes.
 *
 * At each event, the fake jobs of the last event leave the plan and, on a new day, a new plan of dirty
 * blocks is issued. EASY then runs. Right after it moves the plan's present, fake jobs take up to r_eff
 * nodes in every dirty block ahead, so EASY starts and backfills only what fits in the rest.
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
    // Before EASY runs
    void remove_fake_jobs();
    bool forget_passed_block_ends(double date);
    bool drop_stale_reservations(double date);
    bool issue_plan_on_new_day(double date);

    // The day-ahead plan
    void plan_day(double day_begin, double issued);
    std::vector<double> forecast_day(double day_begin, double issued) const;
    void append_dirty_blocks(const std::vector<double> &forecast, const std::vector<bool> &dirty, double day_begin);
    void append_block(double begin, double end, int nodes);
    int compute_block_target(const std::vector<double> &forecast, size_t first, size_t stop, double end) const;
    long double forecast_mean_after_block(const std::vector<double> &forecast, size_t stop, double end) const;
    int scale_target_by_contrast(double contrast) const;

    // The plan log
    std::string format_blocks_json() const;
    std::string format_targets_json() const;
    void log_plan() const;

    // Once EASY has moved the plan's present
    int update_withheld_nodes();
    int compute_withheld_nodes() const;
    bool has_non_deferrable_job_waiting() const;
    void withhold(Rational begin, Rational end, int nodes);
    Schedule::TimeSliceIterator isolate_slice_part(Schedule::TimeSliceIterator slice, Rational begin, Rational end);
    void fill_with_fake_job(Schedule::TimeSliceIterator slice, int nodes);
    void request_wake_up_at_block_end(double block_end, double date);
    bool head_lacks_reservation() const;

    CSV_Parser _trace;
    std::string _property;
    bool _previous_day;
    int _withheld_nodes;
    double _dirty_fraction;
    // Only one option may be set. Zero is a valid historical value, not the off switch.
    double _premium_threshold;
    double _contrast_sigma;
    double _step;
    double _issued;
    struct Block
    {
        double begin;
        double end;
        int nodes; // target before head and availability limits
    };
    std::vector<Block> _blocks;
    std::set<double> _pending_block_ends;
    bool _capacity_returned = false;
    int _last_withheld = 0;
    std::vector<std::unique_ptr<Job>> _fake_jobs;
    unsigned long _fake_job_count = 0;
};
