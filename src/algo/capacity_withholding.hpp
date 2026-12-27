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
 *
 * EASY-CC adaptive withholds less when the forecast promises less, by one of two rules. min_dirty_premium skips the days
 * whose dirty slots barely stand out. block_contrast_sigma scales the nodes of each block by how much cleaner the six
 * hours after it are.
 */
class CapacityWithholding : public EasyBackfilling
{
public:
    CapacityWithholding(Workload *workload, SchedulingDecision *decision, Queue *queue, ResourceSelector *selector,
        double rjms_delay, rapidjson::Document *options);

    void make_decisions(double date, SortableJobOrder::UpdateInformation *update_info,
        SortableJobOrder::CompareInformation *compare_info) override;

protected:
    // Contiguous dirty slots of the plan
    struct Block
    {
        double begin;
        double end;
        int nodes; // what the plan asks for, before the limits of each event
        double premium; // how far its forecast is above the mean of its day, as a fraction
    };

    void on_schedule_present_updated(double date) override;
    bool must_traverse_whole_queue() const override;

    // For policies that also act on running jobs
    const Block *find_block_in_progress(double date) const;
    const Block *find_next_block(double date) const;
    int compute_withheld_nodes(const Block &block) const;
    void request_wake_up_at_block_end(double block_end, double date);

    bool _plan_ahead;

private:
    // The adaptive rules
    bool gates_days() const;
    bool scales_blocks() const;

    void check_trace_grid() const;
    void check_adaptive_options() const;

    // Before EASY runs
    void remove_fake_jobs();
    void drop_reservations();
    bool forget_passed_block_ends(double date);
    bool issue_plan_on_new_day(double date);

    // The day-ahead plan
    void plan_day(double day_begin);
    std::vector<double> forecast_day(double day_begin) const;
    bool is_day_worth_withholding(const std::vector<double> &forecast, const std::vector<bool> &dirty) const;
    void append_dirty_blocks(const std::vector<double> &forecast, const std::vector<bool> &dirty, double day_begin);
    void append_block(const Block &block);
    int compute_block_nodes(const std::vector<double> &forecast, size_t first, size_t stop, double block_end) const;
    long double forecast_mean_after_block(const std::vector<double> &forecast, size_t stop, double block_end) const;
    int scale_nodes_by_contrast(double contrast) const;

    // The plan log
    std::string format_blocks_json() const;
    std::string format_block_nodes_json() const;
    void log_plan() const;

    // Once EASY has moved the schedule's present
    bool is_withheld_at(const Block &block, double date) const;
    int update_withheld_nodes();
    int compute_withheld_nodes() const;
    bool has_non_deferrable_job_waiting() const;
    void withhold(Rational begin, Rational end, int nodes);
    Schedule::TimeSliceIterator isolate_slice_part(Schedule::TimeSliceIterator slice, Rational begin, Rational end);
    void fill_with_fake_job(Schedule::TimeSliceIterator slice, int nodes);

    // While EASY runs
    bool head_lacks_reservation() const;

    // Options and trace
    CSV_Parser _trace;
    std::string _property;
    bool _previous_day;
    int _withheld_nodes;
    double _dirty_fraction;
    // Negative when the option is absent, since 0 is a valid value for both
    double _min_dirty_premium;
    double _block_contrast_sigma;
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
