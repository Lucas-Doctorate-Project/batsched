#pragma once

#include <map>
#include <string>
#include <vector>

#include "capacity_withholding.hpp"
#include "job_splitter.hpp"

/**
 * EASY-CP: EASY-CC current that also pauses running jobs when a dirty block begins.
 *
 * EASY-CC current reaches its cap only as running jobs end. Here, at the first event of a block, the nodes in use above
 * the cap are the excess, and running jobs pause until the block ends to remove it. A job may pause if it is deferrable
 * and if the walltime it has left covers the rest of the block. The shortest walltimes go first, and a job wider than
 * the excess that remains is skipped.
 *
 * Batsim cannot suspend a job. The policy kills it and, once Batsim tells how much of it was done, registers the rest as
 * a new job (see JobSplitter). The rest holds the same nodes from the end of the block on, ahead of the queue.
 *
 * A stop adds checkpoint_cost_seconds to the job. A block pauses jobs only if its forecast premium over the day, times
 * its duration, is above that cost. A job pauses at most once.
 */
class CapacityPreemption : public CapacityWithholding
{
public:
    CapacityPreemption(Workload *workload, SchedulingDecision *decision, Queue *queue, ResourceSelector *selector,
        double rjms_delay, rapidjson::Document *options);

    void on_simulation_start(double date, const rapidjson::Value &batsim_config) override;
    void on_job_profile(const std::string &job_id, const rapidjson::Value &profile) override;
    void on_job_progress(const std::string &job_id, double progress) override;

protected:
    void on_schedule_present_updated(double date) override;

private:
    // A running job that may pause, or whose kill was sent to Batsim
    struct RunningJob
    {
        const Job *job;
        IntervalSet nodes;
        JobStop stop;
        double resume_date;
    };

    // The rest of a killed job, until it starts
    struct PausedJob
    {
        const Job *remainder;
        IntervalSet nodes;
        double resume_date;
    };

    // When a block begins
    const Block *enter_block(double date);
    bool is_worth_pausing(const Block &block, double date) const;
    int count_excess_nodes(const Block &block) const;
    std::vector<RunningJob> find_pausable_jobs(double resume_date, double date) const;
    double find_planned_end(const Job *job) const;
    RunningJob describe_running_job(const Job *job, const IntervalSet &nodes, double resume_date, double date) const;
    std::vector<RunningJob> choose_jobs_to_pause(const Block &block, double date) const;
    void pause_excess(const Block &block, double date);

    // When Batsim confirms the kill
    void hold_killed_jobs(double date);
    void hold_rest_of(const RunningJob &killed, double date);
    const Job *register_job(const JobRemainder &remainder, double date);
    void reserve_nodes(const PausedJob &paused);
    void log_pause(const RunningJob &killed, double date) const;

    // When the block ends
    void resume_paused_jobs(double date);
    void resume(const PausedJob &paused, double date);

    // What Batsim needs to know
    void request_wake_up_at_next_block(double date);
    void finish_registration_after_last_job(double date);
    bool has_jobs() const;

    double _checkpoint_cost;
    JobSplitter _splitter;

    std::map<std::string, RunningJob> _killed_jobs; // by id, for the last block that paused jobs
    std::vector<PausedJob> _paused_jobs;

    double _dirty_until; // end of the block at the last event, or that event's date outside a block
    double _requested_block_begin;
    bool _registration_finished = false;
};
