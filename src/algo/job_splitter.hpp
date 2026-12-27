#pragma once

#include <map>
#include <string>

#include <rapidjson/document.h>

struct Job;

/** Where a running job stopped. */
struct JobStop
{
    double elapsed; // seconds since the job started
    double progress; // share of its work that was done, in (0, 1), which Batsim rounds to six decimals
    double walltime_left; // seconds of its request that were not used
};

/** The rest of a stopped job, as a job of its own to register in Batsim. */
struct JobRemainder
{
    std::string workload_name;
    std::string name; // of the job and of its profile, both new in the workload
    std::string job_json;
    std::string profile_json;

    std::string id() const;
};

/**
 * Checkpoint and restart. Batsim cannot suspend a job, so a policy kills it and registers the rest as a new job.
 *
 * This is the only code that sees how long a job really runs, through its profile. A policy only gets the rest in JSON to
 * hand over to Batsim, so its decisions keep relying on the walltime alone.
 */
class JobSplitter
{
public:
    /** checkpoint_cost is the time, in seconds, that a stop adds to the job. */
    explicit JobSplitter(double checkpoint_cost);

    void remember_profile(const std::string &job_id, const rapidjson::Value &profile);

    JobRemainder split(const Job &job, const JobStop &stop, double date) const;

private:
    double compute_share_left(const JobStop &stop) const;

    double _checkpoint_cost;
    std::map<std::string, std::string> _profiles;
};
