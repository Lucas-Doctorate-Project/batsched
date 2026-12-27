#include "job_splitter.hpp"

#include "../json_workload.hpp"

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <stdexcept>

namespace
{
std::string to_json(const rapidjson::Value &value)
{
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    value.Accept(writer);
    return buffer.GetString();
}

/** The same kind of work, with its amounts multiplied by share. */
std::string scale_profile(const std::string &profile_json, double share)
{
    rapidjson::Document profile;
    profile.Parse(profile_json.c_str());

    bool scaled = false;
    for (const char *amount : { "cpu", "com", "delay" })
        if (profile.HasMember(amount) && profile[amount].IsNumber())
        {
            profile[amount].SetDouble(profile[amount].GetDouble() * share);
            scaled = true;
        }
    if (!scaled)
        throw std::runtime_error("cannot split a job with the profile " + profile_json);
    return to_json(profile);
}

/** A job that asks for the walltime left and is not deferrable, so that nothing delays it on purpose again. */
std::string describe_job(const std::string &name, int nb_nodes, double walltime, double date)
{
    rapidjson::Document job(rapidjson::kObjectType);
    auto &allocator = job.GetAllocator();
    job.AddMember("id", rapidjson::Value(name.c_str(), allocator), allocator);
    job.AddMember("profile", rapidjson::Value(name.c_str(), allocator), allocator);
    job.AddMember("res", nb_nodes, allocator);
    job.AddMember("walltime", walltime, allocator);
    job.AddMember("subtime", date, allocator);
    job.AddMember("deferrable", false, allocator);
    return to_json(job);
}
}

std::string JobRemainder::id() const
{
    return workload_name + "!" + name;
}

JobSplitter::JobSplitter(double checkpoint_cost)
    : _checkpoint_cost(checkpoint_cost)
{
}

void JobSplitter::remember_profile(const std::string &job_id, const rapidjson::Value &profile)
{
    _profiles[job_id] = to_json(profile);
}

JobRemainder JobSplitter::split(const Job &job, const JobStop &stop, double date) const
{
    const auto separator = job.id.find('!');
    JobRemainder remainder;
    remainder.workload_name = job.id.substr(0, separator);
    remainder.name = job.id.substr(separator + 1) + "_p1";
    remainder.profile_json = scale_profile(_profiles.at(job.id), compute_share_left(stop));
    remainder.job_json
        = describe_job(remainder.name, job.nb_requested_resources, stop.walltime_left + _checkpoint_cost, date);
    return remainder;
}

/** The work left plus the checkpoint cost, as a share of the whole job. The cost is work at the job's own pace, so its
 * nodes draw the power of a running job and the speed of the nodes is not needed. */
double JobSplitter::compute_share_left(const JobStop &stop) const
{
    const double share_done_per_second = stop.progress / stop.elapsed;
    return 1 - stop.progress + _checkpoint_cost * share_done_per_second;
}
