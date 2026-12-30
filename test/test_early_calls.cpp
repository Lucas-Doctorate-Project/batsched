// Regression tests of whole batsched runs in which every requested call comes one microsecond early.
// Batsim did so in 62 of the 9372 runs of a campaign. The scheduler then took the call for an event before the date it
// was waiting for, and acted only at the next event.
// Arguments: the batsched binary and the path of a temporary trace.
#include "early_batsim.hpp"

#include <cmath>
#include <fstream>
#include <iostream>

using Starts = std::map<std::string, double>;

static std::string batsched_path;
static std::string trace_path;

static const double HOUR = 3600;
static const double DAY = 24 * HOUR;
static const double DIRTY_BEGIN = 1 * HOUR;
static const double DIRTY_END = 7 * HOUR; // where every policy below asks to be called

static void write_trace()
{
    std::ofstream trace(trace_path);
    trace << "timestamp,zone,property,value\n";
    for (int date = -DAY; date < 3 * DAY; date += 900)
    {
        const bool dirty = DIRTY_BEGIN <= date && date < DIRTY_END;
        trace << date << ",AS0,carbon_intensity," << (dirty ? 100 : 10) << '\n';
    }
}

/** options is a list of JSON members, such as R"("max_delay_seconds":21600)". */
static Starts run(const std::string &variant, const std::string &options, int nodes,
    const std::vector<EarlyBatsim::Job> &jobs)
{
    const std::string socket_path = "/tmp/batsched-early-" + std::to_string(getpid()) + ".sock";
    const BatschedProcess batsched(batsched_path, socket_path, variant,
        R"({"signal":"carbon","forecast":"known_future",)" + options + "}");
    return EarlyBatsim(socket_path, nodes).run(jobs);
}

static void check_start(const Starts &starts, const std::string &id, double expected)
{
    if (starts.count(id) == 0)
        throw std::runtime_error("Expected " + id + " to start at " + std::to_string(expected) + ", it never did");
    if (std::abs(starts.at(id) - expected) > 1e-3)
        throw std::runtime_error("Expected " + id + " to start at " + std::to_string(expected) + ", not at "
            + std::to_string(starts.at(id)));
}

/** Held for the clean hours, "held" runs for its whole walltime. When it started at the arrival of "next", 100 s late,
 * its reservation ended 95 s before it did, and the arrival of "last" gave its node to "next". Batsim then aborted. */
static void green_window_keeps_the_nodes_of_a_held_job()
{
    const double walltime = 2 * HOUR;
    const Starts starts = run("green_window_scheduling",
        R"("planning_horizon_seconds":21600,"intensity_zone":"AS0","intensity_trace":")" + trace_path + '"', 1,
        {
            { "held", DIRTY_BEGIN, walltime, walltime, true },
            { "next", DIRTY_END + 100, 60, 60, false },
            { "last", DIRTY_END + walltime + 50, 60, 60, false },
        });
    check_start(starts, "held", DIRTY_END);
    check_start(starts, "next", DIRTY_END + walltime);
    check_start(starts, "last", DIRTY_END + walltime + 60);
}

/** With no other event, a job whose call was missed never started. */
static void cats_admits_a_job_at_its_eligible_date()
{
    const Starts starts = run("cats", R"("max_delay_seconds":21600,"history_file":")" + trace_path + '"', 1,
        { { "alone", DIRTY_BEGIN, 900, 900, true } });
    check_start(starts, "alone", DIRTY_END);
}

/** "waiting" fits beside "running" once no node is withheld. It used to wait for the end of "running". */
static void capacity_withholding_returns_the_nodes_when_the_block_ends()
{
    const Starts starts = run("capacity_withholding",
        R"("withheld_nodes":1,"intensity_zone":"AS0","intensity_trace":")" + trace_path + '"', 2,
        {
            { "running", 0, DAY, 20 * HOUR, true },
            { "waiting", DIRTY_BEGIN, 900, 900, true },
        });
    check_start(starts, "waiting", DIRTY_END);
}

static bool passes(const std::string &name, void (*test)())
{
    try
    {
        test();
        return true;
    }
    catch (const std::exception &failure)
    {
        std::cerr << name << ": " << failure.what() << '\n';
        return false;
    }
}

int main(int argc, char **argv)
{
    if (argc != 3)
        return 2;
    batsched_path = argv[1];
    trace_path = argv[2];
    write_trace();

    bool passed = passes("green window", green_window_keeps_the_nodes_of_a_held_job);
    passed = passes("cats", cats_admits_a_job_at_its_eligible_date) && passed;
    passed = passes("capacity withholding", capacity_withholding_returns_the_nodes_when_the_block_ends) && passed;
    std::remove(trace_path.c_str());
    return passed ? 0 : 1;
}
