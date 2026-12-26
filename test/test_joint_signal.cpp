// Regression tests of the joint signal: the option (decision_signal.hpp) and the column it builds (csv_parser.cpp).
#include "csv_parser.hpp"
#include "decision_signal.hpp"

#include <cstdio>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>

static std::string trace_path; // a temporary file, given on the command line

static void check(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

/** A trace of zone A with the given rows. Example of a row: "0,A,water_intensity,4\n". */
static CSV_Parser read_trace(const std::string &rows)
{
    std::ofstream file(trace_path);
    file << "timestamp,zone,property,value\n" << rows;
    file.close();
    return CSV_Parser(trace_path, "A");
}

/** Yesterday and today, with a sample every 6 h. Carbon rises as 4, 8, ..., 32 and water stays at 4. */
static CSV_Parser read_two_days()
{
    std::string rows;
    for (int i = 0; i < 8; ++i)
    {
        const std::string row_begin = std::to_string((i - 4) * 21600) + ",A,";
        rows += row_begin + "carbon_intensity," + std::to_string(4 * (i + 1)) + "\n";
        rows += row_begin + "water_intensity,4\n";
    }
    return read_trace(rows);
}

// Both signals weigh the same once divided by their deviations. The deviation of
// carbon is 3 times larger, so its raw weight is 1/4. Over read_two_days, the
// joint signal is then 4, 5, 6, 7 yesterday and 8, 9, 10, 11 today.
static const std::string EQUAL_WEIGHTS = R"({"signal": "joint", "alpha": 0.5, "carbon_sigma": 3, "water_sigma": 1})";

static std::string select_signal(CSV_Parser &trace, const std::string &json)
{
    rapidjson::Document options;
    options.Parse(json.c_str());
    check(!options.HasParseError(), "Invalid JSON in the test: " + json);
    return select_decision_signal(options, trace);
}

static void check_refused(CSV_Parser trace, const std::string &json)
{
    try
    {
        select_signal(trace, json);
    }
    catch (const std::invalid_argument &)
    {
        return;
    }
    throw std::runtime_error("Expected a refusal of " + json);
}

// The column it builds

static void weighs_each_signal_by_its_deviation()
{
    CSV_Parser trace = read_two_days();
    const std::string joint = select_signal(trace, EQUAL_WEIGHTS);
    check(joint == "joint_intensity", "Expected the joint column, got " + joint);
    check(trace.get_value(0, joint) == 8, "Expected 20 / 4 + 4 * 3 / 4 = 8 at time zero");
}

static void leaves_carbon_and_water_unchanged()
{
    CSV_Parser trace = read_two_days();
    select_signal(trace, EQUAL_WEIGHTS);
    check(trace.get_value(0, "carbon_intensity") == 20, "Expected the original carbon");
    check(trace.get_value(0, "water_intensity") == 4, "Expected the original water");
}

static void keeps_the_sampling_period()
{
    CSV_Parser trace = read_two_days();
    const std::string joint = select_signal(trace, EQUAL_WEIGHTS);
    check(trace.get_sampling_period(joint) == 21600, "Expected a sample every 6 h");
}

static void integrates_across_two_samples()
{
    CSV_Parser trace = read_two_days();
    const std::string joint = select_signal(trace, EQUAL_WEIGHTS);
    check(trace.get_sum(joint, -4, 3) == 4 * 7 + 3 * 8, "Expected 4 s at 7 and 3 s at 8");
}

// The forecast covers one second more than a day, so it repeats yesterday and
// then its first second. Today's values, from 8 on, never enter.
static void forecasts_from_the_previous_day_only()
{
    CSV_Parser trace = read_two_days();
    const std::string joint = select_signal(trace, EQUAL_WEIGHTS);
    check(trace.previous_day_sum(joint, 0, 0, 86400 + 1) == 21600 * (4 + 5 + 6 + 7) + 4,
        "Expected yesterday's values repeated");
}

// At the ends of alpha the deviations are not needed

static void reads_plain_water_when_alpha_is_0()
{
    CSV_Parser trace = read_two_days();
    check(select_signal(trace, R"({"signal": "joint", "alpha": 0})") == "water_intensity", "Expected plain water");
}

static void reads_plain_carbon_when_alpha_is_1()
{
    CSV_Parser trace = read_two_days();
    check(select_signal(trace, R"({"signal": "joint", "alpha": 1})") == "carbon_intensity", "Expected plain carbon");
}

// The options it refuses

static void refuses_an_unknown_signal()
{
    check_refused(read_two_days(), R"({"signal": "other"})");
}

static void refuses_a_missing_alpha()
{
    check_refused(read_two_days(), R"({"signal": "joint", "carbon_sigma": 1, "water_sigma": 1})");
}

static void refuses_an_alpha_outside_0_and_1()
{
    check_refused(read_two_days(), R"({"signal": "joint", "alpha": -1, "carbon_sigma": 1, "water_sigma": 1})");
    check_refused(read_two_days(), R"({"signal": "joint", "alpha": 2, "carbon_sigma": 1, "water_sigma": 1})");
}

static void refuses_missing_deviations()
{
    check_refused(read_two_days(), R"({"signal": "joint", "alpha": 0.5})");
}

static void refuses_a_deviation_of_0()
{
    check_refused(read_two_days(), R"({"signal": "joint", "alpha": 0.5, "carbon_sigma": 0, "water_sigma": 1})");
}

static void refuses_a_deviation_that_is_not_a_number()
{
    check_refused(read_two_days(), R"({"signal": "joint", "alpha": 0.5, "carbon_sigma": 1, "water_sigma": "1"})");
}

// The traces it refuses: these carbon samples, with water that does not match them

static const std::string CARBON_ROWS = "0,A,carbon_intensity,10\n900,A,carbon_intensity,20\n";

static void refuses_a_trace_without_water()
{
    check_refused(read_trace(CARBON_ROWS), EQUAL_WEIGHTS);
}

static void refuses_a_missing_water_sample()
{
    check_refused(read_trace(CARBON_ROWS + "0,A,water_intensity,1\n"), EQUAL_WEIGHTS);
}

static void refuses_water_sampled_at_other_times()
{
    check_refused(read_trace(CARBON_ROWS + "1,A,water_intensity,1\n901,A,water_intensity,2\n"), EQUAL_WEIGHTS);
}

static void refuses_a_water_sample_that_is_not_a_number()
{
    check_refused(read_trace(CARBON_ROWS + "0,A,water_intensity,nan\n900,A,water_intensity,2\n"), EQUAL_WEIGHTS);
}

int main(int argc, char **argv)
{
    if (argc != 2)
    {
        std::cerr << "usage: " << argv[0] << " TEMPORARY_CSV\n";
        return 1;
    }
    trace_path = argv[1];

    try
    {
        weighs_each_signal_by_its_deviation();
        leaves_carbon_and_water_unchanged();
        keeps_the_sampling_period();
        integrates_across_two_samples();
        forecasts_from_the_previous_day_only();
        reads_plain_water_when_alpha_is_0();
        reads_plain_carbon_when_alpha_is_1();
        refuses_an_unknown_signal();
        refuses_a_missing_alpha();
        refuses_an_alpha_outside_0_and_1();
        refuses_missing_deviations();
        refuses_a_deviation_of_0();
        refuses_a_deviation_that_is_not_a_number();
        refuses_a_trace_without_water();
        refuses_a_missing_water_sample();
        refuses_water_sampled_at_other_times();
        refuses_a_water_sample_that_is_not_a_number();
        std::remove(trace_path.c_str());
        std::cout << "Joint signal regressions passed\n";
        return 0;
    }
    catch (const std::exception &failure)
    {
        std::cerr << failure.what() << '\n';
        return 1;
    }
}
