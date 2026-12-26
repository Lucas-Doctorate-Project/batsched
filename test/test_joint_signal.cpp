#include "csv_parser.hpp"
#include "decision_signal.hpp"

#include <cstdio>
#include <fstream>
#include <iostream>
#include <stdexcept>

namespace
{
void check(bool ok, const std::string &message)
{
    if (!ok)
        throw std::runtime_error(message);
}

std::string select(CSV_Parser &trace, const char *json)
{
    rapidjson::Document options;
    options.Parse(json);
    check(!options.HasParseError(), "bad test JSON");
    return select_decision_signal(options, trace);
}

void reject(CSV_Parser &trace, const char *json)
{
    try
    {
        select(trace, json);
    }
    catch (const std::invalid_argument &)
    {
        return;
    }
    throw std::runtime_error(std::string("accepted invalid input for ") + json);
}

const char *joint = R"({"signal":"joint","alpha":0.5,"carbon_sigma":3,"water_sigma":1})";

void test_signal(const std::string &path)
{
    // The raw weight is 1/4, even though both normalized weights are 1/2.
    {
        std::ofstream stream(path);
        stream << "timestamp,zone,property,value\n";
        for (int i = 0; i < 8; ++i)
        {
            const int t = (i - 4) * 21600;
            stream << t << ",A,carbon_intensity," << 4 * (i + 1) << "\n"
                   << t << ",A,water_intensity,4\n";
        }
    }
    CSV_Parser trace(path, "A");
    const auto name = select(trace, joint);
    check(name == "joint_intensity", "unexpected property");
    check(trace.get_sampling_period(name) == 21600, "lost grid");
    check(trace.get_value(0, name) == 8, "wrong normalized weight");
    check(trace.get_value(0, "carbon_intensity") == 20 && trace.get_value(0, "water_intensity") == 4,
          "modified physical inputs");
    check(trace.get_sum(name, -4, 3) == 4 * 7 + 3 * 8, "incorrect integral across a boundary");
    check(trace.previous_day_sum(name, 0, 0, 86400 + 1) == 21600 * (4 + 5 + 6 + 7) + 4,
          "forecast incorporated future samples");

    check(select(trace, R"({"signal":"joint","alpha":0})") == "water_intensity", "water endpoint");
    check(select(trace, R"({"signal":"joint","alpha":1})") == "carbon_intensity", "carbon endpoint");
    reject(trace, R"({"signal":"other"})");
    reject(trace, R"({"signal":"joint"})");
    reject(trace, R"({"signal":"joint","alpha":-1,"carbon_sigma":1,"water_sigma":1})");
    reject(trace, R"({"signal":"joint","alpha":0.5})");
    reject(trace, R"({"signal":"joint","alpha":0.5,"carbon_sigma":0,"water_sigma":1})");
    reject(trace, R"({"signal":"joint","alpha":0.5,"carbon_sigma":1,"water_sigma":"1"})");

    for (const std::string water : {"", "0,A,water_intensity,1\n", "1,A,water_intensity,1\n901,A,water_intensity,2\n",
                                    "0,A,water_intensity,nan\n900,A,water_intensity,2\n"})
    {
        std::ofstream stream(path);
        stream << "timestamp,zone,property,value\n0,A,carbon_intensity,10\n900,A,carbon_intensity,20\n" << water;
        stream.close();
        CSV_Parser invalid(path, "A");
        reject(invalid, joint);
    }
}
}

int main(int argc, char **argv)
{
    if (argc != 2)
        return 1;
    try
    {
        test_signal(argv[1]);
        std::remove(argv[1]);
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
