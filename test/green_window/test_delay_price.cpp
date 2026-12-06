#include "scenario.hpp"

#include <cmath>

// Shared by the scenarios below: 2 machines, a 2-node job with walltime 10 and
// horizon 10, so the candidates are now (begin 0) and later (begin 10, after
// 10 s of delay, 10/3600 h).

// Later is 2% cleaner. The original score charges the hole's idle, per node
// 10 W x 10 s x 100 + 320 W x 10 s x 98 = 323600 against 320 W x 10 s x 100 =
// 320000 now, so the job starts now. With a delay price of 0 only the
// footprint counts, (320 - 10) W x 10 s x 98 against 100, and the job waits.
static void ignores_the_idle_of_the_hole()
{
    const std::vector<double> blocks = { 100, 98 };

    GreenWindowScenario original(2, blocks, 10);
    original.add_job("head", 2, 10);
    original.dispatch(0, { "head" });
    original.expect_started({ "head" });

    GreenWindowScenario priced(2, blocks, 10, 0, "backfill", R"({"delay_price": 0})");
    priced.add_job("head", 2, 10);
    priced.dispatch(0, { "head" });
    priced.expect_started({});
    priced.expect_callback(10);
}

// Later is 10% cleaner: the job's intensity sum drops from 10 s x 100 to
// 10 s x 90, by 100. The delay adds delay_price x 10 s x 10/3600 h, so the job
// waits only for a price below 3600.
static void waits_only_when_the_gain_beats_the_delay_price()
{
    const std::vector<double> blocks = { 100, 90 };

    GreenWindowScenario cheap(2, blocks, 10, 0, "backfill", R"({"delay_price": 3500})");
    cheap.add_job("head", 2, 10);
    cheap.dispatch(0, { "head" });
    cheap.expect_started({});
    cheap.expect_callback(10);

    GreenWindowScenario dear(2, blocks, 10, 0, "backfill", R"({"delay_price": 3700})");
    dear.add_job("head", 2, 10);
    dear.dispatch(0, { "head" });
    dear.expect_started({ "head" });
}

// The score weighs intensity by the power above idle, so idle_watts scales it
// but cannot change the choice.
static void logs_the_priced_score()
{
    GreenWindowScenario scenario(2, { 100, 90 }, 10, 0, "backfill", R"({"delay_price": 3500, "idle_watts": 100})");
    GreenWindowSchedulingTestAccess::enable_debug_log(*scenario.scheduler);
    const Job *job = scenario.add_job("head", 2, 10);

    std::vector<std::string> records;
    loguru::add_callback("delay-price-test", capture_log, &records, loguru::Verbosity_INFO);
    GreenWindowSchedulingTestAccess::selected_start(*scenario.scheduler, job, 0);
    loguru::remove_callback("delay-price-test");

    require_green_window(records.size() == 1, "Expected one record, got " + std::to_string(records.size()));
    rapidjson::Document record;
    record.Parse(records[0].c_str());
    require_green_window(record["begin"].GetDouble() == 10, "Expected the window at 10, got " + records[0]);
    require_green_window(std::abs(record["now_impact"].GetDouble() - 2 * 220 * 10 * 100 / 3.6e6) < 1e-12,
        "Unexpected now_impact in " + records[0]);
    require_green_window(
        std::abs(record["impact"].GetDouble() - 2 * 220 * (10 * 90 + 3500 * 10 * (10 / 3600.0)) / 3.6e6) < 1e-12,
        "Unexpected impact in " + records[0]);
}

void test_delay_price_regressions()
{
    ignores_the_idle_of_the_hole();
    waits_only_when_the_gain_beats_the_delay_price();
    logs_the_priced_score();
}
