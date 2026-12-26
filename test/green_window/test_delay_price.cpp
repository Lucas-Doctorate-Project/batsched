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

// The scenarios below price the queue's wait on 4 machines. A job runs on 2 of
// them until 100, then the 2-node head and a 4-node job arrive at 0, with the
// trace of waits_only_when_the_gain_beats_the_delay_price. The 4-node job cannot
// start before 100, so the backlog is 4 x 10 node-seconds over 4 machines,
// 10 s. The head's delay of 10/3600 h then costs delay_price x (10 + 10) x
// 10/3600 instead of delay_price x 10 x 10/3600.
static const std::string QUEUE_DELAY_PRICE = R"({"delay_price": 3500, "include_queue_delay": true})";

static void queue_a_blocked_job_behind_the_head(GreenWindowScenario &scenario)
{
    scenario.add_job("running", 2, 100);
    scenario.dispatch(0, { "running" }); // on the flat trace, so it starts at 0
    scenario.trace->values = { 100, 90 };
    scenario.add_job("a_head", 2, 10);
    scenario.add_job("b_blocked", 4, 10);
}

// The gain of 100 beats 3500 x 10 x 10/3600 = 97 but not 3500 x 20 x 10/3600 = 194.
static void charges_the_wait_passed_on_to_the_queue()
{
    GreenWindowScenario own_delay(4, { 100 }, 10, 0, "backfill", R"({"delay_price": 3500})");
    queue_a_blocked_job_behind_the_head(own_delay);
    own_delay.dispatch(0, { "a_head", "b_blocked" });
    own_delay.expect_started({});
    own_delay.expect_callback(10);

    GreenWindowScenario queue_delay(4, { 100 }, 10, 0, "backfill", QUEUE_DELAY_PRICE);
    queue_a_blocked_job_behind_the_head(queue_delay);
    queue_delay.dispatch(0, { "a_head", "b_blocked" });
    queue_delay.expect_started({ "a_head" });
}

// Both jobs fit now, but not together. Holding the 3-node head makes the 2-node
// job wait for it, so the backlog is 2 x 10 / 4 = 5 s and the delay costs
// 3500 x 15 x 10/3600 = 146, above the gain of 100. The head starts now.
static void charges_a_job_that_only_fits_without_the_head()
{
    GreenWindowScenario scenario(4, { 100, 90 }, 10, 0, "backfill", QUEUE_DELAY_PRICE);
    scenario.add_job("a_head", 3, 10);
    scenario.add_job("b_waits", 2, 10);
    scenario.dispatch(0, { "a_head", "b_waits" });
    scenario.expect_started({ "a_head" });
}

// Each 2-node job behind the head fits beside it, but only one of them can. The
// other waits, with the same backlog of 5 s as above.
static void charges_a_job_that_only_fits_without_the_ones_ahead()
{
    GreenWindowScenario scenario(4, { 100, 90 }, 10, 0, "backfill", QUEUE_DELAY_PRICE);
    scenario.add_job("a_head", 2, 10);
    scenario.add_job("b_fits", 2, 10);
    scenario.add_job("c_waits", 2, 10);
    scenario.dispatch(0, { "a_head", "b_fits", "c_waits" });
    scenario.expect_started({ "a_head", "b_fits" });
}

// A queued job that fits beside the head starts whatever the head does, so it
// adds nothing and the head waits as without include_queue_delay.
static void leaves_out_queued_jobs_that_start_beside_the_head()
{
    GreenWindowScenario scenario(4, { 100, 90 }, 10, 0, "backfill", QUEUE_DELAY_PRICE);
    scenario.add_job("a_head", 2, 10);
    scenario.add_job("b_fits", 2, 10);
    scenario.dispatch(0, { "a_head", "b_fits" });
    scenario.expect_started({ "b_fits" });
    scenario.expect_callback(10);
}

// In the score mode a 3-node job is displaced first, holding 3 of the 4 nodes.
// It cannot start now outside its own hold, but it does not wait for capacity,
// so the 1-node job behind it sees no backlog and waits as well. Counting the
// displaced job, 3 x 10 / 4 = 7.5 s, would make the delay cost
// 3500 x 17.5 x 10/3600 = 170, above the gain of 100.
static void leaves_out_displaced_jobs()
{
    GreenWindowScenario scenario(4, { 100, 90 }, 10, 0, "score", QUEUE_DELAY_PRICE);
    scenario.add_job("a_first", 3, 10);
    scenario.add_job("b_second", 1, 10);
    scenario.dispatch(0, { "a_first", "b_second" });
    scenario.expect_started({});
    scenario.expect_callback(10);
}

static void logs_the_score_with_the_queue_backlog()
{
    GreenWindowScenario scenario(4, { 100 }, 10, 0, "backfill", R"({"delay_price": 1000, "include_queue_delay": true})");
    queue_a_blocked_job_behind_the_head(scenario);
    GreenWindowSchedulingTestAccess::enable_debug_log(*scenario.scheduler);

    std::vector<std::string> records;
    loguru::add_callback("queue-delay-test", capture_log, &records, loguru::Verbosity_INFO);
    scenario.dispatch(0, { "a_head", "b_blocked" });
    loguru::remove_callback("queue-delay-test");

    require_green_window(records.size() == 1, "Expected one record, got " + std::to_string(records.size()));
    rapidjson::Document record;
    record.Parse(records[0].c_str());
    require_green_window(record["begin"].GetDouble() == 10, "Expected the window at 10, got " + records[0]);
    require_green_window(
        std::abs(record["impact"].GetDouble() - 2 * 310 * (10 * 90 + 1000 * (10 + 10) * (10 / 3600.0)) / 3.6e6) < 1e-12,
        "Unexpected impact in " + records[0]);
}

void test_delay_price_regressions()
{
    ignores_the_idle_of_the_hole();
    waits_only_when_the_gain_beats_the_delay_price();
    logs_the_priced_score();
    charges_the_wait_passed_on_to_the_queue();
    charges_a_job_that_only_fits_without_the_head();
    charges_a_job_that_only_fits_without_the_ones_ahead();
    leaves_out_queued_jobs_that_start_beside_the_head();
    leaves_out_displaced_jobs();
    logs_the_score_with_the_queue_backlog();
}
