#include "scenario.hpp"

// 4 machines and intensity 100 until 20, then 1, so a 2-node job released at 0
// that fits now is displaced to 20. Context jobs, whose names start with ctx_
// after the workload prefix, start as soon as they fit instead.
static const std::vector<double> CLEAN_FROM_20 = { 100, 100, 1 };

static void context_head_starts_at_once()
{
    GreenWindowScenario scenario(4, CLEAN_FROM_20, 20, 0, "easy");
    scenario.add_job("w0!ctx_1run_0001", 2, 10);
    scenario.add_job("w0!job_00001", 2, 10);
    scenario.dispatch(0, { "w0!ctx_1run_0001", "w0!job_00001" });
    scenario.expect_started({ "w0!ctx_1run_0001" });
    scenario.expect_callback(20);
}

static void score_mode_starts_a_context_job_behind_at_once()
{
    GreenWindowScenario scenario(4, CLEAN_FROM_20, 20, 0, "score");
    scenario.add_job("a_displaced", 2, 10);
    scenario.add_job("w0!ctx_2queued_0001", 2, 10);
    scenario.dispatch(0, { "a_displaced", "w0!ctx_2queued_0001" });
    scenario.expect_started({ "w0!ctx_2queued_0001" });
    scenario.expect_callback(20);
}

void test_context_job_regressions()
{
    context_head_starts_at_once();
    score_mode_starts_a_context_job_behind_at_once();
}
