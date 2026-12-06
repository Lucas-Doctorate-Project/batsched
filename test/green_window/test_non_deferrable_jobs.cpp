#include "scenario.hpp"

// 4 machines and intensity 100 until 20, then 1, so a 2-node job released at 0
// that fits now is displaced to 20. Jobs marked "deferrable": false in the
// workload start as soon as they fit instead.
static const std::vector<double> CLEAN_FROM_20 = { 100, 100, 1 };

static void non_deferrable_head_starts_at_once()
{
    GreenWindowScenario scenario(4, CLEAN_FROM_20, 20, 0, "easy");
    scenario.add_job("w0!urgent", 2, 10, 0, false);
    scenario.add_job("w0!job_00001", 2, 10);
    scenario.dispatch(0, { "w0!urgent", "w0!job_00001" });
    scenario.expect_started({ "w0!urgent" });
    scenario.expect_callback(20);
}

static void score_mode_starts_a_non_deferrable_job_behind_at_once()
{
    GreenWindowScenario scenario(4, CLEAN_FROM_20, 20, 0, "score");
    scenario.add_job("a_displaced", 2, 10);
    scenario.add_job("w0!urgent", 2, 10, 0, false);
    scenario.dispatch(0, { "a_displaced", "w0!urgent" });
    scenario.expect_started({ "w0!urgent" });
    scenario.expect_callback(20);
}

void test_non_deferrable_job_regressions()
{
    non_deferrable_head_starts_at_once();
    score_mode_starts_a_non_deferrable_job_behind_at_once();
}
