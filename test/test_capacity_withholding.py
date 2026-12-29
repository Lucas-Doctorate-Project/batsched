"""Capacity withholding regressions. Run with batsim and batsched in PATH on the simulation host.

On two hosts, one node is withheld during the dirtiest quarter of each day. The trace makes
[3600, 25200) the dirty block of day 0 for carbon, and [43200, 64800) the dirty block of the
previous day (repeated by the previous-day forecast) and of water.
"""

import csv
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

FIXTURES = Path(__file__).resolve().parent
DAY = 86400
CARBON_BLOCK = (3600, 25200)
OTHER_BLOCK = (43200, 64800)
# "long" holds one node through the day, so a second one-node job only runs outside a block
LONG = ("long", 0, 200000, 100000)


def is_dirty(t, block):
    return block[0] <= t % DAY < block[1]


class CapacityWithholdingTest(unittest.TestCase):
    def run_schedule(self, specs, variant="capacity_withholding", options=None, extra=None, intensity=None):
        """Start times by job. extra adds or replaces workload fields of a job, by name. intensity(t) replaces the
        carbon trace. self.plans gets the logged plans."""
        extra = extra or {}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trace = root / "trace.csv"
            with trace.open("w") as out:
                out.write("timestamp,zone,property,value\n")
                for t in range(-DAY, 4 * DAY, 900):
                    carbon = is_dirty(t, OTHER_BLOCK if t < 0 else CARBON_BLOCK)
                    value = intensity(t) if intensity else (100 if carbon else 10)
                    out.write(f"{t},AS0,carbon_intensity,{value}\n")
                    out.write(f"{t},AS0,water_intensity,{100 if is_dirty(t, OTHER_BLOCK) else 10}\n")
            setup = {"intensity_trace": str(trace), "intensity_zone": "AS0", "signal": "carbon",
                     "withheld_nodes": 1, **(options or {})}
            options_file = root / "options.json"
            options_file.write_text(json.dumps(setup))
            workload = root / "workload.json"
            workload.write_text(json.dumps({
                "nb_res": 2,
                "jobs": [{"id": name, "res": 1, "walltime": walltime, "subtime": arrival, "profile": name,
                          **extra.get(name, {})}
                         for name, arrival, walltime, runtime in specs],
                "profiles": {name: {"type": "delay", "delay": runtime}
                             for name, arrival, walltime, runtime in specs},
            }))
            socket = ["--socket-endpoint", f"ipc://{root}/sock"]
            with (root / "log").open("w") as log:
                sched = subprocess.Popen(["batsched", "-v", variant, "--variant_options_filepath", options_file,
                                          *socket], stdout=log, stderr=log)
                try:
                    subprocess.run(["batsim", "-p", FIXTURES / "platforms/green_window/green2hosts.xml",
                                    "-w", workload, "-e", root / "out", "--environmental-footprint-dynamic",
                                    FIXTURES / "traces/batsim_env_footprint.csv", *socket],
                                   stdout=log, stderr=log, check=True, timeout=30)
                    self.assertEqual(sched.wait(timeout=5), 0)
                finally:
                    if sched.poll() is None:
                        sched.kill()
                        sched.wait()
            marker = '{"event":"capacity_'
            self.plans = [json.loads(line[line.index(marker):]) for line in (root / "log").read_text().splitlines()
                          if marker in line]
            with (root / "out_jobs.csv").open() as stream:
                return {j["job_id"]: float(j["starting_time"]) for j in csv.DictReader(stream)}

    def test_zero_withheld_nodes_is_easy(self):
        specs = [LONG, ("a", 7200, 900, 100), ("b", 7300, 7200, 3600), ("c", 7400, 900, 100)]
        easy = self.run_schedule(specs, variant="easy_bf")
        self.assertEqual(self.run_schedule(specs, options={"withheld_nodes": 0}), easy)
        self.assertEqual(easy["a"], 7200)

    def test_joint_signal_ranks_slots_by_scaled_weight(self):
        # Both series jump by 90. Smaller carbon sigma puts more weight on its
        # block. With equal scales the earlier block wins the tie.
        for sigma, start in [(1, 25200), (2, 25200), (4, 7200)]:
            with self.subTest(carbon_sigma=sigma):
                options = dict(signal="joint", alpha=.5, carbon_sigma=sigma, water_sigma=2)
                schedule = self.run_schedule([LONG, ("probe", 7200, 900, 100)], options=options)
                self.assertEqual(schedule["probe"], start)

    def test_arrival_in_a_block_waits_for_its_end(self):
        self.assertEqual(self.run_schedule([LONG, ("probe", 7200, 900, 100)]), {"long": 0, "probe": 25200})

    def test_walltime_crossing_a_block_waits(self):
        # The job would end long before the block, but it plans by walltime.
        self.assertEqual(self.run_schedule([LONG, ("probe", 1, 7200, 100)]), {"long": 0, "probe": 25200})

    def test_without_plan_ahead_a_job_runs_into_the_next_block(self):
        # The same job waits for the block's end when the plan looks ahead (test above).
        schedule = self.run_schedule([LONG, ("probe", 1, 7200, 100)], options={"plan_ahead": False})
        self.assertEqual(schedule, {"long": 0, "probe": 1})
        self.assertEqual(self.plans[0]["plan_ahead"], False)

    def test_without_plan_ahead_the_block_in_progress_still_holds(self):
        # "early" frees its node inside the block. "a", "b" and "c" arrive before, at and after its begin.
        specs = [LONG, ("early", 0, 7200, 5000), ("a", 3599, 900, 100), ("b", 3600, 900, 100), ("c", 7200, 900, 100)]
        schedule = self.run_schedule(specs, options={"plan_ahead": False})
        self.assertEqual(schedule, {"long": 0, "early": 0, "a": 25200, "b": 25300, "c": 25400})

    def test_without_plan_ahead_a_wide_head_and_a_non_deferrable_job_start(self):
        options = {"plan_ahead": False}
        self.assertEqual(self.run_schedule([("wide", 7200, 70000, 100)], options=options,
                                           extra={"wide": {"res": 2}}), {"wide": 7200})
        schedule = self.run_schedule([LONG, ("probe", 7200, 900, 100)], options=options,
                                     extra={"probe": {"deferrable": False}})
        self.assertEqual(schedule["probe"], 7200)

    def test_plan_ahead_is_the_default(self):
        specs = [LONG, ("a", 1, 7200, 100), ("b", 7200, 900, 100), ("c", 30000, 70000, 100)]
        default = self.run_schedule(specs)
        plans = self.plans
        self.assertEqual(self.run_schedule(specs, options={"plan_ahead": True}), default)
        self.assertEqual(self.plans, plans)
        self.assertNotIn("plan_ahead", plans[0])

    def test_head_wider_than_the_cap_does_not_starve(self):
        # Two nodes for longer than the 18 clean hours of a day: under a one-node cap it never fits.
        schedule = self.run_schedule([("wide", 7200, 70000, 100)], extra={"wide": {"res": 2}})
        self.assertEqual(schedule, {"wide": 7200})

    def test_head_starts_beside_the_withheld_node_when_a_job_ends_early(self):
        # "full" starts at 900 and asks for both nodes until 8100, where the head is reserved. It ends at 5900, inside the
        # block, and leaves both nodes free: one is withheld and the other is enough for the head.
        specs = [("first", 0, 900, 900), ("full", 1, 7200, 5000), ("head", 2, 3600, 100)]
        for plan_ahead in (True, False):
            with self.subTest(plan_ahead=plan_ahead):
                schedule = self.run_schedule(specs, options={"plan_ahead": plan_ahead}, extra={"full": {"res": 2}})
                self.assertEqual(schedule, {"first": 0, "full": 900, "head": 5900})

    def test_event_inside_a_block_with_no_free_node(self):
        # "full" holds both nodes when the block begins, so nothing is withheld there; "c" wakes the scheduler inside it.
        specs = [("full", 0, 7200, 7000), ("b", 100, 900, 100), ("c", 4000, 900, 100)]
        schedule = self.run_schedule(specs, extra={"full": {"res": 2}})
        self.assertEqual(schedule, {"full": 0, "b": 7000, "c": 7100})

    def test_non_deferrable_job_starts_at_arrival(self):
        for deferrable, start in ((True, 25200), (False, 7200)):
            with self.subTest(deferrable=deferrable):
                schedule = self.run_schedule([LONG, ("probe", 7200, 900, 100)],
                                             extra={"probe": {"deferrable": deferrable}})
                self.assertEqual(schedule, {"long": 0, "probe": start})

    def test_previous_day_and_known_future_choose_different_blocks(self):
        for forecast, start in (("known_future", 25200), ("previous_day", 7200)):
            with self.subTest(forecast=forecast):
                schedule = self.run_schedule([LONG, ("probe", 7200, 900, 100)], options={"forecast": forecast})
                self.assertEqual(schedule["probe"], start)

    def test_reservation_left_inside_a_new_block_moves_to_its_end(self):
        # The head reserves r's walltime end (100000), clean in the day-0 plan. z's arrival issues the
        # day-1 plan, which makes [90000, 111600) dirty while no node is free, and r ends early inside it.
        specs = [("long", 0, 200000, 150000), ("r", 70000, 30000, 25000), ("head", 80000, 20000, 100),
                 ("z", 87000, 900, 100)]
        schedule = self.run_schedule(specs, options={"forecast": "previous_day"})
        self.assertEqual(schedule["head"], 111600)

    def test_gate_equality_and_empty_reissue(self):
        def trace(t):
            return 5 if t < 21600 else 1

        self.run_schedule([("a", 0, 60, 10), ("b", DAY + 1, 60, 10)],
                          options={"min_dirty_premium": 1.5}, intensity=trace)
        self.assertEqual(self.plans[0]["blocks"], [[0, 21600]])
        self.assertEqual(self.plans[1]["blocks"], [])
        self.assertEqual(self.plans[1]["targets"], [])

    def test_closed_today_but_walltime_overlaps_tomorrow(self):
        starts = self.run_schedule([("long", 0, 200000, 150000), ("p", DAY - 100, 500, 10)], options={"min_dirty_premium": 0.5},
                                   intensity=lambda t: 5 if DAY <= t < DAY + 21600 else 1)
        self.assertEqual(self.plans[0]["blocks"], [[DAY, DAY + 21600]])
        self.assertEqual(starts["p"], DAY + 21600)

    def test_previous_day_repeats_and_releases_a_pending_reservation(self):
        starts = self.run_schedule([LONG, ("p", DAY - 100, 500, 10), ("wake", DAY + 1, 60, 10)],
                                   options={"min_dirty_premium": 0.5, "forecast": "previous_day"},
                                   intensity=lambda t: 5 if -DAY <= t < -DAY + 21600 else 1)
        self.assertEqual(self.plans[0]["blocks"], [[0, 21600], [DAY, DAY + 21600]])
        self.assertEqual(self.plans[1]["blocks"], [])
        self.assertEqual(starts["p"], DAY + 1)

    def test_block_targets_change_at_midnight(self):
        def trace(t):
            if DAY - 21600 <= t < DAY:
                return 10
            return 6 if DAY <= t < DAY + 21600 else 2

        options = {"block_contrast_sigma": 5, "withheld_nodes": 10}
        self.run_schedule([("p", 0, 60, 10)], options=options, intensity=trace)
        self.assertEqual(self.plans[0]["blocks"], [[DAY - 21600, DAY + 21600]])
        self.assertEqual(self.plans[0]["targets"], [4])
        self.run_schedule([("p", 0, 60, 10)], options=options,
                          intensity=lambda t: 12 if DAY - 21600 <= t < DAY else trace(t))
        self.assertEqual(self.plans[0]["blocks"], [[DAY - 21600, DAY], [DAY, DAY + 21600]])
        self.assertEqual(self.plans[0]["targets"], [6, 4])

    def test_block_uses_frozen_past_even_at_second_midnight(self):
        self.run_schedule([("p", 0, 60, 10)], options={"block_contrast_sigma": 0, "forecast": "previous_day"},
                          intensity=lambda t: 10 if t >= -21600 else 1)
        self.assertEqual(self.plans[0]["targets"], [1, 1])
        self.assertEqual(self.plans[0]["blocks"], [[DAY - 21600, DAY], [2 * DAY - 21600, 2 * DAY]])

    def test_adaptive_guards_and_disabled_output(self):
        specs = [LONG, ("p", 7200, 900, 100)]
        expected = self.run_schedule(specs)
        self.assertEqual(self.plans[0]["event"], "capacity_blocks")
        for options in ({"min_dirty_premium": 0}, {"block_contrast_sigma": 1}):
            self.assertEqual(self.run_schedule(specs, options=options), expected)
            starts = self.run_schedule(specs, options=options, extra={"p": {"deferrable": False}})
            self.assertEqual(starts["p"], 7200)
            wide = self.run_schedule([("wide", 7200, 70000, 100)], options=options, extra={"wide": {"res": 2}})
            self.assertEqual(wide["wide"], 7200)

    def test_flat_zero_day(self):
        for options, targets in (({"min_dirty_premium": 0}, [1, 1]), ({"min_dirty_premium": 0.1}, []),
                                 ({"block_contrast_sigma": 0}, [])):
            self.run_schedule([("p", 0, 60, 10)], options=options, intensity=lambda t: 0)
            self.assertEqual(self.plans[0]["targets"], targets)

    def test_water_signal_reads_its_own_series(self):
        for signal, start in (("carbon", 25200), ("water", 7200)):
            with self.subTest(signal=signal):
                schedule = self.run_schedule([LONG, ("probe", 7200, 900, 100)], options={"signal": signal})
                self.assertEqual(schedule["probe"], start)


if __name__ == "__main__":
    unittest.main()
