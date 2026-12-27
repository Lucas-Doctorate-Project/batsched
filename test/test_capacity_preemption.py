"""Capacity preemption (EASY-CP) regressions. Run with batsim and batsched in PATH on the simulation host.

Two hosts, one of them withheld during the dirty block [3600, 25200) of each day. "a" and "b" hold both hosts when the
block begins, so one node is in excess. "a" asks for the shorter walltime, so it pauses at 3600 and the rest of it,
"a_p1", runs from 25200 on.
"""

import csv
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

FIXTURES = Path(__file__).resolve().parent
DAY = 86400
BLOCK = (3600, 25200)
A = ("a", 0, 40000, 30000)
B = ("b", 0, 50000, 30000)
PAUSED_A = {"a": (0, 3600), "a_p1": (25200, 51600), "b": (0, 30000)}
PAUSED_B = {"b": (0, 3600), "b_p1": (25200, 51600), "a": (0, 30000)}
DYNAMIC_JOBS = ("--enable-dynamic-jobs", "--forward-profiles-on-submission")


def dirty_block(t):
    return 100 if BLOCK[0] <= t % DAY < BLOCK[1] else 10


def dirty_midnight(t):
    """The block goes from 18 h of the first day to 6 h of the second."""
    return 100 if DAY - 21600 <= t < DAY + 21600 else 10


class SchedulerFailed(Exception):
    pass


class CapacityPreemptionTest(unittest.TestCase):
    def run_schedule(self, specs, options=None, variant="capacity_preemption", extra=None, profiles=None,
                     intensity=dirty_block, batsim_flags=DYNAMIC_JOBS):
        """(start, end) by job. extra adds or replaces workload fields of a job, and profiles replaces its profile, by
        name. self.pauses gets the logged pauses and self.nodes the nodes of each job."""
        extra = extra or {}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trace = root / "trace.csv"
            with trace.open("w") as out:
                out.write("timestamp,zone,property,value\n")
                for t in range(-DAY, 4 * DAY, 900):
                    out.write(f"{t},AS0,carbon_intensity,{intensity(t)}\n")
            options_file = root / "options.json"
            options_file.write_text(json.dumps({"intensity_trace": str(trace), "intensity_zone": "AS0",
                                                "signal": "carbon", "withheld_nodes": 1, **(options or {})}))
            workload = root / "workload.json"
            workload.write_text(json.dumps({
                "nb_res": 2,
                "jobs": [{"id": name, "res": 1, "walltime": walltime, "subtime": arrival, "profile": name,
                          **extra.get(name, {})}
                         for name, arrival, walltime, runtime in specs],
                "profiles": {**{name: {"type": "delay", "delay": runtime}
                                for name, arrival, walltime, runtime in specs}, **(profiles or {})},
            }))
            socket = ["--socket-endpoint", f"ipc://{root}/sock"]
            with (root / "log").open("w") as log:
                sched = subprocess.Popen(["batsched", "-v", variant, "--variant_options_filepath", options_file,
                                          *socket], stdout=log, stderr=log)
                sim = subprocess.Popen(["batsim", "-p", FIXTURES / "platforms/green_window/green2hosts.xml",
                                        "-w", workload, "-e", root / "out", "--environmental-footprint-dynamic",
                                        FIXTURES / "traces/batsim_env_footprint.csv", *batsim_flags, *socket],
                                       stdout=log, stderr=log)
                try:
                    if sched.wait(timeout=30) != 0:
                        raise SchedulerFailed((root / "log").read_text())
                    self.assertEqual(sim.wait(timeout=5), 0)
                finally:
                    for process in (sched, sim):
                        if process.poll() is None:
                            process.kill()
                            process.wait()
            marker = '{"event":"pause"'
            self.pauses = [json.loads(line[line.index(marker):]) for line in (root / "log").read_text().splitlines()
                           if marker in line]
            with (root / "out_jobs.csv").open() as stream:
                jobs = {job["job_id"]: job for job in csv.DictReader(stream)}
            self.nodes = {name: job["allocated_resources"] for name, job in jobs.items()}
            return {name: (float(job["starting_time"]), float(job["finish_time"])) for name, job in jobs.items()}

    # Which jobs pause

    def test_shortest_walltime_pauses_until_the_block_ends(self):
        self.assertEqual(self.run_schedule([A, B]), PAUSED_A)
        self.assertEqual(self.pauses, [{"event": "pause", "date": 3600, "resume": 25200, "job": "w0!a", "nodes": 1,
                                        "checkpoint_cost": 0}])

    def test_non_deferrable_job_does_not_pause(self):
        self.assertEqual(self.run_schedule([A, B], extra={"a": {"deferrable": False}}), PAUSED_B)

    def test_job_that_asks_to_end_inside_the_block_does_not_pause(self):
        short = ("a", 0, 25000, 20000)
        self.assertEqual(self.run_schedule([short, B]), {**PAUSED_B, "a": (0, 20000)})

    def test_job_wider_than_the_excess_does_not_pause(self):
        self.assertEqual(self.run_schedule([A], extra={"a": {"res": 2}}), {"a": (0, 30000)})

    def test_nothing_pauses_without_excess(self):
        self.assertEqual(self.run_schedule([A]), {"a": (0, 30000)})

    def test_head_wider_than_the_cap_keeps_the_jobs_running(self):
        schedule = self.run_schedule([A, B, ("wide", 100, 900, 100)], extra={"wide": {"res": 2}})
        self.assertEqual(schedule, {"a": (0, 30000), "b": (0, 30000), "wide": (30000, 30100)})

    def test_job_pauses_at_most_once(self):
        # Both jobs also cross the block of the next day, [90000, 111600). It is the turn of "b", whose rest needs all
        # the walltime left.
        schedule = self.run_schedule([("a", 0, 150000, 120000), ("b", 0, 160000, 160000)])
        self.assertEqual(schedule, {"a": (0, 3600), "a_p1": (25200, 141600), "b": (0, 90000), "b_p1": (111600, 181600)})

    def test_block_cut_at_midnight_pauses_jobs_once(self):
        # The arrival after midnight issues a new plan, in which the block in progress begins at midnight.
        specs = [("a", 0, 200000, 150000), ("b", 0, 210000, 150000), ("c", DAY + 1, 900, 100)]
        schedule = self.run_schedule(specs, intensity=dirty_midnight)
        self.assertEqual(schedule, {"a": (0, DAY - 21600), "a_p1": (DAY + 21600, 193200), "b": (0, 150000),
                                    "c": (150000, 150100)})

    # What is left of a paused job

    def test_rest_of_a_job_keeps_its_nodes(self):
        self.run_schedule([A, B])
        self.assertEqual(self.nodes["a_p1"], self.nodes["a"])

    def test_checkpoint_cost_extends_the_rest(self):
        schedule = self.run_schedule([A, B], options={"checkpoint_cost_seconds": 600})
        self.assertEqual(schedule, {**PAUSED_A, "a_p1": (25200, 52200)})

    def test_computation_is_split_as_a_delay_is(self):
        compute = {"type": "parallel_homogeneous", "cpu": 30000 * 1e8, "com": 0}
        schedule = self.run_schedule([A, B], options={"checkpoint_cost_seconds": 600}, profiles={"a": compute})
        self.assertAlmostEqual(schedule["a_p1"][1], 52200, places=3)

    def test_job_that_uses_all_its_walltime_still_finishes(self):
        schedule = self.run_schedule([("a", 0, 40000, 40000), B], options={"checkpoint_cost_seconds": 600})
        self.assertEqual(schedule["a_p1"], (25200, 62200))

    def test_job_that_ends_as_the_block_begins_leaves_no_rest(self):
        self.assertEqual(self.run_schedule([("a", 0, 40000, 3600), B]), {"a": (0, 3600), "b": (0, 30000)})

    # The queue

    def test_paused_job_resumes_before_the_head(self):
        # "c" fits on the node that "a" left, which stays withheld during the block and then goes back to "a".
        schedule = self.run_schedule([A, B, ("c", 100, 900, 100)])
        self.assertEqual(schedule, {**PAUSED_A, "c": (30000, 30100)})

    def test_decisions_ignore_the_run_times(self):
        longer = self.run_schedule([("a", 0, 40000, 35000), ("b", 0, 50000, 45000)])
        self.assertEqual(longer["a"], PAUSED_A["a"])
        self.assertEqual(longer["a_p1"][0], PAUSED_A["a_p1"][0])

    # When it is the policy below

    def test_zero_withheld_nodes_is_easy(self):
        specs = [A, B, ("c", 100, 900, 100)]
        easy = self.run_schedule(specs, variant="easy_bf", batsim_flags=())
        self.assertEqual(self.run_schedule(specs, options={"withheld_nodes": 0}), easy)

    def test_cost_above_the_gain_is_easy_cc_current(self):
        # The block is 2.08 times above the mean of the day for 21600 s, which pays for at most 44861 s.
        specs = [A, B, ("c", 100, 900, 100), ("d", 26000, 900, 100)]
        current = self.run_schedule(specs, options={"plan_ahead": False}, variant="capacity_withholding",
                                    batsim_flags=())
        self.assertEqual(self.run_schedule(specs, options={"checkpoint_cost_seconds": 44900}), current)
        self.assertNotEqual(self.run_schedule(specs, options={"checkpoint_cost_seconds": 44800}), current)

    # Refused setups

    def test_plan_ahead_is_refused(self):
        with self.assertRaisesRegex(SchedulerFailed, "takes no plan_ahead"):
            self.run_schedule([A], options={"plan_ahead": True})

    def test_negative_checkpoint_cost_is_refused(self):
        with self.assertRaisesRegex(SchedulerFailed, "nonnegative checkpoint_cost_seconds"):
            self.run_schedule([A], options={"checkpoint_cost_seconds": -1})

    def test_batsim_without_dynamic_jobs_is_refused(self):
        with self.assertRaisesRegex(SchedulerFailed, "--enable-dynamic-jobs"):
            self.run_schedule([A], batsim_flags=())


if __name__ == "__main__":
    unittest.main()
