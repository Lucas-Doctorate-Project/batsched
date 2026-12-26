"""Greenfilling (EASY-CB) regressions. Run with batsim and batsched in PATH on the simulation host.

Two hosts. "long" holds one of them and "head" needs both, so "head" waits with a reservation at the
walltime end of "long" (40005) and starts when it really ends (20000). "small" fits beside "long" before
that reservation: it starts whenever backfilling is allowed, and otherwise only after "head", at 20100.
"""

import csv
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

FIXTURES = Path(__file__).resolve().parent
DAY = 86400
LONG = ("long", 0, 40000, 20000)
HEAD = ("head", 100, 900, 100)
SMALL = ("small", 7300, 900, 100)
WAITING_HEAD = [LONG, HEAD, SMALL]
AFTER_HEAD = 20100


def falling_but_dirty(t):
    """Falls at 7200, but stays far above the past day's mean until 10800."""
    return 10 if t < 0 else 100 if t < 7200 else 90 if t < 10800 else 5


def rising_but_clean(t):
    """Rises at 7200, but stays far below the past day's mean."""
    return 100 if t < 0 else 10 if t < 7200 else 20


class SchedulerFailed(Exception):
    pass


class GreenfillingTest(unittest.TestCase):
    def run_schedule(self, specs, options=None, intensity=falling_but_dirty, water=None, variant="greenfilling",
                     extra=None, trace_begin=-DAY):
        """Start times by job. extra adds or replaces workload fields of a job, by name."""
        extra = {"head": {"res": 2}, **(extra or {})}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trace = root / "trace.csv"
            with trace.open("w") as out:
                out.write("timestamp,zone,property,value\n")
                for t in range(trace_begin, 2 * DAY, 900):
                    out.write(f"{t},AS0,carbon_intensity,{intensity(t)}\n")
                    out.write(f"{t},AS0,water_intensity,{(water or intensity)(t)}\n")
            options_file = root / "options.json"
            options_file.write_text(json.dumps({"intensity_trace": str(trace), "intensity_zone": "AS0",
                                                "signal": "carbon", **(options or {})}))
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
                sim = subprocess.Popen(["batsim", "-p", FIXTURES / "platforms/green_window/green2hosts.xml",
                                        "-w", workload, "-e", root / "out", "--environmental-footprint-dynamic",
                                        FIXTURES / "traces/batsim_env_footprint.csv", *socket],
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
            with (root / "out_jobs.csv").open() as stream:
                return {j["job_id"]: float(j["starting_time"]) for j in csv.DictReader(stream)}

    def test_moving_average_follows_the_last_change_and_never_wakes_up(self):
        self.assertEqual(self.run_schedule(WAITING_HEAD)["small"], 7300)
        self.assertEqual(self.run_schedule(WAITING_HEAD, intensity=rising_but_clean)["small"], AFTER_HEAD)
        # Blocked at 7300, "small" could start from 10800, when the intensity falls. No event tells the scheduler.
        rises_then_falls = lambda t: 10 if t < 7200 else 20 if t < 10800 else 5
        self.assertEqual(self.run_schedule(WAITING_HEAD, intensity=rises_then_falls)["small"], AFTER_HEAD)


if __name__ == "__main__":
    unittest.main()
