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
PAST_DAY = {"backfill_reference": "past_day_mean"}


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

    # The default rule

    def test_moving_average_is_the_default(self):
        for intensity in (falling_but_dirty, rising_but_clean):
            with self.subTest(intensity=intensity.__name__):
                explicit = self.run_schedule(WAITING_HEAD, {"backfill_reference": "moving_average",
                                                            "exempt_walltime_seconds": 0}, intensity)
                self.assertEqual(self.run_schedule(WAITING_HEAD, intensity=intensity), explicit)

    def test_moving_average_follows_the_last_change_and_never_wakes_up(self):
        self.assertEqual(self.run_schedule(WAITING_HEAD)["small"], 7300)
        self.assertEqual(self.run_schedule(WAITING_HEAD, intensity=rising_but_clean)["small"], AFTER_HEAD)
        # Blocked at 7300, "small" could start from 10800, when the intensity falls. No event tells the scheduler.
        rises_then_falls = lambda t: 10 if t < 7200 else 20 if t < 10800 else 5
        self.assertEqual(self.run_schedule(WAITING_HEAD, intensity=rises_then_falls)["small"], AFTER_HEAD)

    # The past day's mean

    def test_past_day_mean_follows_the_level(self):
        self.assertEqual(self.run_schedule(WAITING_HEAD, PAST_DAY, rising_but_clean)["small"], 7300)

    def test_blocked_job_starts_when_the_intensity_falls_to_the_mean(self):
        self.assertEqual(self.run_schedule(WAITING_HEAD, PAST_DAY), {"long": 0, "head": 20000, "small": 10800})

    def test_every_blocked_job_is_reconsidered(self):
        # Nobody arrives or ends at 10800. The traversal must reach "a" past "wide", which does not fit.
        specs = [LONG, HEAD, ("wide", 7300, 900, 100), ("a", 7400, 900, 100), ("b", 7500, 900, 100)]
        starts = self.run_schedule(specs, PAST_DAY, extra={"wide": {"res": 2}})
        self.assertEqual((starts["a"], starts["b"]), (10800, 10900))

    def test_backfill_never_delays_the_head(self):
        # "small" would still run at the reservation of "head", on a host that "head" needs.
        starts = self.run_schedule([LONG, HEAD, ("small", 7300, 50000, 30000)], PAST_DAY)
        self.assertEqual(starts, {"long": 0, "head": 20000, "small": AFTER_HEAD})

    def test_head_of_the_queue_starts_in_a_dirty_period(self):
        self.assertEqual(self.run_schedule([("head", 7300, 900, 100)], PAST_DAY), {"head": 7300})

    def test_flat_intensity_is_easy(self):
        # The mean of equal values carries rounding noise, which must not block anything.
        specs = [LONG, HEAD, *((f"small{t}", t, 600, 100) for t in range(700, 19000, 900))]
        easy = self.run_schedule(specs, variant="easy_bf")
        for value in (0, 0.1, 387.502):
            with self.subTest(value=value):
                self.assertEqual(self.run_schedule(specs, PAST_DAY, lambda t: value), easy)

    def test_scale_and_offset_change_nothing(self):
        for intensity in (falling_but_dirty, rising_but_clean):
            with self.subTest(intensity=intensity.__name__):
                self.assertEqual(self.run_schedule(WAITING_HEAD, PAST_DAY, lambda t: 3 * intensity(t) + 50),
                                 self.run_schedule(WAITING_HEAD, PAST_DAY, intensity))

    def test_the_future_changes_nothing(self):
        for later in (0, 1000):
            with self.subTest(later=later):
                starts = self.run_schedule(WAITING_HEAD, PAST_DAY,
                                           lambda t: falling_but_dirty(t) if t <= 10800 else later)
                self.assertEqual(starts["small"], 10800)

    def test_the_mean_covers_exactly_the_last_day(self):
        # One very dirty step raises the mean above 20 for as long as it is among the last 24 h.
        # It leaves the mean at 7200, so "small" is blocked from then on and until 10800.
        def intensity(t):
            return 10000 if t == 6300 - DAY else 10 if t < 0 else 20 if t < 10800 else 5

        for arrival, start in ((7100, 7100), (7300, 10800)):
            with self.subTest(arrival=arrival):
                starts = self.run_schedule([LONG, HEAD, ("small", arrival, 900, 100)], PAST_DAY, intensity)
                self.assertEqual(starts["small"], start)

    def test_water_signal_reads_its_own_series(self):
        for signal, start in (("carbon", 10800), ("water", 7300)):
            with self.subTest(signal=signal):
                starts = self.run_schedule(WAITING_HEAD, {**PAST_DAY, "signal": signal}, water=rising_but_clean)
                self.assertEqual(starts["small"], start)

    # Jobs that pass whatever the intensity

    def test_exemption_reads_the_requested_walltime(self):
        for walltime, start in ((3600, 7300), (3601, 10800)):
            with self.subTest(walltime=walltime):
                starts = self.run_schedule([LONG, HEAD, ("small", 7300, walltime, 100)],
                                           {**PAST_DAY, "exempt_walltime_seconds": 3600})
                self.assertEqual(starts["small"], start)

    def test_exemption_also_applies_to_the_moving_average(self):
        for exempt, start in ((899, AFTER_HEAD), (900, 7300)):
            with self.subTest(exempt=exempt):
                starts = self.run_schedule(WAITING_HEAD, {"exempt_walltime_seconds": exempt}, rising_but_clean)
                self.assertEqual(starts["small"], start)

    def test_non_deferrable_job_backfills_in_a_dirty_period(self):
        starts = self.run_schedule(WAITING_HEAD, PAST_DAY, extra={"small": {"deferrable": False}})
        self.assertEqual(starts["small"], 7300)

    # Refused configurations

    def test_past_day_mean_needs_the_day_before(self):
        with self.assertRaisesRegex(SchedulerFailed, "needs the 24 hours of carbon_intensity"):
            self.run_schedule(WAITING_HEAD, PAST_DAY, trace_begin=0)
        self.run_schedule(WAITING_HEAD, trace_begin=0)  # the moving average does not

    def test_invalid_options_are_refused(self):
        for options in ({"backfill_reference": "daily_mean"}, {"backfill_reference": 1},
                        {"exempt_walltime_seconds": -1}, {"exempt_walltime_seconds": "3600"}):
            with self.subTest(options=options), self.assertRaisesRegex(SchedulerFailed, next(iter(options))):
                self.run_schedule(WAITING_HEAD, options)


if __name__ == "__main__":
    unittest.main()
