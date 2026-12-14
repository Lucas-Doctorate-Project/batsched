[![pipeline status](https://framagit.org/batsim/batsched/badges/master/pipeline.svg)](https://framagit.org/batsim/batsched/pipelines)
[![coverage](https://img.shields.io/codecov/c/github/oar-team/batsched.svg)](https://codecov.io/gh/oar-team/batsched)
[![changelog](https://img.shields.io/badge/doc-changelog-blue.svg)](./CHANGELOG.md)

**batsched** is a set of [Batsim]-compatible algorithms implemented in C++.

## Install
### For [Nix] users
``` bash
# Up-to-date version
nix-env -iA batsched-master -f 'https://github.com/oar-team/nur-kapack/archive/master.tar.gz'
# Latest release
nix-env -iA batsched -f 'https://github.com/oar-team/nur-kapack/archive/master.tar.gz'
```

### Manually
``` bash
git clone https://framagit.org/batsim/batsched.git
mkdir -p batsched/build
cd batsched/build
cmake ..
make
make install
```

Up-to-date dependencies and versions are fully defined in [batsched's CI nix recipe](./release.nix).  
Here is a quick (and probably outdated) list:
- decent clang/gcc and cmake
- zmq (C and C++)
- redox (hiredis + libev)
- [loguru]
- [intervalset]
- decent boost, gmp, rapidjson...

[Batsim]: https://framagit.org/batsim/batsim/
[intervalset]: https://framagit.org/batsim/intervalset
[loguru]: https://github.com/emilk/loguru
[Nix]: https://nixos.org/nix/

## CATS-based admission with EASY

The `cats` variant scores a job once at submission using its requested walltime. It searches starts spaced by one trace step from arrival, including arrival and the maximum delay. Its forecast repeats the last 24 hours of completed intensity samples. It selects the earliest minimum integrated intensity and wakes EASY when the job becomes eligible. Before eligibility the job occupies no nodes and holds no reservation. Eligible jobs retain their original submission time for FCFS. Non-deferrable jobs enter EASY immediately.

Pass a JSON file with `--variant_options_filepath`. For example:

```json
{"history_file": "carbon-with-history.csv", "max_delay_seconds": 21600}
```

The CSV uses the Batsim trace columns `timestamp,zone,property,value` and the series `AS0,carbon_intensity`. To score water instead, add `"signal": "water"` and supply the series `AS0,water_intensity`. The option accepts the same values as in `green_window_scheduling`, and `carbon` is the default. Supply a regular grid dividing 24 hours and include the day before time zero with negative timestamps. Use `max_delay_seconds = 0` to check EASY equivalence. The log records `cats_admission JOB SUBMITTED ELIGIBLE` for each arrival.


## Capacity withholding with EASY

The `capacity_withholding` variant is EASY with `withheld_nodes` nodes kept out of the plan during the dirtiest slots of each day. At the first decision of each day it plans that day and the next from the forecast. The dirty slots of a day are the `dirty_fraction` share of its trace steps with the highest forecast intensity, the earliest first among equal values. In each dirty block the plan gets fake jobs on the free nodes, up to the withheld nodes, so a job starts only if its walltime fits beside them. Running jobs and the head's existing reservation are never moved. A head wider than the machine minus the withheld nodes shrinks the cap while it waits, so it never starves. Nothing is withheld while a non-deferrable job waits. At the end of each block the whole queue is traversed again.

```json
{"intensity_trace": "trace.csv", "intensity_zone": "AS0", "signal": "carbon", "withheld_nodes": 200, "dirty_fraction": 0.25}
```

`signal` is `carbon` or `water`. `forecast` is `known_future` (default) or `previous_day`, which repeats the 24 hours of completed samples before midnight for both days and needs the day before time zero in the trace. The trace step must divide 24 hours. With `withheld_nodes = 0` (default) the variant is EASY. The log records one `{"event":"capacity_blocks","issued":…,"withheld_nodes":…,"blocks":[[begin,end],…]}` record per plan.

## Non-deferrable jobs

A job with `"deferrable": false` in the workload is never delayed for the environment. `cats` admits it at arrival, `green_window_scheduling` starts it as soon as it fits, and `greenfilling` backfills it even when the intensity is above its moving average. Jobs are deferrable by default. Batsim forwards the field to the scheduler with the rest of the job description.

## Delay price in green window scheduling

By default, `green_window_scheduling` scores a window by the job's energy in it plus the idle energy of its nodes from the first time it could run until the window. The idle term acts as a hidden delay cost, priced per node and by `idle_watts`. With the `delay_price` option the score is instead `nodes x (computing_watts - idle_watts) x (intensity integral over the window + delay_price x walltime x delay in hours)`. The first term is what running in the window adds to the footprint when the nodes stay on, so `idle_watts` scales the score but does not change the choice. The second prices the delay by area, like the area-weighted response time. One hour of delay costs as much as running the job at an intensity `delay_price` higher, so the price is in the signal's unit per kWh per hour, such as `{"delay_price": 0.9}` for 0.9 gCO2eq/kWh per hour. 0 scores the footprint alone. Leave the option out to keep the original score.

`delay_price` charges only the held job's own wait. While its nodes are held they idle, so on a full machine the jobs waiting for capacity wait longer too. With `"price_queue_delay": true` the score also charges that wait, replacing `walltime` above by `walltime + B / machine nodes`, where `B` is nodes x walltime summed over the queued jobs that cannot start at the decision. A hold of `nodes` for `d` hours delays each of them by about `nodes x d / machine nodes`, so their area-weighted wait grows by `nodes x d x B / machine nodes`. Jobs that fit at the decision and jobs already displaced are left out, so with nobody waiting for capacity the option changes nothing. It needs `delay_price`.

## Intensity information in the six-hour comparison

Both `cats` and `green_window_scheduling` accept a `forecast` option. The default for `cats` is `previous_day`. The default for `green_window_scheduling` is `known_future`. Set either explicitly to cross the same policies with both information sources.

With `previous_day`, the scheduler freezes the most recent 24 hours of completed samples at the decision and repeats that day for the entire lookahead, including runs longer than 24 hours. Supply pre-window history in the scheduler's CSV. With `known_future`, score the candidate execution interval against the realized intensity trace. The simulator accounts both modes against the realized trace. CATS issues its forecast at submission, and the head policy issues it when it searches for a start for a runnable head.
