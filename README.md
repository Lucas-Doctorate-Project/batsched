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

## Joint carbon and water signal

The environmental policies decide by the `signal` option: `carbon`, `water` or `joint`. With `joint`, `cats`, `green_window_scheduling`, `greenfilling`, `capacity_withholding` and `capacity_preemption` decide by a weighted mean of both intensities:

```text
joint_intensity = w * carbon_intensity + (1 - w) * water_intensity
w               = alpha * water_sigma / (alpha * water_sigma + (1 - alpha) * carbon_sigma)
```

`alpha` in [0, 1] is the weight of carbon once each intensity is divided by its own standard deviation. At 0 and 1 the signal is plain water or carbon, and the deviations are not needed. For example, with CATS:

```json
{"history_file": "history.csv", "max_delay_seconds": 21600, "signal": "joint", "alpha": 0.5, "carbon_sigma": 30.0, "water_sigma": 0.2}
```

- Take `carbon_sigma` and `water_sigma` from data that is available before the run, such as the hourly means of the 28 days before it. The scheduler never computes them from the trace, which holds the future.
- The trace needs `carbon_intensity` and `water_intensity` in the same zone, on the same regular grid.
- The joint signal only drives the decisions and has no physical unit. Batsim still accounts carbon and water separately.
- `delay_price` is in the unit of the joint signal, so take it as a multiple of the standard deviation of the joint signal.
- `alpha` has nothing to do with the `smoothing_factor` of `greenfilling`.

## CATS-based admission with EASY

The `cats` variant scores a job once at submission using its requested walltime. It searches starts spaced by one trace step from arrival, including arrival and the maximum delay. Its forecast repeats the last 24 hours of completed intensity samples. It selects the earliest minimum integrated intensity and wakes EASY when the job becomes eligible. Before eligibility the job occupies no nodes and holds no reservation. Eligible jobs retain their original submission time for FCFS. Non-deferrable jobs enter EASY immediately.

Pass a JSON file with `--variant_options_filepath`. For example:

```json
{"history_file": "carbon-with-history.csv", "max_delay_seconds": 21600}
```

The CSV uses the Batsim trace columns `timestamp,zone,property,value` and the series `AS0,carbon_intensity`. To score water instead, add `"signal": "water"` and supply the series `AS0,water_intensity`. The option accepts the same values as in `green_window_scheduling`, and `carbon` is the default. Supply a regular grid dividing 24 hours and include the day before time zero with negative timestamps. Use `max_delay_seconds = 0` to check EASY equivalence. The log records `cats_admission JOB SUBMITTED ELIGIBLE` for each arrival.


## Capacity withholding with EASY

The `capacity_withholding` variant (EASY-CC) is EASY that keeps `withheld_nodes` nodes idle during the dirtiest hours of each day.

1. **Plan.** At the first event of each day, it plans that day and the next. The dirty slots of a day are the `dirty_fraction` share of its trace steps with the highest forecast intensity, the earliest first among equal values. Contiguous dirty slots form a block.
2. **Withhold.** At every event, fake jobs take up to `withheld_nodes` free nodes in every block ahead. EASY plans by walltime around them, so a job starts only if it fits beside them.
3. **Return.** When a block ends, the scheduler wakes up and tries the whole queue again.

```json
{"intensity_trace": "trace.csv", "intensity_zone": "AS0", "signal": "carbon", "withheld_nodes": 200, "dirty_fraction": 0.25}
```

With `"plan_ahead": false` (default `true`), only the block in progress is withheld. A job may then start before a block and run into it. No node idles ahead of a block because of a long walltime, but the withholding reaches `withheld_nodes` only as running jobs end. The blocks are the same.

By default every block withholds the same number of nodes, even on a day when the intensity hardly changes. Two options adapt the plan to the forecast. Only one can be set, and both work with either value of `plan_ahead`:

- `min_dirty_premium` skips whole days. A day has blocks only if the mean of its dirty slots is at least this fraction above the mean of the day. With 0.1, a day with a mean of 300 g/kWh needs dirty slots of 330 g/kWh or more on average.
- `block_contrast_sigma` scales each block. The contrast is the mean of the block minus the mean of the six hours after it, when the withheld work tends to run. The block withholds `withheld_nodes * min(1, contrast / (2 * block_contrast_sigma))` nodes, and none if the contrast is not positive. Use the standard deviation of the signal, taken from data before the run. One deviation of contrast then withholds half of the nodes, and two or more withhold all of them. The trace step must divide six hours, and `known_future` needs six hours of trace after each block.

- Running jobs never move. The head of the queue is reserved again at every event, before anything backfills, so it starts as soon as it fits beside the withheld nodes.
- A head that needs more than the nodes left shrinks the withholding while it waits, so it never starves.
- Nothing is withheld while a non-deferrable job waits.
- With `withheld_nodes = 0` (default) the variant is EASY.

`forecast` is `known_future` (default) or `previous_day`. The latter repeats the 24 hours of completed samples before midnight for both days, and needs the day before time zero in the trace. The trace step must divide 24 hours. The log records one `{"event":"capacity_blocks","issued":…,"withheld_nodes":…,"blocks":[[begin,end],…]}` record per plan, plus `"plan_ahead":false` when the option is off. With an adaptive option the event is `capacity_plan`, and `"targets":[…]` gives the nodes of each block.

## Pausing running jobs with EASY

The `capacity_preemption` variant (EASY-CP) is `capacity_withholding` with only the block in progress withheld, plus a pause for running jobs. There, the withheld nodes are reached only as running jobs end. Here, jobs pause when the block begins.

1. **Choose.** At the first event of a block, the excess is the number of nodes that must leave so that `withheld_nodes` are idle. A running job may pause if it is deferrable and has walltime left for the rest of the block. Jobs are taken from the shortest walltime to the longest, and one that is wider than the excess left is skipped. Some excess may therefore remain.
2. **Pause.** Batsim cannot suspend a job, so the scheduler kills it and registers the rest of its work as a new job, `<id>_p1`. Both appear in Batsim's output, and the first ends as `COMPLETED_KILLED`.
3. **Resume.** The rest holds the same nodes from the end of the block on. It starts there before any waiting job.

```json
{"intensity_trace": "trace.csv", "intensity_zone": "AS0", "signal": "carbon", "withheld_nodes": 200, "dirty_fraction": 0.25, "checkpoint_cost_seconds": 600}
```

`checkpoint_cost_seconds` (default 0) is the time that a pause adds to the job, to save its state and to restart. The rest of the job runs that much longer, with its nodes at full power, and may use that much more walltime. The cost also decides which blocks pause jobs. Take the premium of a block, the fraction by which its mean forecast is above the mean of the day. Jobs pause only if the premium times the duration of the block is above the cost. For example, a 3-hour block 10% above the day is worth 18 minutes, so it pauses jobs at a cost of 10 minutes and not at 30.

**Example.** Two 1-node jobs hold a 2-node machine at 1 h, when a block of 6 h begins with `withheld_nodes = 1`. Both have more than 6 h of walltime left. The one that asked for less pauses, and the rest of it starts at 7 h on the same node.

- A job pauses at most once, for no longer than the block.
- The choice only uses the requested walltime. The profile of a job, which tells how long it really runs, only serves to describe the rest of it to Batsim.
- The head of the queue may start later, because the rest of a paused job goes first.
- Nothing pauses while a non-deferrable job waits, or while a head needs the withheld nodes.
- With `withheld_nodes = 0` the variant is EASY.

Run Batsim with `--enable-dynamic-jobs --forward-profiles-on-submission`. The other options are those of `capacity_withholding`, except `plan_ahead`, which is refused. The log has the same plan records, and one `{"event":"pause","date":…,"resume":…,"job":…,"nodes":…,"checkpoint_cost":…}` record per pause. Only profiles with a single amount of work can be split (`parallel_homogeneous` and `delay`).

## Backfilling gate in Greenfilling

The `greenfilling` variant (EASY-CB) is EASY that backfills only while the current intensity is at most a reference. The head of the queue always starts as under EASY. `backfill_reference` chooses the reference:

- `moving_average` (default) updates `ema = smoothing_factor * intensity + (1 - smoothing_factor) * ema` at each scheduler event. Many events fall within one trace step, and each brings the average closer to the current value. In practice the gate tells whether the intensity last rose or fell.
- `past_day_mean` takes the mean of the 24 hours of completed samples before the current trace step. The gate tells whether the intensity is high or low for the day. It uses no forecast and ignores `smoothing_factor`.

```json
{"intensity_trace": "carbon-with-history.csv", "intensity_zone": "AS0", "signal": "carbon", "backfill_reference": "past_day_mean", "exempt_walltime_seconds": 3600}
```

`exempt_walltime_seconds` lets short jobs through. A job that requests at most that walltime backfills even with the gate closed, under either reference. The default 0 exempts none.

With `past_day_mean`, the scheduler wakes up at each trace step while the gate is closed and jobs wait, and it tries the whole queue once the gate opens. The trace needs a regular step dividing 24 hours and the day before time zero.

## Non-deferrable jobs

A job with `"deferrable": false` in the workload is never delayed on purpose, but it can still wait for nodes held by another job, such as one that `green_window_scheduling` delays. `cats` admits it at arrival, `green_window_scheduling` starts it as soon as it fits, `greenfilling` backfills it even when the intensity is above its reference, and `capacity_withholding` withholds no node while it waits. `capacity_preemption` does the same and never pauses such a job. Jobs are deferrable by default. Batsim forwards the field to the scheduler with the rest of the job description.

## Delay price in green window scheduling

By default, `green_window_scheduling` scores a window by the job's energy in it plus the energy its nodes idle while they wait for it. That idle term is a hidden price on delay. Two options make the price explicit:

- `delay_price` charges each hour that the job itself waits.
- `include_queue_delay` also charges the wait that holding its nodes passes on to the queue. It needs `delay_price`.

The window with the lowest score wins:

```text
score = nodes * (computing_watts - idle_watts) * (intensity summed over the window + delay_price * delayed * delay)

delay    hours from the job's first possible start to the window
delayed  walltime                      with delay_price alone
         walltime + B / machine nodes  with include_queue_delay
B        nodes * walltime, summed over the queued jobs that would not start now beside this job
```

**Example.** A 4-hour job can start now, at a mean intensity of 300 g/kWh, or in 2 hours, at 280 g/kWh. Waiting saves (300 - 280) * 4 = 80. With `{"delay_price": 5}` the delay costs 5 * 4 * 2 = 40, so the job waits. Now let 5000 node-hours be queued behind it on a 1000-node machine. With `{"delay_price": 5, "include_queue_delay": true}` the delay costs 5 * (4 + 5000 / 1000) * 2 = 90, so the job starts now.

Notes on `delay_price`:

- Its unit is the signal's own, per kWh and per hour of delay. The same number means different things for carbon and water, and in different countries. To compare runs, choose it as a multiple of the signal's standard deviation.
- 0 scores the footprint alone. Without the option, the original score is kept.
- `computing_watts` must be above `idle_watts`. Both scale the score, but neither changes the choice.

Both terms are estimates. They use the requested walltime, which is often much longer than the run, and `B` only sees the jobs queued at the decision.

## Intensity information in the six-hour comparison

Both `cats` and `green_window_scheduling` accept a `forecast` option. The default for `cats` is `previous_day`. The default for `green_window_scheduling` is `known_future`. Set either explicitly to cross the same policies with both information sources.

With `previous_day`, the scheduler freezes the most recent 24 hours of completed samples at the decision and repeats that day for the entire lookahead, including runs longer than 24 hours. Supply pre-window history in the scheduler's CSV. With `known_future`, score the candidate execution interval against the realized intensity trace. The simulator accounts both modes against the realized trace. CATS issues its forecast at submission, and the head policy issues it when it searches for a start for a runnable head.
