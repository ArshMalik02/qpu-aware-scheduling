# policy/: QPU-aware scheduling policies, runners and result tables (simulated)

**Everything here is simulated.** QPU state comes from the simulated feed
([`../feed/`](../feed/)). QPUs are Slurm GRES counters (and, on Slurm 26.11.0, HRES licenses),
jobs run on Aer (CPU), and every feed, schedule, forecast-error and drift parameter is an
assumption. Slurm 26.05.2 is the default cluster; 26.11.0 with the vendor HRES plugin is selected
with `CLUSTER_ENV_FILE=.env.26.11`.

## The policy suite

One run = feed sidecar + a policy + the seeded workload, via [`run_baseline.sh`](run_baseline.sh)
(`POLICY=...`; its header documents every env var).

| Policy | Slurm | Stage | What it does |
|---|---|---|---|
| `static` | 26.05.2, 26.11.0 | Week 4 | Slurm today: `reactive.py --observe-only` only logs recal windows, never touches nodes |
| `reactive` | 26.05.2, 26.11.0 | Week 4 | [`reactive.py`](reactive.py): sets a node's `Gres=qpu:0` while the feed says its QPU isn't online (HRES-like) |
| `predictive` | 26.05.2, 26.11.0 | Week 4 | [`predictive.py`](predictive.py): reactive, plus a gate that releases a held QPU job only onto a QPU where `now + time limit + one poll ≤ next_recal.start` |
| `hres` | 26.11.0 | Week 5 | the vendor HRES plugin alone (`qrmi_hres.lua`, unmodified, reading the feed through a `qrmi` shim); jobs request a license `qpu<k>:1` |
| `reservations` | 26.11.0 | Week 5 | HRES licenses without the plugin, plus one `LICENSE_ONLY` reservation per published recal ([`make_reservations.py`](make_reservations.py)) |
| `predictive-pinned` | 26.11.0 | Step 1 | predictive with each job pinned to one QPU (round-robin license, like hres/reservations) |
| `reservations-hres` | 26.11.0 | Step 2 | reservations + live status: the same reservations with the HRES plugin on, so a paused QPU also blocks new license jobs |
| `predictive-pinned-drift` | 26.11.0 | Step 3 | predictive-pinned whose gate also requires `error_ratio + R0 × (limit + poll) < 1 + T` when the feed publishes a drift reading |

Feed-side experiment knobs (all assumptions, passed through `run_baseline.sh`):
`FORECAST_ERR_MIN` (published recal start off by U(−N, +N) feed min), `ONDEMAND_PER_DAY`
(unannounced on-demand recals), `ANNOUNCE_LEAD_MIN` (recals visible only L feed min ahead),
`LIMIT_FACTOR`/`LIMIT_PAD_S` (time-limit rule), and the drift model `DRIFT_RATE_PER_H`,
`DRIFT_SIGMA`, `DRIFT_THRESHOLD`, `DRIFT_PUBLISH`, `DRIFT_ANNOUNCE`, `DRIFT_RATE_NOMINAL`.

## Stage runners

The sweep and the stage runners are resumable: a committed run whose checks pass and whose
`run_config.json` matches is skipped. The stage runners and `run_forecast_err.sh` also check each
new run's `manifest.json` against `results/static/seed<N>/` byte for byte. Output directories
are listed in [`../results/README.md`](../results/README.md).

| Runner | Stage | Slurm | Notes |
|---|---|---|---|
| `make baseline-reactive` / [`run_baseline_reactive.sh`](run_baseline_reactive.sh) | Week 4 | 26.05.2 | single reactive run |
| `make sweep` / [`run_sweep.sh`](run_sweep.sh) | Week 4 | 26.05.2 (passes `CLUSTER_ENV_FILE` through) | static/reactive/predictive × seeds; no git commits |
| [`run_forecast_err.sh`](run_forecast_err.sh) | Week 4 | 26.05.2 | predictive with `FORECAST_ERR_MIN`; commits and pushes each run |
| [`run_week5.sh`](run_week5.sh) | Week 5 | 26.11.0 | static/reactive/predictive reruns, hres, reservations; commits and pushes |
| [`run_pinned_fe.sh`](run_pinned_fe.sh) | Step 1 | 26.11.0 | predictive-pinned; E0–E3 scenarios; commits and pushes |
| [`run_step2.sh`](run_step2.sh) | Step 2 | 26.11.0 | Blocks A–C; `DRY_RUN=1`; commits and pushes |
| [`run_step3.sh`](run_step3.sh) | Step 3 | 26.11.0 | arms A1, A2, A3, B1, seeds 1–5; `DRY_RUN=1`; commits and pushes |
| [`run_step3b.sh`](run_step3b.sh) | Step 3b | 26.11.0 | arms A1, A2, seeds 6–10; `DRY_RUN=1`; commits and pushes |

Mechanism repros against a stub feed (run on an idle 26.05.2 cluster):
[`repro_badconstraints.sh`](repro_badconstraints.sh), [`repro_rehold.sh`](repro_rehold.sh).
Run checks: [`step2_checks.py`](step2_checks.py), [`step3_checks.py`](step3_checks.py).
Feed-only calibration (no cluster): [`step3_feed_calibration.py`](step3_feed_calibration.py),
[`step3b_feed_calibration.py`](step3b_feed_calibration.py).

## Result tables

All stdlib Python, each with `--results <dir>`; none reads another's output.

| Script | Writes (under `results/`) |
|---|---|
| [`aggregate.py`](aggregate.py) | `sweep_summary.csv`, `sweep_table.md` |
| [`trade_table.py`](trade_table.py) | `trade_table.md` |
| [`forecast_table.py`](forecast_table.py) | `forecast_err/table.md` |
| [`week5_table.py`](week5_table.py) | `week5_combined.md`, `.csv` |
| [`pinned_forecast_table.py`](pinned_forecast_table.py) | `pinned_forecast_table.md`, `.csv` |
| [`step2_table.py`](step2_table.py) | `step2_table.md`, `.csv` |
| [`step3_table.py`](step3_table.py) | `step3_table.md`, `.csv` |
| [`step3b_table.py`](step3b_table.py) | `step3b_table.md`, `.csv` |

[`reproduce_tables.py`](reproduce_tables.py) drives them: `make tables` regenerates all 8 in
place; `make verify` regenerates them into a temporary copy of `results/`, compares byte for byte,
and runs [`step3b_recompute.py`](step3b_recompute.py), an independent recompute of the Step 3b
table from raw logs only, requiring 0 mismatches. [`plot_sweep.py`](plot_sweep.py) draws
`results/sweep.png` (`make aggregate`; needs matplotlib from `feed/requirements-dev.txt`, so it is not part of `make verify`).

**Metrics.** `summarize.py` writes each run's `summary.json`. Two overlap measures appear in the
tables: the original poll-time windows (`QPU_OUT` → `QPU_IN`, below) and overlap with the feed's
**true** recal windows (job times mapped to feed time through `queue.log`). From Step 1 on, the
true-window overlap is split by recal kind (announced earlier/later than published, on-demand,
drift). Step 3 also reports the simulated error ratio at job start, both raw and with starts
corrected for sacct's 1 s resolution (a start in the last wall second of a recal is evaluated at
the recal's end + 1 s).

## Week 4 runs on 26.05.2

```bash
make baseline-reactive SEED=1                                # one reactive run (~30 min)
make baseline POLICY=predictive SEED=1                       # one run (~35 min)
make sweep SEEDS="1 2 3 4 5" POLICIES="static reactive predictive"   # prints its estimated wall time first
make aggregate                                               # re-run aggregate + chart on existing results
```

A run starts the cluster and the **feed sidecar** (`docker compose --profile reactive`, service
`feed`, `http://feed:8787` inside the cluster), copies `jobs/`, `policy/` and `workload/` into
`slurmctld:/data`, starts the loop, submits the workload with
[`../workload/gen.py`](../workload/gen.py) at its Poisson arrival times, waits for the queue to
drain (`DRAIN_MIN`, then cancels the rest), stops the loop (which restores every QPU), dumps
`sacct`, runs [`summarize.py`](summarize.py) and copies everything to the run directory.

- **Resume:** run the same `make sweep` again. Any policy/seed whose `summary.json` has every check passing, and whose `run_config.json` matches the sweep's feed seed, `RUN_MIN` and `FEED_SPEED`, is skipped (`FORCE=1` re-runs it), and a failed run is retried once.
- **Clean starts:** a leftover queue before a run is cancelled and waited out. On any early exit, including a signal, `run_baseline.sh` stops `gen.py`, cancels the run's jobs, waits for an empty queue and stops the loop, which restores both QPUs.

For seed N, every policy uses workload seed N and feed seed 100+N, `RUN_MIN=30`.

**Predictive mechanism (26.05.2):**
- QPU jobs are submitted held (`gen.py --hold-qpu`).
- About every second, the gate releases a held job once at least one QPU fits it. It sets `ExcNodeList` to the QPUs that don't fit, and holds a released job again (`scontrol uhold`) if none fit any more. The per-job decision is the pure function `decide()`.
- "Held" means reason `JobHeldUser` or `JobHeldAdmin`. The gate runs as root, and a root `scontrol hold` is an admin hold.
- A QPU fits only if it's online, `healthy` isn't false, and `next_recal.start` is far enough ahead; a recal start already in the past never fits.
- The rule uses the time limit Slurm enforces, which is rounded up to whole minutes, converted to feed time with `feed_speed`.
- Unlike an HRES prerun gate, the decision is made outside the scheduler, so it can lag by ~1 s.
- A held submit is accepted even while every QPU is out. So predictive never has submit rejections, and that column isn't comparable across policies.
- **Exact forecast by default:** `next_recal.start` is the recal window's own start, so with `FORECAST_ERR_MIN=0` the predictive policies' 0 recal overlap holds by construction. It is not evidence about real, imperfect recal forecasts.

**Time limits:** `limit_s = ceil(hold_s × 1.5) + 30` by default, as `--time=MM:SS`. Hold times are assumed.

## How the loop takes a QPU out

Every 10 s (the `maintenance_cycle` in the HRES plugin example), for each `qpu → node`
(`qpu0 → c1`, `qpu1 → c2`):
- feed `status == "online"` and `healthy != false`: `scontrol update NodeName=<node> Gres=qpu:1`
- otherwise: `scontrol update NodeName=<node> Gres=qpu:0`

That's the HRES layer-disable rule (`status ~= "online" or healthy == false`). Setting the GRES
count to 0 leaves the node up, so CPU-only jobs keep running. On 26.05.2 this works without a
`gres.conf` on our dynamic nodes; see DEVLOG 2026-11-18 for the test. On exit the loop restores every
node to `qpu:1`, because the controller keeps `qpu:0` across slurmd restarts.

## Outputs (each `results/.../seed<N>/`)

| File | Contents |
|---|---|
| `manifest.json` | the seeded workload (same seed → byte-identical) |
| `submitted.log` | job id per manifest entry, with submit offset |
| `transitions.log` | one JSON line per QPU_OUT / QPU_IN: wall time (UTC), feed time (simulated), node, reason |
| `loop.out` | the same transitions, human-readable |
| `queue.log` | one JSON line per poll: each node's qpu count + the `squeue` snapshot |
| `sacct.txt` | `sacct -X -P` for the run |
| `jobs.csv` | per job: submit, start, end (UTC), queue wait; QPU wait for QPU/hybrid jobs |
| `run_config.json` | seed, feed seed, **feed speed**, run length, arrival rate, poll interval, start time |
| `forecast.log` | the feed's published vs true recal windows (and drift readings), for forecast-aware runs |
| `summary.json` | counts, waits (wall s and feed min), recal overlap, and the checks below |

## Units

Hold times and waits are **wall-clock seconds**. The feed runs at `FEED_SPEED` simulated seconds per
wall second, so `summarize.py` reports every wait and overlap twice: `wall_s` and
`feed_min = wall_s × feed_speed / 60`. It reads `feed_speed` from `run_config.json`, so a run at a
different speed is converted correctly. The workload's hold times (`MEAN_HOLD_S` in
`../workload/gen.py`: QPU 45 s, hybrid 90 s, classical 60 s, capped at 240 s) are **assumed** and
given in wall seconds. At the default 36× speed a 45 s hold is 27 feed minutes, so changing
`FEED_SPEED` changes how long jobs are relative to the recal windows.

## Recal overlap (the cross-policy metric)

`recal_overlap()` in `summarize.py` treats each `QPU_OUT` → next `QPU_IN` on a node (from
`transitions.log`; no `QPU_IN` → run end) as a recal window. A QPU or hybrid job's overlap is the
intersection of its `[start, end)` with every window on its node, summed, in wall seconds and feed
minutes: how long it used a QPU the feed said was recalibrating.
- This counts jobs already running when the recal starts, and jobs that start during it.
- Reactive removes the second kind but can't avoid the first, since it only reacts once the recal has started. Windows start at the logged `QPU_OUT` (a poll time), so a job that starts in the poll lag before it counts as the first kind.
- The first kind is what a predictive policy should bring down.

The metric needs only `jobs.csv` and `transitions.log`, so it's computed the same way for every
policy. For a policy that doesn't take QPUs out (e.g. static), run the loop with
`reactive.py --observe-only`. It polls the feed on the same 10 s cycle and writes the same
`QPU_OUT`/`QPU_IN` events, without calling `scontrol`, so the event times carry the same poll lag.
Overlap times have 1 s resolution (sacct).

## Checks

`summarize.py` prints PASS only if every check holds:
0. every job completed (and, for runs that record it, `0b`: no job hit its time limit)
1. the loop took a QPU out and restored it
2. a QPU job was PENDING at a poll where some node's QPU was out
3. a classical job was RUNNING on a node whose QPU was out

Check 3 depends on where the recal windows fall relative to the classical jobs. Two committed
runs fail only check 3 and are kept, marked ‡ in the tables; see
[`../results/README.md`](../results/README.md#the-two--runs-check-3).

`summarize.py` reads sacct rows only, so a job that was cancelled while still held never appears
there and the checks can't see it. `step3b_table.py` compares `submitted.log` with `sacct.txt` to
find such jobs (marked §).

## Differences from HRES (the 26.05.2 reactive loop)

- **Pending reason is `Resources`, not `HRESDisabled`.** 26.05.2 has no HRES, so the job just sees no
  free `qpu` GRES.
- **When every QPU is out, new QPU jobs are rejected at submit, not queued.** With `Gres=qpu:0` on
  every node, `sbatch --gres=qpu:1` fails with `Requested node configuration is not available`.
  HRES would accept the job and hold it with `HRESDisabled`. `gen.py` treats that error as a deferral:
  it retries every 5 s without delaying other jobs, logs `submit_delay_s` and `rejected_attempts` in
  `submitted.log`, and `summarize.py` adds the delay to the job's QPU wait. With feed seed 42 this
  happens while the two daily full recals overlap (about 03:50–04:10 feed time).
- **A QPU job already pending when every QPU goes out gets stuck in `BadConstraints`.** Slurm
  re-evaluates it against a cluster with no `qpu` configured, marks it `BadConstraints`, and never
  re-checks it after the QPUs come back: it stays pending until cancelled. HRES has no such state. The
  loop works around it on every poll where at least one QPU is in: it runs `scontrol hold` +
  `scontrol release` on such jobs, which makes them re-validate, and logs a `recheck` event in
  `transitions.log`. `summary.json` lists those jobs as `rechecks_badconstraints`.
  [`repro_badconstraints.sh`](repro_badconstraints.sh) reproduces this on purpose against a stub feed
  and checks that the loop's recheck lets the stuck job complete (run it on an idle cluster).
- **No admission check on slots, `busy` or cache age.** HRES checks `available_slots` and holds jobs
  when its cached status is older than `status_max_age`. Here, if the feed is unreachable the loop logs
  the error and keeps the node's last state.
- **Up to one poll (10 s) of lag** in each direction, as with HRES's `maintenance_cycle`. At
  `FEED_SPEED=36` that's up to 6 min of feed time.
- **Running jobs aren't touched** when a QPU is taken out; they finish normally. HRES also only
  disables the layer for new allocations.
- **The loop is the only thing that restores a QPU.** If it's killed with SIGKILL, run
  `docker exec slurmctld scontrol update NodeName=c1 Gres=qpu:1` (and the same for c2).
