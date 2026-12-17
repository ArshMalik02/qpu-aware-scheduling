# Results index (simulated)

Every number under `results/` comes from a **simulated** cluster: Slurm in Docker, with a fake
QPU resource (GRES `qpu:1` on two nodes), a simulated calibration feed, and Qiskit Aer job
bodies. Feed timing, recal schedules, forecast errors and drift parameters are **assumptions**
of the simulation, not measurements of real hardware.

- **Slurm version:** 26.05.2 is the cluster default. Runs on 26.11.0 (with the vendor HRES Lua
  plugin) used `CLUSTER_ENV_FILE=.env.26.11`.
- **Committed runs:** 234 experiment run directories, each with a `summary.json`, plus 2
  archived runs.
- **Workload:** every run's `manifest.json` (the job workload) is byte-identical to
  `results/static/seed<N>/manifest.json` for its seed. The one exception is Step 2's TIGHT
  runs, whose manifests differ only in the Slurm time limits.

## Regenerating the tables

```bash
make tables   # rewrite all 8 tables (14 files) below from the committed run directories
make verify   # regenerate into a temp copy, diff byte for byte against results/, and
              # check policy/step3b_recompute.py finds 0 mismatches (leaves the tree untouched)
```

The generators are stdlib-only Python in `policy/`, and each accepts `--results <dir>`. None of
them reads another table, so they can run in any order. `make verify` runs in CI on every push
to `main` and on every pull request.

## Tables

| Table | Generator | Stage | Slurm | Seeds | Inputs |
|---|---|---|---|---|---|
| `sweep_table.md`, `sweep_summary.csv` | `aggregate.py` | Week 4 three-policy sweep | 26.05.2 | 1–5 | `static/`, `reactive/`, `predictive/` |
| `trade_table.md` | `trade_table.py` | Week 4 sweep: predictive's wait trade vs reactive and static | 26.05.2 | 1–5 | same as above |
| `forecast_err/table.md` | `forecast_table.py` | Week 4 forecast error (N minutes of error on the published next recal) | 26.05.2 | 1 (N = 0–60); 1–5 (N = 120) | `forecast_err/`, sweep runs |
| `week5_combined.md`, `.csv` | `week5_table.py` | Week 5 baselines: static, reactive, hres, reservations, predictive | 26.11.0 (falls back to 26.05.2 where no rerun exists, marked †) | 1–5 | `slurm-26.11/`, `hres/`, `reservations/` |
| `pinned_forecast_table.md`, `.csv` | `pinned_forecast_table.py` | Step 1: pinned predictive; forecast-error scenarios E0–E3 | 26.11.0 (week-5 columns as above) | 1–5 | `pinned_predictive/`, `forecast_err_26.11/` |
| `step2_table.md`, `.csv` | `step2_table.py` | Step 2: reservations-hres (Block A), TIGHT time limits (Block B), announcement lead time (Block C) | 26.11.0 | 1–5 | `forecast_err_26.11/`, `step2/`, `pinned_predictive/` |
| `step3_table.md`, `.csv` | `step3_table.py` | Step 3: calibration drift; drift-aware gate | 26.11.0 | 1–5 | `step3/`, E0 references |
| `step3b_table.md`, `.csv` | `step3b_table.py` | Step 3b: drift arms A1 and A2 on seeds 6–10, pooled with seeds 1–5 | 26.11.0 | 1–10 | `step3/A1-pp-hidden/`, `step3/A2-pp-drift/` |

## Run directories

Each run directory `seed<N>/` holds:

- `summary.json`: the metrics;
- `jobs.csv`, `sacct.txt`, `queue.log`, `transitions.log` and `submitted.log`: the raw
  scheduler record;
- `loop.out`: the policy loop log;
- `run_config.json` and `manifest.json`;
- for forecast-aware runs, `forecast.log`.

| Directory | Stage | Policy / arm | Slurm | Seeds | Runner |
|---|---|---|---|---|---|
| `static/`, `reactive/`, `predictive/` | Week 4 sweep (PR #5) | static, reactive, predictive | 26.05.2 | 1–5 | `run_sweep.sh` |
| `static/seed6`–`seed10` | Step 3b workload (PR #13) | — (only `manifest.json`, no run) | — | 6–10 | `workload/gen.py --seed N --duration-min 30 --rate-per-min 1.5` |
| `forecast_err/N<k>/` | Week 4 forecast error (PR #6) | predictive, N = 0, 15, 30, 60 | 26.05.2 | 1 | `run_forecast_err.sh` |
| `forecast_err/N120/` | same | predictive, N = 120 | 26.05.2 | 1–5 | `run_forecast_err.sh` |
| `slurm-26.11/<policy>/` | Week 5 reruns (PR #9) | static, reactive, predictive | 26.11.0 | 1–5 | `run_week5.sh` |
| `hres/` | Week 5 (PR #9) | hres (vendor plugin alone) | 26.11.0 | 1–5 | `run_week5.sh` |
| `reservations/` | Week 5 (PR #9) | reservations (license-only) | 26.11.0 | 1–5 | `run_week5.sh` |
| `pinned_predictive/` | Step 1 (PR #10) | predictive-pinned (this is also E0 predictive-pinned) | 26.11.0 | 1–5 | `run_pinned_fe.sh` |
| `forecast_err_26.11/E0`–`E3/` | Step 1 (PR #10) | predictive, predictive-pinned (E1–E3), reactive, reservations | 26.11.0 | 1–5 | `run_pinned_fe.sh` |
| `forecast_err_26.11/E0`–`E3/reservations-hres/` | Step 2 Block A (PR #11) | reservations-hres | 26.11.0 | 1–5 | `run_step2.sh` |
| `step2/timelimit/tight/E1/` | Step 2 Block B (PR #11) | predictive, predictive-pinned, reactive, reservations, reservations-hres | 26.11.0 | 1–5 | `run_step2.sh` |
| `step2/lead/L30/`, `L120/` | Step 2 Block C (PR #11) | predictive-pinned, reservations, reservations-hres | 26.11.0 | 1–5 | `run_step2.sh` |
| `step3/A1-pp-hidden/`, `A2-pp-drift/` | Step 3 (PR #12), seeds 1–5 | A1: drift hidden from the gate; A2: drift reading published | 26.11.0 | 1–5 | `run_step3.sh` |
| `step3/A1-pp-hidden/`, `A2-pp-drift/` | **Step 3b (PR #13), seeds 6–10** | same arms | 26.11.0 | 6–10 | `run_step3b.sh` |
| `step3/A3-rh-hidden/` | Step 3 (PR #12) | reservations-hres, drift hidden | 26.11.0 | 1–5 | `run_step3.sh` |
| `step3/B1-pp-announced/` | Step 3 (PR #12) | predictive-pinned, drift recals announced | 26.11.0 | 1–5 | `run_step3.sh` |
| `archive/pr4-week4-reactive/` | Week 4 (PR #4), superseded | reactive with the old fixed 10-minute limits | 26.05.2 | 1 (aarch64, x86_64) | see its `README.md` |

**Step 3b layout:** Step 3b did not create new arm directories. Its runs live next to Step 3's,
under `results/step3/<arm>/seed6`–`seed10`, for the two arms `A1-pp-hidden` and `A2-pp-drift`.
`results/step3b/` holds only Step 3b's own logs:

- `step0_26.11.0.log`: the cluster smoke log;
- `step0_feed_calibration.txt`: the feed-only calibration;
- `recompute.txt`: the output of `policy/step3b_recompute.py`.

### Step 0 and feasibility logs

These are not runs and feed into no table. Each records a mechanism check made before a stage's
runs:

- `hres/smoke_26.11.0.log`, `hres/step0_recal_26.11.0.log`
- `reservations/feasibility_26.11.0.log`
- `slurm-26.11/gres_mechanics_26.11.0.log`
- `pinned_predictive/step0_26.11.0.log`
- `reservations_hres/step0_26.11.0.log`
- `step2/timelimit/step0_26.11.0.log`
- `step3/step0_26.11.0.log`, `step3/step0_feed_calibration.txt`
- `step3b/step0_26.11.0.log`, `step3b/step0_feed_calibration.txt`

The `*_runs.log` runner logs are gitignored. Neither `make tables` nor `make verify` needs them.

## The two ‡ runs (check 3)

`summarize.py` runs sanity checks on every run. Two committed runs fail one of them, check
`3_classical_running_on_qpu_out_node`:

- `forecast_err_26.11/E1/predictive/seed2`;
- `step2/timelimit/tight/E1/predictive/seed2`. This run also carries a `KEPT_FAILED_CHECK3`
  marker file.

**What check 3 asserts:** at least one classical job was seen running on a node while that
node's QPU was out for a recal. It demonstrates that a recal takes away only the QPU, not the
whole node.

**Why seed 2 fails it:** under the predictive policy on seed 2, the recal windows happened to
fall while the classical jobs were running on the other node, so this run never observed the
situation the check looks for.

**What still holds:**

- every job completed;
- checks 0–2 passed;
- the run's values are kept unchanged.

The tables mark these values with ‡ and list them under the table:

- `pinned_forecast_table.md`: E1 predictive, seed 2;
- `step2_table.md`:
  - Block A, E1 predictive, seed 2;
  - Block B, E1 predictive, both the current and the TIGHT seed 2.

The current-limits value in both of those tables is the same `forecast_err_26.11` run. See the
DEVLOG for the re-run attempts.
