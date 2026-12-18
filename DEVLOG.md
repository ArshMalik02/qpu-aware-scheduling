# Devlog

Newest first. Everything is **simulated** (Docker Slurm, Qiskit Aer, a simulated calibration feed); every model, schedule and drift parameter is an assumption. Result tables are indexed in [results/README.md](results/README.md).

**Contents**

- [2026-12-17: Step 3b: Step 3 drift arms on seeds 6-10 (simulated)](#2026-12-17-step-3b-step-3-drift-arms-on-seeds-6-10-simulated) ([PR #13](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/13))
- [2026-12-15: Step 3: calibration drift and a drift-aware gate (simulated)](#2026-12-15-step-3-calibration-drift-and-a-drift-aware-gate-simulated) ([PR #12](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/12))
- [2026-12-12: Step 2: reservations + live status, tighter time limits, announcement lead time (simulated)](#2026-12-12-step-2-reservations--live-status-tighter-time-limits-announcement-lead-time-simulated) ([PR #11](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/11))
- [2026-12-09: Pinned predictive and forecast error on Slurm 26.11.0 (simulated)](#2026-12-09-pinned-predictive-and-forecast-error-on-slurm-26110-simulated) ([PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10))
- [2026-12-03: Week 5, part 2: hres and reservations baselines on Slurm 26.11.0 (simulated)](#2026-12-03-week-5-part-2-hres-and-reservations-baselines-on-slurm-26110-simulated) ([PR #9](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/9))
- [2026-12-02: Slurm 26.11.0 + the vendor HRES plugin, driven by the feed (simulated)](#2026-12-02-slurm-26110--the-vendor-hres-plugin-driven-by-the-feed-simulated) ([PR #8](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/8))
- [2026-11-23: Forecast error at N = 120, seeds 1–5, + fresh N = 0 control (simulated)](#2026-11-23-forecast-error-at-n--120-seeds-15--fresh-n--0-control-simulated) ([PR #6](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/6))
- [2026-11-23: Forecast-error experiment (simulated, one seed)](#2026-11-23-forecast-error-experiment-simulated-one-seed) ([PR #6](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/6))
- [2026-11-23: 5-seed sweep (simulated)](#2026-11-23-5-seed-sweep-simulated) ([PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5))
- [2026-11-22: Predictive (recal-timing) policy + 3-policy sweep runner](#2026-11-22-predictive-recal-timing-policy--3-policy-sweep-runner) ([PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5))
- [2026-11-18: Reactive up/down loop (HRES-like) on 26.05.2](#2026-11-18-reactive-updown-loop-hres-like-on-26052) ([PR #4](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/4))
- [2026-11-03: Aer job through --gres=qpu:1 + toy VQE timing](#2026-11-03-aer-job-through---gresqpu1--toy-vqe-timing) ([PR #2](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/2))
- [2026-11-02: Week 1 landscape: where QPU state is static](#2026-11-02-week-1-landscape-where-qpu-state-is-static) ([PR #1](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/1))
- [2026-11-02: Cluster moved into the repo + calibration feed skeleton](#2026-11-02-cluster-moved-into-the-repo--calibration-feed-skeleton) ([PR #1](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/1))
- [2026-10-26 — Fake QPU resource (GRES) + contention test](#2026-10-26--fake-qpu-resource-gres--contention-test) ([PR #1](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/1))
- [2026-10-14 — Slurm from the inside + overcommit test](#2026-10-14--slurm-from-the-inside--overcommit-test) ([PR #1](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/1))

## 2026-12-17: Step 3b: Step 3 drift arms on seeds 6-10 (simulated)

**Goal:** Step 3's drift-overlap result rested on 2 seeds and 2 jobs. Step 3b runs A1-pp-hidden and A2-pp-drift again on seeds 6–10, with the same parameters, so seeds 1–10 can be pooled. Everything is **simulated**, and every drift parameter is an **assumption**. No other arm (A3, B1) was run, and R, S, T and R0 were not changed.

Table: `results/step3b_table.md` (and `.csv`), built by `policy/step3b_table.py`. It imports `policy/step3_table.py` and reuses its metric functions (`overlap_by_source`, `paused_frac`, `drift_alone_holds`, `started_in_run`, `start_quality` / `correct_starts`). It reads the Step 3 runs for seeds 1–5 without re-running them, and it does not regenerate `results/step3_table.*`. No existing results file or run directory changed. `step2_checks.py`, `step3_checks.py`, `step3_table.py`, `step3_feed_calibration.py`, `run_step3.sh`, `predictive.py`, `summarize.py`, `calibration_feed.py` and the vendored plugin are unchanged. The branch also adds one line to `.gitignore` for the run log.

**Settings (assumptions):**
- R = 0.07 per feed h, S = 0.5, T = 0.5, R0 = 0.07 (A2 only), Q = 1.25.
- FORECAST_ERR_MIN 0, no on-demand recals, no announce lead.
- For seed N: workload seed N, feed seed 100+N, 36×, 10 s poll, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, LIMIT_FACTOR 1.5, LIMIT_PAD_S 30.
- Slurm 26.11.0 (`CLUSTER_ENV_FILE=.env.26.11`); 26.05.2 stays the default.
- Runner: `policy/run_step3b.sh`. It accepts only A1/A2 on seeds 6–10, its R/S/T/R0 lines are identical to `run_step3.sh` (test), and it uses `step3_checks.py` for the run and manifest checks.

**Step 0:**
- **0a, manifests:** `results/static/seed6..10/manifest.json` come from `workload/gen.py --seed N --duration-min 30 --rate-per-min 1.5`. The same command reproduces `results/static/seed1..5` byte for byte.
  - Jobs per seed (QPU / hybrid / classical): 6: 48 (23/11/14); 7: 53 (27/14/12); 8: 39 (19/8/12); 9: 37 (21/8/8); 10: 36 (19/9/8).
  - Longest QPU/hybrid limit: 420 s on seeds 6–7 and 360 s on seeds 8–10.
- **0b, feed-only calibration** (`results/step3b/step0_feed_calibration.txt`, `policy/step3b_feed_calibration.py`; 100 simulated days, feed seeds 101–110):
  - Drift recals that start in a run's first 20 feed h (both QPUs): 106: 2, 107: 3, 108: 1, 109: 4, 110: 0. The rows for 101–105 are identical to Step 3's file. Over seeds 1–10, 7 of 10 seeds have at least one, 17 in total.
  - 1.031 drift recals per QPU-day on average (0.71–1.29 per QPU).
  - Median paused fraction: 0.165 over 100 days (0.137 from announced recals only) and 0.183 over the first 20 feed h.
  - Ratio at the feed epoch: median 1.192, max 1.564.
  - Drift windows next to the run start: 106 qpu1 (−0.09, 0.58) feed h and 108 qpu0 (−0.50, 0.17) feed h. The 108 window overlaps the run start (about 0.13 h).
- **0c, gate margin** (unit test, `predictive.drift_fits`):
  - Noise-free, just after a recal: 1.0 + 0.07 × (4.2 + 0.1) = 1.301 < 1.5, so the job fits with margin 0.199.
  - Over 8995 noisy readings taken 1 feed s after every recal end (seeds 101–110, 100 days, both QPUs), the highest reading was 1.0731 (max truth 1.000126). It still fits, with margin 0.126.
  - The rule holds the longest job only from a reading of 1.199, about 10 noise standard deviations up. So right after a recal, noise alone does not hold a job.
- **0d, cluster smoke** (`results/step3b/step0_26.11.0.log`; 26.11.0, RUN_MIN 4, seed 6, A2 settings; not in the tables):
  - All 5 summarize.py checks passed.
  - The gate logged 5 events, each with an `error_ratio` for both QPUs. The first hold (job 9119) logged qpu0 paused at ratio 1.5407 and qpu1 at 1.0401.
  - **Manifest:** RUN_MIN 4 makes `run_baseline.sh` call `gen.py --duration-min 4`. So the smoke manifest (5 jobs, `duration_min` 4.0) cannot be byte-identical to `results/static/seed6/manifest.json` (48 jobs, `duration_min` 30.0), as asked.
    - It is byte-identical to `gen.py --seed 6 --duration-min 4 --rate-per-min 1.5` output.
    - Its 5 jobs equal the first 5 jobs of the seed 6 static manifest; only `duration_min` differs.
    - The real runs (RUN_MIN 30) were checked byte for byte against the static manifests.

**Runs (Slurm 26.11.0, simulated):**
- 10 runs, interleaved A1:6, A2:6, …, A1:10, A2:10, launched once at 02:22Z and finished at 08:28Z (6 h 06 min).
- Every run passed on attempt 1: no retries and no restarts during the runs. The machine had restarted before Step 3b began; Docker was restarted at about 02:08Z, before the smoke.
- Per run, wall minutes: A1:6 45.3, A2:6 45.8, A1:7 32.0, A2:7 34.2, A1:8 35.4, A2:8 35.4, A1:9 36.0, A2:9 36.0, A1:10 32.8, A2:10 32.8. Only A2:6 reached the 15 min drain limit (see below).
- No run is marked KEPT_FAILED_CHECK3.
- **Manifest check:** all 20 runs of seeds 1–10 have manifests byte-identical to `results/static/seed<N>/manifest.json`. The runner checked each new run before committing it, and the table checks all 20.

**A job that never ran (A2-pp-drift seed 6):** qpu-045 (job 9216) was submitted at the end of the workload and never started in A2.
- It is pinned to qpu1 and needs 144 + 6 = 150 feed min (limit + poll). The gate log shows, in wall time:
  - 03:36:55: held by the recal rule (next recal 16.5 and 98.7 feed min away on qpu0 and qpu1).
  - 03:40:52: released. It then stayed pending (`ReqNodeNotAvail`) for about 8.4 min (03:40:52–03:49:18) while other jobs ran on c2.
  - 03:49:18: held again before it could start, this time by the drift rule. qpu1 logged 1.3255, and 1.3255 + 0.07 × 150 / 60 = 1.50 is not below 1.5.
  - 03:49:29–03:49:49 (20 s): released, then held again by the drift rule (1.3258).
  - During that hold, c2 freed at 03:49:56 (hybrid-040 ended), and hybrid-047, submitted later (at 03:38:40), took the slot.
  - 03:50:09–03:50:24 (15 s): released, then held again by the recal rule (qpu1's next recal 149.6 feed min away, less than 150). It stayed held from then until the drain ended at 03:53:42.
- Both drift-rule re-holds came from noisy readings at the trigger: held at 1.3255 and 1.3258, released at 1.2833 and 1.2798. The noise-free ratio at the two re-holds was 1.2795 and 1.2961. With those, the projection (1.45 and 1.47) would have fit.
- At the end of the 15 min drain, `run_baseline.sh` cancelled it. A held job never became eligible, so `sacct -S` left it out, and summarize.py's checks, which read sacct rows only, passed (`0_all_jobs_completed ok`).
- The same job ran in A1 seed 6 after a 468.6 feed min wait. In A2 it had waited at least 601.8 feed min when it was cancelled.
- The table finds such jobs by comparing `submitted.log` with `sacct.txt`. It marks the run's per-job values § and computes them without the job. The feed-only rows (drift recals started, paused fraction) are not marked. The A2 − A1 wait sum covers only jobs that ran in both arms.
- All other 29 Step 3 and Step 3b runs (seeds 1–10, every arm) have every submitted job in sacct.
- The independent recompute found this mismatch: its first version summed all sacct rows (−345.6 for seed 6), while the table compared by name (123.0 over the 33 QPU/hybrid jobs that ran in both arms).

**Seeds 6–10, per seed (A1 → A2; simulated):**
- Unannounced drift recals that started during the run: 2, 3, 1, 4, 0 (the same in both arms, since the feed doesn't depend on the policy).
- **Overlap with drift recals (true windows):**
  - A1: 80 feed min on seed 7 (2 jobs: qpu-016 on qpu0 and hybrid-017 on qpu1, each 40 min, the whole drift recal) and 0 on seeds 6, 8, 9 and 10.
  - A2: 0 on all 5 seeds (seed 6 over 47 of its 48 jobs).
- Overlap with announced quick/full recals (true windows): 0 on all 10 runs.
- **[PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric (poll-time windows):** seed 6 has 39.6 feed min in both arms. That is qpu-019 running on c2 when qpu1 went offline for a maintenance window, which the feed never publishes as a next recal. The true-window rows count recals only, so they show 0. Seed 7 A1 has 84.6.
- **Summed QPU+hybrid wait, A2 − A1 (feed min):** 123.0§, 1572.6, −3.0, 349.8, 5.4.
  - Seed 6 with qpu-045 counted at its lower bound: at least 256.2.
  - Seed 7: the largest per-job increases are hybrid-036 +323.4, hybrid-017 +248.4 and qpu-016 +230.4. The last two are the jobs that overlapped drift recals in A1.
  - Seed 9: the +349.8 is mostly hybrid-028 (+212.4). The drift rule held it at a reading of 1.4212 (limit 72 + poll 6 feed min: 1.4212 + 0.07 × 78 / 60 = 1.51), and in A1 it waited 0.
  - Seeds 6 and 9 had no drift-recal overlap in A1, so the extra wait there prevented no overlap.
- **Seed 7 in detail (checked against transitions.log, forecast.log and jobs.csv):**
  - **qpu-016 (pinned to qpu0, needs 186 feed min):** the drift rule re-held it at feed 05:06 (reading 1.2875 + 0.217 ≥ 1.5). qpu0's drift recal ran 06:35–07:15, and the next quick recal started at 09:11. That gap (116 feed min) is shorter than its limit plus poll, so the recal rule then kept it until after the quick recal (released 09:52).
  - **hybrid-017 (pinned to qpu1, needs 150):** the drift rule re-held it at 06:07 and 06:31. qpu1's drift recal ran 07:11–07:51, and the next quick recal started at 10:16. That gap (145 feed min) is shorter than its limit plus poll, so it was released only at 10:59, after the quick recal.
  - **Later jobs queued behind them on both QPUs.** 16 of the 41 QPU/hybrid jobs waited at least 60 feed min longer than in A1, 10 on c1 and 6 on c2. Each started after qpu-016 (c1) or hybrid-017 (c2).
  - **hybrid-036 (needs 258):** re-held by the recal rule (next recal 257.4 feed min away, less than 258.0) until after the 16:56–17:36 quick recal on qpu1 (released 17:40).
  - **Above Q goes from 10 to 13 of 41.** hybrid-018, qpu-038, qpu-040, qpu-042 and qpu-044 started above Q in A2 only; qpu-016 and hybrid-017 started above Q in A1 only.
  - The drift rule caps the projected ratio at the job's end (against 1 + T = 1.5), not the ratio at start against Q = 1.25. A job delayed past a recal can start later in a segment, at a ratio above Q.
- **QPU-only wait median:** 97.8 → 90.3§, 76.2 → 106.2, 37.8 → 36.6, 40.8 → 56.4, 41.4 → 42.0.
- **Hybrid wait p95:** 522 → 522§, 177 → 404.4, 247.8 → 247.8, 355.2 → 355.2, 153 → 152.4.
- **Fraction started above Q (raw = corrected, no start moved):** 0.176 → 0.152§, 0.244 → 0.317, 0.037 → 0.037, 0.379 → 0.310, 0.071 → 0.071.
- **Ratio at start, p95:** 1.377 → 1.381§, 1.411 → 1.383, 1.178 → 1.181, 1.435 → 1.428, 1.265 → 1.265.
- Jobs held by the drift rule alone (A2, approximate): 4, 4, 0, 4, 0.
- **Corrected starts:** no QPU/hybrid start in seeds 6–10 fell in the last 36 feed s of a recal, so `correct_starts()` moved none. The four corrected starts in Step 3 (seeds 2–4) are unchanged.

**Seeds 1–10 pooled:**
- **Drift-recal overlap:**
  - A1: 3 of 10 seeds, 4 jobs. Seed 1 hybrid-001 28.9, seed 5 qpu-030 8.4, seed 7 qpu-016 40 and hybrid-017 40 feed min.
  - A2: 0 of 10 seeds, 0 jobs.
  - The A2 zero covers 17 drift recals in the runs, on 7 seeds (the other 3 seeds have none). In seed 6 it covers 47 of 48 jobs.
  - So the overlap difference now rests on 3 seeds and 4 jobs, up from 2 seeds and 2 jobs.
- **Summed wait A2 − A1:**
  - Larger in A2 on 7 seeds (1, 4, 5, 6§, 7, 9, 10), smaller on 2 (2: −12.0, 8: −3.0), equal on 1 (3).
  - The values range from −12.0 to 1572.6; median 100.2 over 10 seeds (77.4 over seeds 1–5, 123.0 over seeds 6–10).
- **Wait medians over 10 seeds (A1 / A2, feed min):**
  - QPU-only wait median 41.1 / 54.15, p95 208.2 / 222.
  - Hybrid wait median 80.1 / 81.9, p95 198.3 / 212.7.
- **Fraction started above Q, corrected:** median 0.20 / 0.17. Per seed, A2 is lower on 4 seeds (4, 5, 6§, 9), higher on 1 (7) and equal on 5 (1, 2, 3, 8, 10).
- **Ratio at start, corrected:** median 1.11 / 1.09; p95 median 1.39 / 1.37.
- Paused fraction median 0.16 in both arms.

**Checks:**
- **Independent recompute:** `policy/step3b_recompute.py` (output in `results/step3b/recompute.txt`) reads only sacct.txt, submitted.log, queue.log, forecast.log, transitions.log and run_config.json, not summary.json, jobs.csv or the table code. It recomputes 16 rows for all 20 runs plus the A2 − A1 sums: 330 values, all equal to `results/step3b_table.csv`. It also lists qpu-045 as the only job that never ran.
- **Tests:** `make test` passes: 51 feed + 14 workload + 125 policy = 190 tests. The new tests are `test_step3b_feed_calibration.py` (6), `test_run_step3b.py` (4) and `test_step3b_table.py` (7).
- Step 3b ([PR #13](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/13)) only added files, apart from this DEVLOG entry and one `.gitignore` line; no existing run directory or table changed.

**Limits:**
- Still 10 seeds, one run per seed and arm, and one drift parameter set. Most rows differ between arms on only a few seeds, and the overlap difference rests on 4 jobs in 3 seeds.
- The wait difference is driven by a few jobs per seed (seed 7: three jobs account for 802 of 1572.6 feed min). A2 − A1 is negative on 2 seeds (2, 8) and zero on 1 (3). The extra wait prevented overlap on only 3 of the 7 seeds where A2 waited longer (1, 5, 7); on the other 4 (4, 6, 9, 10) A1 had no drift-recal overlap.
- One A2 run has a job that never ran, so its values cover 47 of 48 jobs, and that job's wait is only a lower bound. The runner's checks, which reuse summarize.py, did not catch it. The table catches it.
- The drift model, its rate, spread and trigger, the reading noise and R0 are assumptions. Nothing here is measured on hardware.

## 2026-12-15: Step 3: calibration drift and a drift-aware gate (simulated)

**Goal:** add calibration drift to the simulated feed, let one policy read it, and measure on the Slurm 26.11.0 cluster (`CLUSTER_ENV_FILE=.env.26.11`; 26.05.2 stays the default) what changes when the drift is hidden, published as a noisy reading, or announced like the schedule. Everything is **simulated**, and every drift parameter is an **assumption**.

Tables: `results/step3_table.md` (and `.csv`), built by `policy/step3_table.py`. The two E0 columns are earlier runs read from their directories, **not re-run**: E0 predictive-pinned = `results/pinned_predictive/seed<N>`, E0 reservations-hres = `results/forecast_err_26.11/E0/reservations-hres/seed<N>`. They are from earlier days. No existing results table, run directory or `policy/step2_checks.py` was changed.

**Settings:** as in [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)/[#11](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/11). For seed N: workload seed N, feed seed 100+N, 36× (1 wall s = 0.6 feed min), 10 s poll, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, seeds 1–5, default time limits (`ceil(hold × 1.5) + 30` s). Runs: `policy/run_step3.sh` (resumable; run and manifest checks in `policy/step3_checks.py`, which imports `step2_checks.py`).

**Facts re-checked in the code before starting:**
- `FeedConfig` is a frozen dataclass, and feed state is a pure function of (seed, QPU, simulated time).
- On main, no policy read `metrics` or `drift_score` from the feed; the policies read only `status`, `healthy` and `next_recal`.
- The vendored `qrmi.lua` forwards a fixed set of keys (`status`, `status_reason`, `healthy`, `busy`, `capacity`, `updated_at`), so the plugin cannot see a new field. It was not edited.
- `summarize.py` named policies in two places (the pinned node; checks 2–3), and `recals_by_direction` used `keys[:4]` with `unmatched` last. Both now include the new policy and direction without changing old output.
- `run_baseline.sh` builds `forecast.log` from an inline `FeedConfig(...)`, and `make_reservations.py create` builds its own; both now pass the drift options, so drift recals appear in `forecast.log`.
- Recal durations: quick 40 min, full 100 min (`quick_recal_min`, `full_recal_min`); a drift recal uses `quick_recal_min`.

**What was added:**
- **Feed drift model** (`feed/calibration_feed.py`; off by default). Options: `--drift-rate-per-h R` (none = off), `--drift-sigma S`, `--drift-threshold T`, `--drift-publish {0,1}`, `--drift-announce {0,1}`. These pass through compose and `run_baseline.sh` (`DRIFT_*`).
  - Per segment (from the end of a recal to the next announced start), the ratio grows at a rate R·exp(S·z), with z seeded per segment.
  - A 40 min drift recal (kind `drift`, status `paused`) starts when the noise-free ratio reaches 1 + T. That happens only if the recal fits before the next announced recal and misses maintenance; otherwise the announced recal resets the ratio first.
  - The ratio resets at every recal end.
  - With publish on, `qpu_state` carries `"drift": {"error_ratio": <reading>, "trigger_ratio": 1 + T}`. The reading has about 2% relative noise from a new RNG stream.
  - With announce off, drift recals are unannounced (never in `next_recal`, `announced: false` in `forecast_log`).
  - `error_ratio(cfg, qpu, t)` is the noise-free ground truth used by the quality metrics.
  - Drift needs FORECAST_ERR_MIN = 0, no on-demand recals and no announce lead (ValueError otherwise).
- **Drift-aware gate** (`policy/predictive.py`): `--drift-gate --drift-rate-nominal R0`.
  - A QPU fits a job only if today's rule holds and `error_ratio + R0 × (limit + poll, feed h) < trigger_ratio`.
  - With the gate off, or with no `drift` key in the state, the rule is exactly today's.
  - Gate events log each QPU's `error_ratio`.
  - New policy `predictive-pinned-drift` = predictive-pinned + this gate.
  - The longest job's limit (420 s wall = 4.2 feed h) plus the poll (0.1 feed h) still fits at ratio 1.0, with a margin of 1.5 − 1.0 − 0.07 × 4.3 = 0.199 (test), so no job can be held forever by the drift rule alone.
- **`summarize.py`:** a `drift` direction in the overlap split, appended last and present only when drift is on. Also `drift_quality` (only when drift is on): ground-truth ratio at job start (median, p95), the mean ratio over each job's run (sampled each feed minute), and the fraction of QPU/hybrid jobs started above Q = 1 + T/2.
- **Scripts:** `policy/step3_checks.py`, `policy/run_step3.sh`, `policy/step3_table.py` and `policy/step3_feed_calibration.py`, each with tests. `make test`: 51 feed + 14 workload + 105 policy tests, all pass.

**Step 0:**
- **0a, golden:** with drift off, the feed's output is unchanged. The test hashes `qpu_state` every 7 min over 2 days and `forecast_log` with and without `mark_announced`, for seeds 42 and 101–105 × six forecast-error / on-demand / lead combinations. It matches the hashes taken before the change.
  - With drift on and publish off, there is no `drift` key.
  - Property tests: drift recals never overlap announced recals, maintenance or each other, and fit their segment. The ratio resets at every recal end. Results are deterministic and independent of query order, and segments are correct across day boundaries.
- **0b, feed-only calibration** (`results/step3/step0_feed_calibration.txt`; R = 0.07, S = 0.5, T = 0.5; 100 simulated days, feed seeds 101–105):
  - 1.032 drift recals per QPU-day on average (0.84–1.29 per QPU).
  - Paused fraction, median: 0.163 over 100 days (0.135 from announced recals only) and 0.171 over the first 20 feed h. E2 in [PR #11](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/11) was 17.7%.
  - Drift recals in a run's first 20 feed h, both QPUs: seed 101: 4, 102: 0, 103: 0, 104: 1, 105: 2.
  - The run starts mid-segment. The ratio at the feed epoch is median 1.247 and max 1.564 (feed seed 105, qpu0, above 1 + T because that crossing did not fit before the next announced recal).
  - R was checked once against these feed-only counts and left at 0.07. It was never tuned from run outcomes.
- **0c, cluster smoke** (`results/step3/step0_26.11.0.log`; RUN_MIN 4, seed 1, 26.11.0; not in the tables):
  - (i) predictive-pinned-drift passed all checks. The first gate hold (job 8223) logged `qpu0 err=1.5212`, `qpu1 err=1.2886`, and holds were released after qpu0's drift recal ended.
  - (ii) reservations-hres with drift on and publish 0, as in A3: checks 0, 0b and 1 passed. 4 reservations were created (rc 0, 0 failed), and in 18 queue polls a job pended `HRESDisabled`. All 18 were for qpu0: 15 inside qpu0's announced full recal (feed 04:00–05:40) and 3 just after it ended (the plugin's lag). None falls in a drift recal, so this smoke shows the plugin pausing new license jobs for an announced recal only. The evidence for drift recals is from A3's runs (see Observations).
  - (iii) reservations-hres with drift on and publish 1, so the feed state carries the extra `drift` key while the plugin polls it. This was added after the 20 runs, because (ii) had not tested the plugin with the key present. The feed served `"drift": {"error_ratio": 1.4517, "trigger_ratio": 1.5}` during the run. Checks 0, 0b and 1 passed, all 6 jobs completed, 4 reservations were created (rc 0), and in 17 queue polls a job pended `HRESDisabled`, all inside qpu0's announced full recal (feed 04:00–05:40). So in this run the plugin worked with the extra key present, as expected from `qrmi.lua` reading fixed keys.
- **0d:** `make test` passes. `summarize.py` from before and after the Step 3 changes gave byte-identical `summary.json` and `jobs.csv` on copies of five existing run directories (one each from `pinned_predictive`, `forecast_err_26.11` E0 and E2, `step2/lead`, `step2/timelimit`).

**Parameters (all assumptions):**
- R = 0.07 per feed hour (median drift rate), S = 0.5 (per-segment log-normal spread), T = 0.5 (drift recal at ratio 1.5), Q = 1.25 (the quality line).
- R0 = 0.07 (the rate the gate projects with; the true per-segment rate is random, so the projection is imperfect on purpose).
- About 2% relative reading noise; a 40 min drift recal.
- Drift grows with time since the last recal, not with load.
- Neither paper below gives a drift rate, so R is our choice.

**Runs (Slurm 26.11.0, simulated):** 20 new runs:
- A1-pp-hidden (predictive-pinned, publish 0) and A2-pp-drift (predictive-pinned-drift, publish 1), interleaved by seed.
- Then A3-rh-hidden (reservations-hres, publish 0).
- Then B1-pp-announced (predictive-pinned, drift recals announced, publish 0).

All arms share drift base D: FORECAST_ERR_MIN 0, no on-demand recals, lead unset, R/S/T as above.

Attempts and timing:
- 22 attempt starts. 20 passed every summary check on their first attempt (no retries, no `KEPT_FAILED_CHECK3`).
- The other two were both A1 seed 5. Two machine restarts stopped the runner mid-run (attempts started 05:31:48 and 07:30:03 UTC); no run directory was copied.
- After each restart, Docker and the cluster were brought back up. The second restart left 2 pending jobs from the interrupted run in the queue; they were cancelled. The runner was then relaunched, and it skipped the passed runs. Both restarts are logged in the runner log.
- Runner started 2026-12-15 00:56:24 UTC and finished 16:27:37 UTC (about 15.5 h, of which about 4 h were lost to the restarts).

Every manifest is byte-identical to `results/static/seed<N>/manifest.json`, and all jobs completed in every run.

**Results.** Medians over seeds 1–5 in feed minutes; per-seed values are in `results/step3_table.md`. The headline numbers below were recomputed from the raw logs (`sacct.txt`, `submitted.log`, `queue.log`, `forecast.log`, `transitions.log`) by a separate script that doesn't use `summary.json`, and they agree with the table. Overlap is against the feed's true windows. Ratios are ground truth, not the reading. p95 over n ≤ 20 jobs is one job.

| Metric (median of 5) | E0 pp | A1 pp-hidden | A2 pp-drift | B1 pp-announced | E0 rh | A3 rh-hidden |
|---|---|---|---|---|---|---|
| Overlap from drift recals, per seed | – | 28.9, 0, 0, 0, 8.4 | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 | – | 33.3, 0, 0, 0, 10.2 |
| Total overlap | 0 | 0.1 | 0 | 0 | 0 | 0 |
| QPU-only wait median | 24.9 | 30 | 51.9 | 56.1 | 30.3 | 29.4 |
| QPU-only wait p95 | 223.2 | 223.8 | 223.8 | 231 | 228 | 227.4 |
| Hybrid wait p95 | 186.6 | 186.6 | 186.6 | 216 | 189.6 | 190.2 |
| Completion p95 | 224.4 | 224.4 | 224.4 | 226.8 | 237.6 | 228.6 |
| Ratio at start, median | – | 1.12 | 1.10 | 1.08 | – | 1.11 |
| … with starts corrected for 1 s sacct resolution | – | 1.12 | 1.09 | 1.08 | – | 1.11 |
| Mean ratio over a job's run | – | 1.17 | 1.15 | 1.13 | – | 1.15 |
| Fraction started above Q | – | 0.21 | 0.21 | 0.19 | – | 0.19 |
| … with starts corrected for 1 s sacct resolution | – | 0.21 | 0.19 | 0.19 | – | 0.19 |
| Paused fraction | 0.14 | 0.16 | 0.16 | 0.16 | 0.14 | 0.16 |
| Drift recals in the run, per seed | – | 4, 0, 0, 1, 2 | 4, 0, 0, 1, 2 | 4, 0, 0, 1, 2 (announced) | – | 4, 0, 0, 1, 2 |

**Observations** (five seeds, simulated; the drift model and every parameter are assumptions, and the error ratio is a modelled quantity, not a fidelity):
- **Drift recals reach only some seeds.** Drift recals started inside the run window on seeds 1, 4 and 5 only (4, 1 and 2 across both QPUs). On seeds 2 and 3 none did, and the drift rule held no job there. On those two seeds A2 differs from A1 by −12.0 and 0.0 feed min of summed QPU+hybrid wait, which gives a rough sense of run-to-run spread.
- **A1 → A2, overlap (rests on 2 seeds and 2 jobs):** drift-recal overlap goes 28.9 → 0 on seed 1 (one job, hybrid-001) and 8.4 → 0 on seed 5 (one job, qpu-030). On seed 4 it is 0 in both: the one drift recal hit no running job in A1.
- **A1 → A2, quality (3 seeds with drift recals; counts with starts corrected for 1 s sacct resolution, see the last bullet):**
  - Seed 5: jobs started above Q go 6 → 4 of 21 (median start ratio 1.130 → 1.053; mean ratio over a job's run 1.189 → 1.146). No start was corrected on this seed.
  - Seed 1: unchanged at 10 of 32 (start median 1.177 → 1.174; mean over run 1.217 → 1.204).
  - Seed 4: 5 → 4 of 27. The raw count reads 5 → 5 because A2's qpu-035 is counted at its pre-reset ratio (1.573); the one fewer is qpu-030 (next bullet).
  - Seed 2 (no drift recal in the run): 3 of 19 in both A1 and A2 (raw 4 in both; one start corrected in each).
  - So in these runs the gate mostly kept jobs out of drift recals. Whether it also kept jobs off a drifted QPU differed by seed: a job short enough to fit before the projected trigger still starts at a high ratio.
- **A1 → A2, wait cost:** summed extra QPU+hybrid wait was 77.4 (seed 1), 147.6 (seed 4) and 128.4 (seed 5) feed min.
  - Per seed, the QPU-only wait median changes only on seed 5 (30.0 → 51.9). The median-of-5 row moves from 30 to 51.9 only because seed 5 is the middle seed. The p95 waits move by at most 3 feed min (QPU-only p95: 0, 0, 0, +0.6, −3.0; hybrid p95: 0, +0.6, 0, +0.6, 0).
  - On seed 4 the cost bought no overlap. Job qpu-030 started in A1 at a true ratio of 1.47 and finished 3.8 feed min before qpu0's drift recal. In A2 the gate held it (reading 1.42; projected 1.51 > 1.5), and it started 136 feed min later at 1.005, after the drift recal and the next quick recal. With starts corrected, it is the one job fewer above Q on this seed (5 → 4 of 27); the raw count hid this (see seed 4 above).
  - Is that a trade worth making? It depends on what a high-ratio job costs, which this model does not say.
- **B1 (drift recals announced) as the bracket:**
  - Drift-recal overlap is 0 on every seed.
  - Raw, fewer jobs start above Q than in A1 on seeds 1, 2, 4 and 5 (6 vs 10 of 32, 3 vs 4 of 19, 4 vs 5 of 27, 4 vs 6 of 21); seed 3 is equal (5 of 24).
  - With starts corrected: fewer on seeds 1, 4 and 5; seed 2 is a tie (3 of 19), and no drift recal started in seed 2's run.
  - The cost is larger: summed extra wait vs A1 is 359.4 (seed 1) and 901.2 (seed 5); seeds 2 and 3 wait less (−48.6, −12.6) and seed 4 waits 153.0 more.
  - Hybrid wait p95 on seeds 1 and 5 is 367.8 and 358.2 (vs 186.6 and 210 in A1), one job each. Example: job 8933 in seed 1 has a 180 feed min limit and was held from 14:13 to 19:09. The announced drift recal ended at 17:58, only 28 min before the next quick recal, so the job waited through both.
  - Announcing a random process this early is perfect foresight, so B1 bounds the information side, not a realistic feed.
- **A3 (reservations-hres, drift hidden):** drift-recal overlap is 33.3 (seed 1) and 10.2 (seed 5), close to A1's 28.9 and 8.4. The plugin sees the drift recal only once the status is `paused`, which stops new license jobs but not jobs already running. This rests on 2 seeds and 3 jobs (hybrid-001 and qpu-051 on seed 1, qpu-030 on seed 5). With the vendored plugin unedited, reservations-hres cannot read the published reading (one arm, as planned).
  - The plugin does pause new license jobs during drift recals. From A3's `queue.log`: on seed 1, hybrid-009 (pinned to qpu1) pended `HRESDisabled` in 11 polls inside qpu1's drift recal (feed 03:26:27–04:06:27). On seed 5, qpu-029 (qpu1) pended in 6 polls inside qpu1's drift recal (feed 15:28:58–16:08:58).
- **Four start ratios are timing artifacts of 1 s sacct resolution (±36 feed s).**
  - In each case the job's mapped start falls at most 36 feed s before the end of a recal on its QPU. The ratio keeps growing during a recal and resets only at its end.
  - The loop logged the QPU's QPU_IN and the job's gate release in the same wall second as the job's sacct start, at or after the recal end in feed time.
  - The corrected rows in `results/step3_table.md` evaluate these starts at the recal end + 1 s; the raw rows are kept. The four jobs:
    - A1 seed 2 qpu-035 (8379): 7 feed s before the end of qpu0's quick recal; 1.437 → 1.0.
    - A2 seed 2 hybrid-007 (8389): 3 feed s before the end of qpu0's full recal; 1.629 → 1.0. This was A2 seed 2's raw p95 (1.63), and the gate read 1.0234 at release.
    - A2 seed 4 qpu-035 (8580): 21 feed s before the end of qpu1's quick recal; 1.573 → 1.0.
    - B1 seed 3 qpu-008 (8996): 7 feed s before the end of qpu0's full recal; 1.171 → 1.0.

**Known limits:**
- 5 seeds and 2 simulated QPUs. Each 30-min run spans about 18–21 simulated hours, and only 3 of 5 seeds see any drift recal in the run, so the A1 vs A2 overlap result rests on 2 seeds and 2 jobs.
- The drift process is an assumption: time-driven, not load-driven, and with no rate from the literature.
- The gate projects with R0, the median rate. The true per-segment rate is random (S = 0.5), so the gate is not a calibrated predictor.
- The ratio can exceed 1 + T when a crossing doesn't fit before the next announced recal.
- The quality metric is a modelled ratio, not a fidelity, and the fraction above Q is coarse (19–32 jobs per seed).
- Feed-time mapping uses 1 s sacct resolution (±36 feed s); four starts fell in the last 36 feed s of a recal and are corrected in separate rows.
- The E0 references are from earlier days, and B1's announcement is perfect foresight.

**Literature (context only, not used as parameters; both papers opened):**
- Mansfield et al., arXiv 2509.12949, sec. 3.2, describe an automated routine recalibration whose timing the HPC center controls (quick about 40 min, full about 100 min). They note that deviating benchmark results can be a sign that a recalibration is needed. They give no drift rate and do not say benchmarks trigger recalibrations automatically.
- Deng et al., arXiv 2508.21231, analyse about 250 days of daily calibration data from a 20-qubit system. They mention drift on shorter timescales (minutes to hours) and give no degradation rate.

**What broke during the runs:**
- **Two machine restarts** interrupted A1 seed 5 twice. Nothing partial was committed. The second restart left 2 pending jobs from the interrupted run in the Slurm queue, and they were cancelled before relaunching. No check failed in any run.
- **Code fixes found while building:** the predictive CLI test needed `--feed-speed`. An early byte-compare of `summarize.py` used a committed `summary.json` that an older `summarize.py` had written; comparing the `summarize.py` from before and after this change on the same copies is the correct check, and it showed no difference.

## 2026-12-12: Step 2: reservations + live status, tighter time limits, announcement lead time (simulated)

**Goal:** three follow-ups to [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10), on the Slurm 26.11.0 cluster (`CLUSTER_ENV_FILE=.env.26.11`; 26.05.2 stays the default). Everything is **simulated**.
- (A) The missing control from [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10): **reservations + live status** (`reservations-hres`). [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s E1 compared reservations alone against predictive, which also reacts to the live `paused` status.
- (B) **Tighter Slurm time limits.** Does a tighter limit shorten waits, and does it expose overlap from recals that came earlier than published?
- (C) **Announcement lead time.** Replay the recal schedule with recals announced only L feed min ahead.

Tables: `results/step2_table.md` (and `.csv`), built by `policy/step2_table.py`. [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s runs are read from their directories, not re-run (E0 predictive-pinned = `results/pinned_predictive/`). `results/week5_combined.md`, `results/sweep_table.md`, `results/forecast_err/table.md` and `results/pinned_forecast_table.md`/`.csv` are unchanged.

**Settings:** as in [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10). For seed N: workload seed N, feed seed 100+N, 36× (1 wall s = 0.6 feed min), 10 s poll, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, seeds 1–5. Runs: `policy/run_step2.sh` (resumable; its run and manifest checks are in `policy/step2_checks.py`, tested).

**Facts re-checked in the code before starting:**
- `gen.py`: `limit_s = ceil(hold_s * 1.5) + 30`, and `slurm_limit_s` rounds it up to whole minutes.
- Over the 217 jobs of `results/static/seed1-5`: median `slurm_limit_s` 120 s, median hold 38.1 s.
- From those runs' `jobs.csv` (sacct start/end, 1 s resolution): elapsed − hold is −0.4 to 5.5 s, and elapsed/`slurm_limit_s` is 0.34 median, 0.59 max. So jobs use about a third of their limit.
- `run_baseline.sh` hard-coded `[ "$POLICY" = reservations ]` in three places (the early-exit delete, the create, the post-run delete). The copy of `reservations.log` was already ungated (copied if present). All three are now a `RESERVE=1` flag.
- Plugin reaction: in the 2026-12-03 check the plugin disabled a layer 11–14 s wall (about 7–8 feed min) after a recal started. In Step 0 A2(b) below it logged `disable_layer=true` 4 s after an override; both fit "within one 10 s maintenance cycle, plus the feed poll".

**Step 0, Part A: do reservations and the plugin work together?** Yes to all three (`results/reservations_hres/step0_26.11.0.log`, raw output; feed seed 2 at speed 1):
- **A1:** with the plugin on, `make_reservations.py create` created both LICENSE_ONLY reservations (rc 0). They were unchanged after 35 s (3 plugin cycles) and after `scontrol reconfigure`. A test reservation went ACTIVE under the plugin.
- **A2(a):** a license job whose limit crossed the reservation (`--time=05:00`) pended `ReqNodeNotAvail, May be reserved for other job` and started exactly at the reservation's end. A job that fits (`--time=01:00`) ran at once.
- **A2(b):** with qpu0 overridden to `paused`, the plugin set `DisableLayer=true` 4 s later. The running license job was unaffected (COMPLETED); a new one pended `HRESDisabled` and ran once the override was cleared.
- **A3:** with a license job running, a reservation on that license starting 10 s later was created (rc 0). The running job completed; a later job pended `ReqNodeNotAvail` and started after the reservation ended. A repeat with the reservation 5 s ahead went the same way. (An earlier sub-test was invalid: its holder job was still pending when the reservation was made. The log marks it.)

**Step 0, Part B: how does Slurm round short limits?** (`results/step2/timelimit/step0_26.11.0.log`)
- `--time=00:12`, `00:45`, `00:59` and `01:00` are all stored as 1:00; `01:01` and `01:45` as 2:00.
- Enforcement: `--time=00:12` with a 40 s sleep COMPLETED (TimeLimit 00:01:00); with a 75 s sleep it hit TIMEOUT at 1:01.
- So the shortest effective limit is 60 s, and the tight rule's per-second limits still become whole minutes.

**What was added, and why.**
- **`reservations-hres` policy** (`run_baseline.sh`): the same per-job license requests and `make_reservations.py` reservations as reservations, with the vendor plugin ON (`resources.yaml`) and an observe-only loop. This is the control [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10) was missing: reservations plus Slurm's own reaction to the live `paused` status. `run_config.json` records `qpu_request`, `hres_config` and `reserve`.
- **Time-limit rule options** (`workload/gen.py`): `--limit-factor F` (default 1.5) and `--limit-pad-s P` (default 30), through `limit_for(hold_s, F, P)`; F ≥ 1 and P > 0 are enforced. The defaults reproduce every `results/static` manifest byte for byte (test). `LIMIT_FACTOR`/`LIMIT_PAD_S` in `run_baseline.sh`, recorded in `run_config.json` (non-default runs also write the rule text).
- **New summary check `0b_no_job_timeout`**, and `recal_margin_published` in `summary.json`: for each QPU/hybrid job that ended before the next announced recal on its QPU, margin = published start − job end (feed min).
- **`--announce-lead-min L`** in the feed (`FeedConfig.announce_lead_min`, default None; `ANNOUNCE_LEAD_MIN` through compose and `run_baseline.sh`): `next_recal` is visible only from true start − L, and null before that. On-demand recals are never announced. It needs an exact forecast (FORECAST_ERR_MIN=0). `forecast_log()` adds `announce_time` only when L is set; with L unset the feed's output is byte-identical (golden hashes). Every consumer of `next_recal` was checked for null: the HTTP feed, the HRES shim, `make_reservations.py`, `predictive.py` (tests for each).
- **`make_reservations.py watch`**: polls the feed every 5 wall s and reserves each recal once it is announced, logging every create and failure (`summary.json` → `reservations`). `run_baseline.sh` starts it for reservations policies when L is set and stops it through `stop_loop`; `create` is unchanged for the L-unset case.
- **Smaller:** the pure parsing of `predictive.py`'s `squeue -o "%i|%r|%b|%l|%W"` line is now `parse_pending_line()`, and the pinned filter is `restrict_to_pinned()`, both tested.

**Parameters (all assumptions).**
- **Time-limit rules:** current = `ceil(hold_s × 1.5) + 30`; TIGHT = `ceil(hold_s × 1.1) + 10`. Slurm rounds both up to whole minutes. MID (1.25, 15) was not run.
- **Lead times:** L = 30 and L = 120 feed min, on the E2 base (exact announced schedule, one unannounced 40 min on-demand recal per QPU per simulated day). L = ∞ is [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s E2 runs.
- **Cadence (unchanged):** the feed's model has a daily 100 min full recal and a 40 min quick recal about every 6 h. Over the 15 E2-base runs each run spans 18.2–21.6 simulated hours and has a median of 4 recals per QPU (1 of them on-demand). A QPU is paused by a recal for a median 17.7% of the time. This cadence is **denser than real full-recal cadence**, so overlap per run is not a prediction for real systems.
- **What the literature says (context only, not used as parameters):** LRZ reports a full recalibration about twice a week on its 5-qubit system (Deng et al., ISC 2024). The 20-qubit system there ran daily calibration cycles over 250 days (arXiv 2508.21231). The center controls when calibration runs, and deviating benchmark results can be a sign that a recalibration is needed; the paper does not say benchmarks trigger recalibrations automatically, and no announcement lead time is published (Mansfield et al., arXiv 2509.12949, sec. 3.2). The lead times here are therefore assumptions, not measured values.

**Runs (Slurm 26.11.0, simulated).** 75 new runs: Part A 20 (E0–E3 × reservations-hres × seeds 1–5), Part B 25 (TIGHT × E1 × reservations, reservations-hres, predictive, predictive-pinned, reactive), Part C 30 (L30/L120 × reservations, reservations-hres, predictive-pinned). 77 attempts: one run was interrupted by hand and re-run, and one was retried (see "What broke"). Runner started 2026-12-12 18:22 UTC and finished 2026-12-14 13:24 UTC (about 43 h serial). The tables hold 195 run cells; the rest are [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s run directories.
- All jobs completed in every run, and no job hit TIMEOUT (check 0b), including all TIGHT runs.
- Every manifest is byte-identical to `results/static/seed<N>/manifest.json` (Parts A and C). Every TIGHT manifest has the same `arrival_s`, `hold_s`, type, cpus and qpu per job as static, differs only in the limits, and is byte-identical across the five policies.
- 74 of the 75 runs passed all of summarize.py's checks. **B E1 predictive TIGHT seed 2 failed check 3 on both attempts**; the second attempt is kept, marked `KEPT_FAILED_CHECK3` and ‡ in the table. [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s E1 predictive seed 2 (also ‡) fails the same way on the same seed: E1 seed 2's recal windows fall where classical jobs run on the other node, so it is structural to that seed, not a loop bug. The retried run's first attempt isn't kept. The check was not changed.

**Results.** Medians over seeds 1–5, in feed minutes; per-seed values are in `results/step2_table.md`. Overlap = overlap with the feed's true recal windows. QPU and hybrid p95 are one job each (n ≤ 20).

*Table 1 (Part A): reservations vs reservations + live status. Values: reservations / reservations-hres / predictive-pinned / predictive / reactive.*

| Metric | E0 exact | E1 shifted ±60 | E2 on-demand | E3 both |
|---|---|---|---|---|
| Overlap | 0.2 / 0 / 0 / 0 / 68.2 | 42.1 / 0 / 0 / 0 / 68.7 | 28.9 / 19.8 / 10.7 / 17.3 / 68.1 | 62 / 19.2 / 12 / 19.4 / 68 |
| … on-demand | 0 / 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 / 0 | 28.9 / 19.8 / 10.7 / 17.3 / 0 | 28.9 / 19.2 / 12 / 16.8 / 4.2 |
| … earlier than published | – | 0 / 0 / 0 / 0 / 45.5 | – | 0 / 0 / 0 / 0 / 45.4 |
| … later than published | – | 42.1 / 0 / 0 / 0 / 18.6 | – | 40 / 0 / 0 / 0 / 18.6 |
| QPU-only wait median | 25.8 / 30.3 / 24.9 / 1.8 / 0 | 44.1 / 64.8 / 61.8 / 1.8 / 0 | 26.4 / 29.7 / 28.5 / 2.4 / 0.6 | 46.8 / 73.8 / 60.3 / 2.1 / 0 |
| QPU-only wait p95 | 229.2 / 228 / 223.2 / 115.8 / 31.8 | 241.2 / 241.2 / 224.4 / 114.6 / 32.4 | 229.2 / 227.4 / 223.2 / 115.2 / 34.3 | 231.6 / 240.6 / 220.2 / 114 / 34.3 |
| Hybrid wait p95 | 183.6 / 189.6 / 186.6 / 124.8 / 13.8 | 181.2 / 189.6 / 188.4 / 104.4 / 13.8 | 183 / 190.2 / 189 / 125.4 / 16.8 | 181.2 / 189.6 / 188.4 / 108.6 / 15 |
| Classical wait p95 | 1.2 / 0.6 / 1.2 / 12 / 6 | 0.6 / 1.2 / 1.8 / 12 / 6 | 0.6 / 0.6 / 1.2 / 13.2 / 6 | 0.6 / 0.6 / 1.2 / 8.4 / 6 |
| Completion p95 | 223.8 / 237.6 / 224.4 / 171.6 / 117 | 219 / 248.4 / 245.4 / 149.4 / 117 | 216.6 / 228.6 / 228 / 166.2 / 117 | 225 / 247.8 / 241.2 / 150.6 / 117 |

*Table 2 (Part B): current vs TIGHT time limits under E1. Values: current → TIGHT.*

| Metric | reservations | reservations-hres | predictive-pinned | predictive | reactive |
|---|---|---|---|---|---|
| Overlap | 42.1 → 42.3 | 0 → 0 | 0 → 0 | 0 → 0 | 68.7 → 68.2 |
| … earlier than published, per seed | 0,0,0,0,0 → 1,0,19.9,16.2,0 | 0,0,0,0,0 → 0.9,0,19.4,0,0 | 0,0,0,0,0 → 0,0,19.8,0,0 | 0,0,5.8,1.9,0 → 0,0,27,1.9,0 | median 45.5 → 46.5 |
| QPU-only wait median | 44.1 → 1.2 | 64.8 → 9.3 | 61.8 → 18 | 1.8 → 3 | 0 → 0.6 |
| QPU-only wait p95 | 241.2 → 165.6 | 241.2 → 234 | 224.4 → 210 | 114.6 → 114 | 32.4 → 32.4 |
| Hybrid wait p95 | 181.2 → 159 | 189.6 → 157.2 | 188.4 → 127.8 | 104.4 → 90 | 13.8 → 14.4 |
| Completion p95 | 219 → 150.6 | 248.4 → 177.6 | 245.4 → 163.8 | 149.4 → 147 | 117 → 117 |
| Margin to next published recal start: median of per-seed min | 47.3 → 31.7 | 46.7 → 31.8 | 55.5 → 55.4 | 55.6 → 41.3 | 1.5 → 0.6 |
| Margin p5 | 66.2 → 45.1 | 66.1 → 45 | 66.5 → 59.5 | 57.1 → 52 | 2.5 → 1.6 |

*Table 3 (Part C): announcement lead time on the E2 base. Values: L=30 / L=120 / L=∞.*

| Metric | reservations | reservations-hres | predictive-pinned |
|---|---|---|---|
| Overlap | 40 / 30.6 / 28.9 | 40 / 19.7 / 19.8 | 40 / 10.8 / 10.7 |
| … announced recals, per seed at L=30 | 0, 40, 105.4, 0, 40.7 | 0, 40, 105.2, 0, 40.8 | 0, 40, 104.2, 0, 40.1 |
| … announced recals (median) | 40 / 0 / 0 | 40 / 0 / 0 | 40 / 0 / 0 |
| … on-demand recals | 7.8 / 30.6 / 28.9 | 0 / 19.7 / 19.8 | 0 / 10.8 / 10.7 |
| QPU-only wait median | 1.2 / 22.8 / 26.4 | 1.2 / 22.2 / 29.7 | 2.4 / 24 / 28.5 |
| QPU-only wait p95 | 110.4 / 177 / 229.2 | 117 / 177 / 227.4 | 115.2 / 168.6 / 223.2 |
| Hybrid wait p95 | 103.8 / 183 / 183 | 103.2 / 190.2 / 190.2 | 104.4 / 186.6 / 189 |
| Completion p95 | 132 / 164.4 / 216.6 | 132 / 181.8 / 228.6 | 138 / 164.4 / 228 |
| Announced recals known in advance | all (4–6 per run) at every L | all (4–6 per run) at every L | all (4–6 per run) at every L |
| Failed reservation creates (all seeds) | 0 | 0 | – |

**Observations** (five seeds, simulated; the time-limit rules, lead times and cadence are assumptions, and none of this is a claim about real QPUs):
- **Part A: what the plugin buys.**
  - **E1 (shifted recals):** reservations + live status removes all of reservations' overlap from recals that came later than published (42.1 → 0; 0 on every seed, against 13.2–61.4 for reservations). The reservation covers the published window; when the recal runs past it, the plugin's `HRESDisabled` stops new license jobs from starting. On E1 it matches predictive-pinned in overlap (0) and roughly in waits (QPU-only median 64.8 vs 61.8, completion p95 248.4 vs 245.4).
  - **The cost:** QPU-only wait median rises from 44.1 to 64.8 on E1 (46.8 → 73.8 on E3). The p95 waits barely move.
  - **E3:** overlap falls from 62 to 19.2, close to predictive (19.4) and predictive-pinned (12).
  - **E2 (on-demand only):** overlap falls only from 28.9 to 19.8, and per seed it is unchanged except seed 1 (36.6 → 15.6). Splitting the on-demand overlap by job start shows why: summed over the 5 seeds, reservations had 5 jobs start *inside* an on-demand window (40.8 min of overlap). The plugin prevented 4 of those starts, all in seed 1. reservations-hres had 1 (seed 4), starting 3.1 feed min in, which is within the plugin's 11–14 s (6.6–8.4 feed min) lag; that job overlapped 7.8 feed min, the same as under reservations alone. Almost all of what remains (122.7 min summed) is jobs that were already running when the recal began, which no policy here can stop without preemption.
  - **So the lag costs little here.** predictive-pinned also had one job start inside a window, in the same seed (seed 4, 4.2 feed min in, 7.2 min, within its 10 s poll). Its lower median (10.7 vs 19.8) comes from seeds 1 and 4, where different jobs happened to be running at the recal start, so it is a scheduling difference, not the plugin's lag. With n = 5 and two on-demand recals per run, this gap is within noise.
- **Part B: tighter limits.**
  - **(i) Waits shorten for the pinned policies:** QPU-only wait median 44.1 → 1.2 (reservations), 64.8 → 9.3 (reservations-hres), 61.8 → 18 (predictive-pinned). Completion p95 drops by 68–82 feed min. Per seed the drop shows on most seeds, not all: reservations' per-seed QPU-only medians go [65.4, 44.1, 127.2, 0, 32.7] → [1.2, 43.5, 25.8, 0, 1.2]. predictive and reactive barely change: they don't hold jobs back for a published recal, so the limit matters little to them.
  - **(ii) Early-recal overlap is exposed, but only on some seeds.** At the current limits the pinned policies had 0 overlap from recals that came earlier than published. TIGHT shows 19–20 feed min in seed 3 for reservations, reservations-hres and predictive-pinned; for reservations-hres and predictive-pinned it is seed 3 only. reservations also has 16.2 in seed 4, and predictive goes 5.8 → 27 in seed 3. The medians (0–1) hide this.
  - **The plugin's "later than published = 0" holds at the current limits, not under TIGHT.** Under TIGHT, reservations-hres seed 3 has 29.0 feed min of total overlap: 19.4 from an earlier recal plus 9.6 from a later one (hybrid-023 started 0.7 feed min after the late recal's true start, inside the plugin's lag).
  - **The margin shows the mechanism.** A tighter limit lets a job run closer to the published start: the per-seed minimum margin drops from about 47 to 32 feed min for reservations and reservations-hres (to about 26 in seed 3); for predictive-pinned it is 55.5 → 55.4. With ±60 feed min of forecast error, a recal that comes earlier than published can then hit the job. No non-reactive job ended within 10 feed min of the published start under either rule.
  - **Slurm's 60 s minimum limits how tight TIGHT is.** It binds for 9–21 of the 19–32 QPU/hybrid jobs per seed under TIGHT (4–16 under the current rule), so the effective TIGHT limit is max(60 s, rounded-up `ceil(hold × 1.1) + 10`).
  - **So the gain has a price.** The shorter waits come with exposure to early recals that the current 1.5× + 30 s slack hid; with five seeds the size of that exposure is not well measured.
- **Part C: announcement lead time.**
  - **L = 120 is enough here.** No announced-recal overlap (reservations 0.4 on one seed), total overlap equal to L = ∞ in the median; seed 5 is ~26 feed min lower for all three policies, all from on-demand recals the lead time doesn't touch. Every announced recal was reserved before its start (0 failed creates in 20 watcher runs). Waits are shorter than at L = ∞ (QPU-only p95 about 170–177 vs 223–229). The shorter p95 comes from seeds 1–2 (about equal on 3–5), where the p95 job has a 144 feed-min limit that recals 120–144 min out no longer block.
  - **L = ∞ is not a same-day control.** It is [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s runs, from another day, with reservations made up front by `create`, not `watch`. So the L = 120 vs L = ∞ differences have no same-day control.
  - **L = 30 is not.** 40–105 feed min of announced-recal overlap in seeds 2, 3 and 5, the same for all three policies. Every one is a long hybrid job (hold 69–144 feed min; two at the 240 s hold cap) that started before its recal was announced: when the announcement comes 30 feed min ahead, the job is already running and will run into the recal. One exception, in seed 3: a job started 2 feed min after the announcement, inside the watcher's 5 s (3 feed min) poll and the loop's 10 s poll. Waits are much shorter (QPU-only median about 1–2).
  - **Does reservations + live status close the gap to predictive-pinned?** At L = 120 and L = ∞, not fully: 19.7 vs 10.8, the same on-demand gap as in Part A, from seeds 1 and 4. At L = 30 they are equal, because the overlap is then dominated by jobs that started before the announcement, which neither policy can avoid.
  - **The lead time matters relative to job length.** At L = 30 many hybrid jobs are longer than the lead, and announced recals hit them. At L = 120 only one run had any announced-recal overlap (0.4 feed min), although the longest hybrid jobs (about 150 feed min) are still longer than the lead: few long jobs started in the 120 min before a recal. Real job lengths and lead times would move this line.

**What broke during the runs:**
- **Runner stopped by hand once.** After the first run (A E1 reservations-hres seed 1) I stopped the runner to merge the lead-time code and test the watcher live. The interrupted seed 2 run had just started; `run_baseline.sh`'s trap cancelled its jobs and removed its reservations, and it was re-run from the start.
- **Check 3 on predictive seed 2 again.** B E1 predictive TIGHT seed 2 failed check 3 (`3_classical_running_on_qpu_out_node`) on both attempts, like [PR #10](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/10)'s E1 predictive seed 2. It fails the same way on the same seed in both PRs (E1 seed 2's recal windows fall where classical jobs run on the other node), so it is structural to that seed, not a loop bug. The retried run's first attempt isn't kept. The runner keeps a run when check 3 is the only failure on both attempts, marks it, and does not change the check.
- **Smoke-test findings (not in the tables):** the first live test (reservations-hres, TIGHT, RUN_MIN 4) failed check 1 only because it ended before the first recal. The watcher test (L = 30, RUN_MIN 8) created both reservations about 45 wall s before their recals, and left no watcher process or reservation behind.
- **Code fixes found while building:** `published_margins` compared offset-naive and offset-aware times when called from the table script (fixed, test added). A feed test assumed whole-second recal starts (true starts have sub-second parts; the test now checks ±1 s around the logged announce time). The watcher's end-to-end test counted a recal announced before the run's end but starting after it (now filtered on `announce_time`). In `run_step2.sh`, an unknown scenario name slipped past `params()` (fixed).

## 2026-12-09: Pinned predictive and forecast error on Slurm 26.11.0 (simulated)

**Goal:** two questions, on the Slurm 26.11.0 cluster (`CLUSTER_ENV_FILE=.env.26.11`; 26.05.2 stays the default). Everything is **simulated**.
- (a) How much of the wait gap between predictive and reservations comes from each QPU job being pinned to one QPU? A new policy, predictive-pinned, uses the same per-job pinning as hres and reservations.
- (b) How do reservations and predictive behave when the advance recal schedule is wrong? Forecast error = announced recals that start earlier or later than published, plus unannounced on-demand recals.

Tables: `results/pinned_forecast_table.md` (and `.csv`), built by `policy/pinned_forecast_table.py`. `results/week5_combined.md`, `results/sweep_table.md` and `results/forecast_err/table.md` are unchanged.

**Settings:** as in week 5. For seed N: workload seed N, feed seed 100+N, 36× (1 wall s = 0.6 feed min), 10 s poll, RUN_MIN 30, seeds 1–5. Every run's `manifest.json` is byte-identical to `results/static/seed<N>/manifest.json` (checked by the runner after each run, and again by the table script). Runs: `policy/run_pinned_fe.sh` (resumable; commits each run directory once it passes).

**Step 0: can one job carry both a GRES and a license?** Yes (`results/pinned_predictive/step0_26.11.0.log`, raw output):
- **0A:** `sbatch --gres=qpu:1 --licenses=qpu0:1` is accepted, and the job runs on c1 (qpu0's layer node).
- **0B:** `squeue` shows both: `%b` = `gres/qpu:1`, `%W` = `qpu0:1` (`(null)` for a GRES-only job).
- **0C:** with c1 set to `Gres=qpu:0`, a combined qpu0 job pends `ReqNodeNotAvail, May be reserved for other job`, while a license-only qpu0 job **runs** on c1. After `Gres=qpu:1` the combined job pends `Resources`, then starts on c1. So the GRES, not the license, is what the loop's QPU_OUT blocks.
- **0D:** a held combined qpu1 job with `ExcNodeList=c1`, then released, ran on c2 (its own node). A combined qpu0 job excluded from c1 (its only node) pends `ReqNodeNotAvail` indefinitely.
- **0E:** with the plugin off (`resources.noplugin.yaml`) and qpu0 paused by the feed, the qpu0 license stays `Free=1`, and a license-only qpu0 job started. Without the plugin, a license doesn't block anything during a recal.

**How predictive-pinned pins a job, and why this way.**
- **Request:** each QPU/hybrid job asks for `--gres=qpu:1 --licenses=qpu<k>:1`, submitted held. `k` is the same round-robin in manifest order that hres and reservations use (`gen.py --qpu-request gres+license`, logged as `qpu_license` in `submitted.log`). The manifest is unchanged.
- **The license pins.** HRES runs without the plugin (`resources.noplugin.yaml`, as for reservations), so `qpu<k>` only says "this job can run only on qpu<k>'s node" (0A, 0E).
- **The GRES keeps predictive's mechanism.** The loop takes a QPU out with `Gres=qpu:0` and the gate releases held jobs with `ExcNodeList`, exactly as for predictive (0C).
- **The gate change:** `predictive.py` reads each pending job's licenses (`squeue %W`) and keeps only the job's own node in its fitting set. Without this, the gate could exclude a job's only node and leave it pending forever (0D). predictive's rules are otherwise unchanged; for a GRES-only job `%W` is `(null)` and nothing changes.
- **Why not licenses alone:** the loop would have nothing to take out (0E), and plugin-driven license blocking would make it hres, not predictive.
- **Why not `-w <node>`:** that pins too, but differently from hres and reservations, which pin through the license. Using the same license keeps the request identical apart from the GRES.

**Forecast-error model (all parameters are assumptions).**
- **Shifted announced recals** (`--forecast-err-min N`, from [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5)): the feed publishes `next_recal.start` = true start + U(−N, +N) feed min; the recal happens at the true start. Here N = 60.
- **Unannounced on-demand recals** (new, `--ondemand-per-day K`):
  - K per QPU per simulated day, kind `ondemand`, 40 feed min (`quick_recal_min`).
  - Start: seeded (stream `(seed, qpu, "ondemand", day)`), uniform over the free time between announced recals and maintenance, never overlapping them, ending within the day, at whole seconds.
  - While one runs the feed reports the QPU `paused`, like any recal, so reactive's and predictive's loops take it out. It is never published: `next_recal` skips it even while it runs, and `make_reservations.py` never reserves it. `forecast_log()` marks it `announced: false`.
  - Like the other recals, it resets the drift age (`last_calibrated`).
  - Here K = 1.
  - With K = 0 the feed's output is byte-identical to before (golden hashes unchanged; tests in `feed/test_calibration_feed.py`).
- **Scenarios:** E0 exact (N=0, K=0); E1 shifted only (N=60, K=0); E2 on-demand only (N=0, K=1); E3 both (N=60, K=1). Same seeds, workloads and announced schedule in each.
- **Policies:** reservations, predictive, predictive-pinned, reactive (reactive ignores the forecast, so it's the "no forecast" reference). (a) is also E0's predictive-pinned column; it wasn't run twice.

**Metrics:** as in `week5_combined.md`. The overlap vs the feed's true windows is split into on-demand recals, announced recals that came earlier than published, later than published, and at the published time. Trade ratios are reported against predictive and against predictive-pinned.

**Results (Slurm 26.11.0, 110 runs in the tables, 80 of them new; `results/pinned_forecast_table.md`, simulated).**
- **Runs:** all jobs completed in every run, and every manifest is byte-identical to `results/static/seed<N>/manifest.json`. 79 of the 80 new runs passed all of summarize.py's checks. E1 predictive seed 2 failed check 3 on all four full runs (see "What broke"); its values are kept and marked ‡ in the table.
- **Values:** medians across seeds 1–5 [per-seed values are in the table], in feed minutes. QPU and hybrid p95 are one job each (n ≤ 20).

*Table 1: exact forecast. static, reactive, hres, reservations and predictive are the week-5 runs; predictive-pinned is new.*

| Metric | static | reactive | hres | reservations | predictive | predictive-pinned |
|---|---|---|---|---|---|---|
| Recal-overlap jobs | 6 | 2 | 3 | 2 | 0 | 0 |
| Recal overlap ([PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric, poll-time windows) | 102.6 | 62.4 | 65.4 | 6.6 | 0 | 0 |
| Recal overlap vs the feed's true windows | 110.4 | 72.9 | 65.1 | 0 | 0 | 0 |
| QPU-only wait median | 0 | 0 | 1.2 | 25.8 | 1.8 | 24.9 |
| QPU-only wait p95 | 25.8 | 38.4 | 60 | 229.2 | 114 | 223.2 |
| Hybrid wait p95 | 8.4 | 13.8 | 78.6 | 183.6 | 124.8 | 186.6 |
| Classical wait p95 | 1.8 | 6 | 0.6 | 1.2 | 15.6 | 1.2 |
| Completion p95 | 117 | 117 | 118.2 | 216.6 | 169.8 | 224.4 |
| Trade vs predictive-pinned, median ratio | 11.5 (n=5) | 18.3 (n=5) | 15.1 (n=5) | 35.5 (n=1; on seeds 2–5 predictive-pinned waited less) | | |

*Table 2: forecast error. Parameters are assumptions; reservations / predictive / predictive-pinned / reactive.*

| Metric | E0 exact | E1 shifted ±60 | E2 on-demand | E3 both |
|---|---|---|---|---|
| Overlap vs the feed's true windows | 0.2 / 0 / 0 / 68.2 | 42.1 / 0 / 0 / 68.7 | 28.9 / 17.3 / 10.7 / 68.1 | 62 / 19.4 / 12 / 68 |
| … from on-demand recals | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 | 28.9 / 17.3 / 10.7 / 0 | 28.9 / 16.8 / 12 / 4.2 |
| … from recals EARLIER than published | – | 0 / 0 / 0 / 45.5 | – | 0 / 0 / 0 / 45.4 |
| … from recals LATER than published | – | 42.1 / 0 / 0 / 18.6 | – | 40 / 0 / 0 / 18.6 |
| Recal overlap ([PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric) | 7.2 / 0 / 0 / 60.6 | 46.8 / 0 / 0 / 61.8 | 36 / 12 / 6 / 61.2 | 70.2 / 13.8 / 6 / 61.2 |
| QPU-only wait median | 25.8 / 1.8 / 24.9 / 0 | 44.1 / 1.8 / 61.8 / 0 | 26.4 / 2.4 / 28.5 / 0.6 | 46.8 / 2.1 / 60.3 / 0 |
| QPU-only wait p95 | 229.2 / 115.8 / 223.2 / 31.8 | 241.2 / 114.6 / 224.4 / 32.4 | 229.2 / 115.2 / 223.2 / 34.3 | 231.6 / 114 / 220.2 / 34.3 |
| Hybrid wait p95 | 183.6 / 124.8 / 186.6 / 13.8 | 181.2 / 104.4 / 188.4 / 13.8 | 183 / 125.4 / 189 / 16.8 | 181.2 / 108.6 / 188.4 / 15 |
| Completion p95 | 223.8 / 171.6 / 224.4 / 117 | 219 / 149.4 / 245.4 / 117 | 216.6 / 166.2 / 228 / 117 | 225 / 150.6 / 241.2 / 117 |
| Trade vs predictive (reactive), median ratio | 6.5 (n=5) | 6.5 (n=5) | 4.7 (n=5) | 5.7 (n=5) |

E0's reservations and predictive are reruns with the E0 settings, so they differ slightly from Table 1 (e.g. reservations' true overlap 0.2 vs 0).

**Observations** (five seeds, simulated; the forecast-error parameters are assumptions, and none of this is a claim about real QPUs):
- **Pinning explains most of the predictive–reservations wait gap.**
  - With the same gate, pinning each job to one QPU raised predictive's QPU-only wait median from 1.8 to 24.9 (reservations 25.8), QPU-only p95 from 114 to 223.2 (229.2) and hybrid p95 from 124.8 to 186.6 (183.6). Recal overlap stayed 0.
  - Per seed, predictive-pinned's TOTAL QPU+hybrid wait (summed over all QPU and hybrid jobs) was 3–52 feed min *less* than week-5 reservations' on seeds 2–5, and 234 feed min more on seed 1.
  - Seed 1's +234 comes almost entirely from one job, `qpu-010` (60 s limit, submitted 61 s before the qpu0 full-recal reservation). It waited 0 in the week-5 reservations run and 218.4 in the E0 reservations rerun.
  - Against the E0 reservations rerun, predictive-pinned's total extra QPU+hybrid wait is −8.4, −4.8, +0.6, −17.9 and −45 feed min (seeds 1–5).
  - So in week 5, the gap between predictive and reservations was mostly the request type (either QPU vs one QPU), not reservations vs the gate.
  - Against static, reactive and hres, the trade ratio roughly doubles to triples when the pinned gate is the reference (11.5, 18.3, 15.1 vs 4.8, 6.1, 6.5).
- **The classical-wait pattern went away with pinning.** predictive-pinned's classical p95 is 1.2 (predictive 15.6). Classical jobs started by backfill (`SchedBackfill` in `sacct.txt`): 1, 0, 0, 0, 0 per seed, vs 5, 5, 4 on predictive seeds 1–3 in week 5. Why pinned jobs leave fewer classical jobs queued behind them wasn't checked.
- **Shifted recals (E1) hurt reservations; they barely touched the gate.**
  - Reservations' true overlap went from ~0 to 42.1. All of it is from recals that came **later** than published, and all of it is jobs that STARTED inside the true window after the reservation (placed at the published time) had ended.
  - Reservations' and predictive-pinned's QPU-only wait medians rose (25.8 → 44.1 and 24.9 → 61.8): a reservation or gate window placed early or late holds jobs while the QPU is actually free.
  - predictive and predictive-pinned stayed at 0 median overlap (predictive 5.8 and 1.9 on seeds 3 and 4, from recals that came earlier than published). That comes from two things reservations don't have: the live-status loop (QPU_OUT as soon as the feed reports `paused`, at the true start), and the gate holding jobs once the published start has passed.
  - So E1 compares reservations alone with forecast + live status. A fair comparison needs reservations plus live status. That's a follow-up; it was not run here.
- **Unannounced on-demand recals (E2) reach every forecast-based policy.**
  - Each E2 and E3 run has exactly 2 on-demand recals (one per QPU; assumption: 1 per QPU per simulated day).
  - Overlap with them: reservations 28.9, predictive 17.3, predictive-pinned 10.7 (median). Per seed it ranges from 0 to ~66, so the medians are noisy.
  - The predictive vs predictive-pinned difference is noise, not an effect of pinning: the E2 means are 17.4 vs 23.1 (the reverse order of the medians), and on seed 5 it's 0.1 vs 64.4.
  - Nothing can hold jobs ahead of a recal that's never announced. A job already running when it starts overlaps, whatever the policy. The loop only stops *new* jobs from starting once the feed reports `paused`.
  - Reactive's overlap was mostly from announced recals (68.1). It overlapped on-demand recals on 2 of 5 seeds (35.5 and 6.6; median 0). Why less often than the forecast-based policies wasn't checked.
- **E3 adds up:** reservations' overlap is about E1 + E2 (on-demand 28.9 + later-than-published 40 = 62). predictive and predictive-pinned stay at their E2 levels (19.4, 12), mostly from on-demand recals (predictive also 8.3 and 2.6 from early recals on seeds 3 and 4).
- **Forecast-based policies still overlap less than reactive in median** in every scenario (true overlap: reactive ~68 in all four, reservations ≤ 62, predictive ≤ 19.4). Not on every seed: on seed 5, E2 reservations (66.5) and predictive-pinned (64.4) overlapped more than reactive (45.2), and so did E3 reservations (78.5 vs 45.4). With 1 on-demand recal per QPU per day and ±60 min shifts (assumptions), predictive still trades 4.7–6.5 feed min of extra QPU+hybrid wait per feed min of overlap it saves vs reactive.

**What broke during the runs:**
1. **Check 2 never fired for predictive-pinned.** A pinned job whose QPU is out is held by the gate (`JobHeldUser`), or pends `ReqNodeNotAvail` (Step 0C). Slurm never says `Resources`, which is what check 2 looked for. `summarize.py` now counts a pinned job as "pending while QPU out" when it's pending, with any reason, while its own QPU is out (`pending_for_qpu_out`, tested). GRES-only jobs are checked as before.
2. **On-demand placement bugs, found while checking the feed option, before any run:** a window could start late enough to end after the day's end (and then overlap the next day's on-demand recal), and starts had sub-second parts that the forecast log rounded away. Fixed: windows must end within the day, starts are whole seconds.
3. **Container restarts:** the machine restarted four times during the runs (once during (a) seed 4, three times during the E1 runs). Docker and the cluster came back without a rebuild each time; the interrupted run was lost, and the runner resumed and re-ran it.
4. **E1 predictive seed 2 failed check 3 on all four full runs.** Check 3 needs at least one classical job seen running on a node while that node's QPU is out.
   - In all four runs: every job completed, checks 0–2 passed, the manifest was identical, and overlap was 0.
   - In all six QPU-out windows of that run, every classical job then running was on the other node.
   - Other runs see few such jobs too (1–6 per run), so this looks like chance with sparse, short classical jobs, not a broken loop.
   - Only one of the four runs is committed (`results/forecast_err_26.11/E1/predictive/seed2/`); the others were overwritten by the next attempt. It is kept, marked ‡ in the table, and its values are in the medians. The check was not changed.
   - Because it never passes check 3, `run_pinned_fe.sh` will re-run E1 predictive seed 2 on every invocation (twice, then report it as failed). Use `ITEMS` to skip it.
5. **E1 predictive seed 3 failed check 3 once** (same pattern), then passed on its second attempt; the passing run is the one in the table.

## 2026-12-03: Week 5, part 2: hres and reservations baselines on Slurm 26.11.0 (simulated)

**Goal:** two new baselines against predictive on the Slurm 26.11.0 cluster (`--env-file .env.26.11`), with the [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) sweep settings: feed seed 100+N, 36×, 10 s poll, exact forecast, RUN_MIN 30, seeds 1–5, same workload. Everything is **simulated**. Combined table: `results/week5_combined.md` (and `.csv`), built by `policy/week5_table.py`.

**Versions:**
- Slurm 26.11.0 (image `slurm-docker-cluster:26.11.0` from [PR #8](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/8)), MariaDB 12.3.4 with `innodb_snapshot_isolation=OFF`.
- Vendor plugin `qrmi_hres.lua` from `qrmi-community/slurm-hres-plugins` `72acb1d`, unmodified, through our `qrmi.lua` shim.

**Step 0: feed recal windows reach the plugin with no override.** Yes (`results/hres/step0_recal_26.11.0.log`).
- **The feed:** during every recal window, `/qpus/<id>/state` returns `status: "paused"` (`healthy: true`, 0 slots), which is the plugin's disable condition. So the shim needed no change, and the feed's default output is untouched.
- **Live check:** feed seed 101 at 36×, restarted 00:26:14Z. The plugin logged each change 11–14 s after the feed's window edge at three of the four edges (13 and 11 s at the two disables, 14 s at the qpu1 re-enable), and 2 s after it at the qpu0 re-enable:

| Event | Expected (wall) | Plugin |
|---|---|---|
| qpu0 full recal starts | 00:32:54Z | `00:33:07 qpu0 layer qpu0_c1: paused (full recalibration in progress (simulated)) -> disable_layer=true` |
| qpu1 full recal starts | 00:34:01Z | `00:34:12 qpu1 layer qpu1_c2: paused (...) -> disable_layer=true` |
| qpu0 full recal ends | 00:35:41Z | `00:35:43 qpu0 layer qpu0_c1: online (calibrated (simulated)) -> disable_layer=false` |
| qpu1 full recal ends | 00:36:47Z | `00:37:01 qpu1 layer qpu1_c2: online (...) -> disable_layer=false` |

**Step 1: static, reactive and predictive on 26.11.** Feasible (`results/slurm-26.11/gres_mechanics_26.11.0.log`).
- **Why it works:** on this cluster the QPU is both a GRES (`Gres=qpu:1` on the static nodes) and an HRES license. The three policies use the GRES, as on 26.05.2.
- **Checked on 26.11.0:**
  - `scontrol update NodeName=c1 Gres=qpu:0/1` works on static nodes.
  - A QPU job pends on `Resources` while c1's QPU is out, and starts on c1 once it's back.
  - `--hold`, then `ExcNodeList`, then release runs the job on the allowed node.
  - With every QPU out, a plain `--gres=qpu:1` submit is still rejected (`Requested node configuration is not available`), and a held one is accepted.
- **Reruns:** all three are rerun on 26.11.0 into `results/slurm-26.11/<policy>/seed<N>/`, so every baseline is on one Slurm version. The vendor plugin is loaded during those runs, but GRES jobs don't request its licenses.

**How hres and reservations request a QPU.**
- **No "either QPU":** HRES licenses on 26.11.0 can't be requested that way.
  - `sbatch -L "qpu0:1|qpu1:1"` and `--resources="qpu0:1|qpu1:1"` both fail with `Batch job submission failed: Invalid license specification`.
  - `-L qpu0:1,qpu1:1` is accepted, but it means both.
- **Assignment:** so `gen.py --qpu-request license` gives each QPU/hybrid job one license, round-robin in manifest order (`--licenses=qpu<k>:1`, logged as `qpu_license` in `submitted.log`). The manifest is unchanged.
- **Effect:** under static, reactive and predictive, Slurm puts a job on whichever QPU is free. This pinning alone can lengthen hres and reservations waits, independent of HRES or reservations.

**hres baseline.** The vendor plugin alone. `resources.yaml` defines `qpu0` (layer on c1) and `qpu1` (layer on c2), with `maintenance_cycle 10` and `user_credentials off`. The loop runs with `--observe-only`, only logging recal windows for the overlap metric, as static does.

**Step 3: license-only reservations** (`results/reservations/feasibility_26.11.0.log`, raw output). These work, but only with `Flags=LICENSE_ONLY`:
- `Licenses=qpu0:1` with no nodes: `Error creating the reservation: Invalid node name specified`.
- `NodeCnt=0`: `Error creating the reservation: Requested nodes are busy` ("Note, unless nodes are directly requested a reservation must exist in a single partition...").
- empty `Nodes=`: `Invalid node name specified`.
- `Flags=LICENSE_ONLY`: `Reservation created`, shown as `Nodes=(null) NodeCnt=0 ... Flags=ANY_NODES ... Licenses=qpu0:1`.
- **Does it gate starts? Yes.** With a `LICENSE_ONLY` reservation on `qpu0:1` from 00:30:23 to 00:32:23:
  - A job `-L qpu0:1 --time=05:00` submitted at 00:28:08 pended with `Reason=ReqNodeNotAvail,_May_be_reserved_for_other_job` and started at **00:32:28**, after the reservation.
  - A job `-L qpu0:1 --time=01:00` that ended before it ran at once.
  - A classical job `-w c1 --time=05:00` ran at 00:28:29, overlapping the reservation window: it was held only by the test jobs' default whole-node memory, not by the reservation.
- **Times:** `Duration=00:01:07` is rounded up to `00:02:00`, but `EndTime=` keeps seconds, so reservations use `StartTime` and `EndTime`.

**reservations baseline.**
- **Plugin off:** HRES runs without the plugin (`config/26.11/hres/resources.noplugin.yaml`, same resources and layers, no `plugin:`), so nothing reads the feed during the run. `run_baseline.sh` installs that file and runs `scontrol reconfigure`; every other 26.11 run reinstalls the plugin version.
- **Reservations from the schedule:** before the workload starts, `policy/make_reservations.py` turns every recal the feed publishes over the run's horizon into one `Flags=LICENSE_ONLY` reservation on that QPU's license.
  - The schedule comes from `forecast_log()`, the function the feed uses for `next_recal.start` (exact here); the feed itself only publishes one recal ahead.
  - Windows are mapped to wall time through the feed's clock, at second precision.
  - Every `scontrol` call and its output is logged in each run's `reservations.log`, and the reservations are deleted afterwards.
- **Not on nodes:** no node reservations were used.

**A measurement caveat found while testing reservations.**
- **What happened:** in a short test run, `qpu-005` started at 00:47:18, 4 s after its reservation and the feed's recal ended (00:47:14). It was still counted as 4 wall s (2.4 feed min) of recal overlap, because the sweep metric's window ends at the loop's next poll (`QPU_IN` logged at 00:47:22).
- **Why:** the [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric uses poll times, so a policy that frees a QPU exactly at the true end can be charged up to one poll (≤ 10 s wall, ≤ 6 feed min) of overlap that didn't happen on the feed.
- **What the table does:** it keeps the [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric for comparability, and adds a row measured against the feed's true windows.

**Build environment:** the images from [PR #8](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/8) were reused; nothing was rebuilt.

**Results (Slurm 26.11.0, all 25 runs; `results/week5_combined.md`, simulated).**
- **Runs:** every run passed its checks, all jobs completed, and every manifest is byte-identical to that seed's [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) sweep run.
- **Values:** median across seeds 1–5 [per-seed values are in the table], in feed minutes. QPU and hybrid p95 are one job each (n ≤ 20).

| Metric | static | reactive | hres | reservations | predictive |
|---|---|---|---|---|---|
| Recal-overlap jobs | 6 | 2 | 3 | 2 | 0 |
| Recal overlap ([PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric, poll-time windows) | 102.6 | 62.4 | 65.4 | 6.6 | 0 |
| Recal overlap vs the feed's true windows | 110.4 | 72.9 | 65.1 | 0 | 0 |
| QPU-only wait median | 0 | 0 | 1.2 | 25.8 | 1.8 |
| QPU-only wait p95 | 25.8 | 38.4 | 60 | 229.2 | 114 |
| Hybrid wait p95 | 8.4 | 13.8 | 78.6 | 183.6 | 124.8 |
| Classical wait p95 | 1.8 | 6 | 0.6 | 1.2 | 15.6 |
| Completion p95 | 117 | 117 | 118.2 | 216.6 | 169.8 |
| Trade vs predictive, median ratio | 4.8 (n=5) | 6.1 (n=5) | 6.5 (n=3; excludes seeds 2 and 4, where predictive waited less) | – (n=0) | |

*hres and reservations pin each QPU job to one QPU (26.11.0 rejects qpu0:1|qpu1:1); static/reactive/predictive use either QPU, so part of their wait gap may be request type, not mechanism.*

**Observations** (five seeds, simulated; not claims about real QPUs):
- **hres vs reactive.** The vendor plugin reacting to the feed gave about the same recal overlap as our reactive loop: median 65.4 vs 62.4 feed min, and per seed within 3 feed min except seed 3 (95.4 vs 106.8).
  - That's expected, since both disable a QPU once the feed says it isn't online, on a ~10 s cycle.
  - hres waits were longer (QPU-only p95 60 vs 38.4, hybrid p95 78.6 vs 13.8). These runs can't separate how much of that comes from HRES and how much from each job being pinned to one QPU by round-robin. There is no GRES-pinned control.
- **Reservations remove nearly all overlap with the true windows:** 0 on four seeds, 0.3 feed min (about 1 s, sacct resolution) on seed 1.
  - The [PR #5](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/5) metric still shows 0.6–7.2 feed min. That's the poll-time artifact: jobs that started within one poll after the reservation and the recal ended.
  - They had the longest waits of all five: QPU-only p95 229.2, hybrid p95 183.6, completion p95 216.6. Again, pinning and reservation blocking can't be separated here.
- **Trade vs predictive.**
  - Against static and reactive, predictive adds 2–13× as many QPU+hybrid wait minutes as the recal minutes it saves (per seed).
  - Against hres: on seeds 2 and 4 predictive had *less* total QPU+hybrid wait and less overlap; on seeds 1, 3 and 5 the ratio is 11, 1.5 and 6.5.
  - Against reservations: predictive waited less on every seed (470–1305 feed min less in total). Neither had real overlap, so no ratio is defined.
  - Predictive gets the GRES (any free QPU), while reservations and hres are pinned, so this comparison also mixes in the request type.
- **Classical wait p95 was highest under predictive** (median 15.6 vs 0.6–6). This PR's runs show the same backfill pattern as on 26.05.2 (DEVLOG 2026-11-22), from `sacct.txt` Flags and `queue.log`:
  - **Predictive seeds 1–3** (classical p95 16.8, 15.6, 16.2): 5, 5 and 4 classical jobs were started by the backfill scheduler (`SchedBackfill`), and 6, 4 and 4 classical jobs were seen pending with reason `Priority`.
  - **Predictive seeds 4–5** (p95 1.2 and 1.8): no backfill starts and no `Priority` waits.
  - **Static and reactive:** 0–5 classical backfill starts per seed; their highest classical p95 (14.4, seed 2) also came with backfill starts.
  - **hres and reservations:** 1 and 0 backfill starts in total.
  - So classical jobs that queue behind pending higher-priority QPU jobs start through backfill, and wait longer. Why predictive produces more of those waits wasn't checked further.
- **26.11.0 vs 26.05.2, same workloads and feed** (medians, 26.11.0 → 26.05.2):
  - Recal overlap: static 102.6 → 116.4, reactive 62.4 → 67.2, predictive 0 → 0.
  - QPU-only p95: static 25.8 → 24.6, reactive 38.4 → 31.2, predictive 114 → 121.8.
  - Hybrid p95: static 8.4 → 9, reactive 13.8 → 17.4, predictive 124.8 → 130.8.
  - Classical p95: static 1.8 → 1.8, reactive 6 → 1.8, predictive 15.6 → 10.8.
  - Jobs land on different nodes between the versions (static seed 1: `hybrid-012` ran on c1 on 26.11.0, on c2 on 26.05.2), probably because 26.11 uses static nodes and 26.05.2 dynamic ones. So different jobs run into each recal. Not checked further.

**What broke during the runs:**
1. **A static node set INVAL by the reactive loop.**
   - Near the end of reactive seed 2 (10:11:38Z), c1's slurmd re-registered while the loop had set `Gres=qpu:0` and job 773 still held the GRES:
     ```
     _node_config_validate: gres/qpu: Count changed on node c1 (1 != 0)
     error: Setting node c1 state to INVAL with reason:gres/qpu count changed and jobs are using them (1 != 0)
     drain_nodes: node c1 state set to DRAIN
     error: _slurm_rpc_node_registration node=c1: Invalid argument
     ```
   - All of seed 2's jobs had already started and completed, so its results stand.
   - But the next run's preflight then failed: `State=RESUME` gave `slurm_update error: Invalid node state transition`, and both attempts of reactive seed 3 failed with `c1 inval gres/qpu count changed and jobs are using them (1 != 0)`.
   - Recovery: `Gres=qpu:1`, then restart the worker, then `State=RESUME`. The preflight now does that, and the runner was restarted.
   - It happened once across the 10 runs whose loop sets `Gres=qpu:0` (5 reactive, 5 predictive), and never on 26.05.2's dynamic nodes.
2. **Container restart.** The machine restarted at ~10:35Z during reactive seed 3, and that run was lost.
   - Docker and the cluster came back without a rebuild.
   - No stale RUNNING or PENDING jobs were left in accounting, and job IDs continued (801+).
   - The runner resumed and re-ran seed 3.

## 2026-12-02: Slurm 26.11.0 + the vendor HRES plugin, driven by the feed (simulated)

**Goal:** a separate Slurm 26.11.0 cluster where the vendor HRES plugin holds a QPU job while our feed marks that QPU down. This is a smoke test, not results. Everything is **simulated**: the QPUs are the feed's, and no QRMI backend or real QPU is involved. The 26.05.2 default is unchanged. Setup: `cluster/README.md`, section "Slurm 26.11 + HRES".

**Versions and sources:**
- **Slurm 26.11.0:** release tarball `slurm-26.11.0.tar.bz2` from download.schedmd.com, sha256 `24673268f18ef653a2869d491bbb25c7d883c7ea796933706e745aa883aab033`. It builds the `hres_lua.so` plugin, linked against Lua 5.4 (`lua-5.4.4-4.el9`).
- **Default cluster:** Slurm 26.05.2, as before.
- **MariaDB 12.3.4:** image `mariadb:12`, digest `sha256:627879448e58…`. 26.11 needs MariaDB ≥ 10.2.7, so the version didn't need a bump. A setting did (below).
- **HRES plugin:**
  - `qrmi_hres.lua` isn't in the QRMI repo: `qiskit-community/qrmi` (`3c65a4d`) and `qiskit-community/spank-plugins` (`c5ec9e8`) have no HRES file on any branch.
  - It's in `qrmi-community/slurm-hres-plugins`, at `containers/qrmi_hres.lua`: repo HEAD `72acb1d`; the file last changed in `4786a00` ("Use job.end_time and job.user_name from Slurm 26.11 HRES callbacks"). Vendored **unmodified** in `cluster/config/26.11/hres/` (sha256 `ed5df5d0…`, Apache-2.0).
- **Version the plugin targets:**
  - Its README says "Slurm 26-11-0-1 or later (HRES with hres/lua), QRMI 0.26.4 or later, Lua 5.4", and its `containers/.env` builds Slurm from git tag `slurm-26-11-0-1`. That is 26.11.0 GA; it does **not** pin 26.11.0rc2.
  - Its install docs also say "Slurm master (26.11)".
  - Tested here on the 26.11.0 GA tarball.

**Separate cluster:**
- **Fresh state:** `cluster/.env.26.11` sets `SLURM_VERSION=26.11.0` and compose project `qpu2611`. So 26.11 gets its own image tag and fresh volumes (`qpu2611_*`); slurmdbd 26.11 started on an empty database and created its tables. The 26.05.2 volumes (`qpu_*`) are never touched.
- **One cluster at a time:** container names are fixed.
- **What the image adds:** the Dockerfile installs the HRES files only for 26.11.x builds. The 26.05.2 build logs "No HRES files for 26.05".

**Shim:**
- **What it replaces:** the plugin reaches a backend only through `require("qrmi")`, normally a C binding over the Rust `libqrmi`.
- **What it is:** `qrmi.lua`, a pure-Lua module with the same name, installed at `/usr/share/lua/5.4/qrmi.lua`. It implements only the calls the plugin makes: `load_config`/`resource_def`, `new_from_config`, `status`, `acquire`, `release`, `detach` and `free`.
- **How it reads state:**
  - `status()` reads `GET http://feed:8787/qpus/<id>/state`, which already has QRMI's `ResourceStatus` fields.
  - Resource definitions are QRMI-format `qrmi_config.json` entries of type `qpu-aware-feed`.
  - HTTP and JSON go through `python3 -I`, since Lua has neither.
- **Tokens:** `acquire()` returns a label, because there's nothing to reserve.
- **No QRMI build:** no Rust build is needed.
- **Feed override:** the feed gained a test-only `PUT`/`DELETE /qpus/<id>/override`, to mark a QPU down on demand. Without an override, its output is byte-identical to before (34,560 states checked against `main`).

**Smoke test** (`cluster/hres_smoke.sh`, log `results/hres/smoke_26.11.0.log`; wall-clock UTC, final run 2026-12-02):

| Time | Event |
|---|---|
| 23:47:42 | qpu0 online. Job 1 `--resources=qpu0:1` submitted, RUNNING on c1 at once; COMPLETED 23:47:58 |
| 23:47:59 | feed override: qpu0 `paused` |
| 23:48:02 | plugin: `qpu0 layer qpu0_c1: paused (recalibration (smoke test, simulated)) -> disable_layer=true`; `scontrol show license qpu0` shows `DisableLayer=true` |
| 23:48:02–03 | job 2 `--resources=qpu0:1` submitted; job 3 classical `-w c1` submitted |
| 23:48:05 | job 3 (classical, c1) RUNNING; COMPLETED 23:48:10 |
| 23:48:28 | job 2 still `PENDING`, `Reason=HRESDisabled` |
| 23:48:28 | override cleared |
| 23:48:41 | plugin: `online (calibrated (simulated)) -> disable_layer=false` |
| 23:48:57 | job 2 RUNNING on c1 (`LicensesAlloc=qpu0(qpu0_c1*1):1`); COMPLETED 23:49:07 |

- **Three runs:** two earlier runs (23:11 and 23:12) gave the same sequence.
- **Restart delay:** a pending job started 1–2 s after the layer was re-enabled in those runs, and 16 s in the final run.

**What broke, or needed changing:**
1. **Dynamic nodes are fatal with HRES.**
   - slurmctld exited at start: `fatal: _foreach_license_set_hres: HRES=qpu0 layer=qpu0_c1 can't set node_bitmap for nodes=c1`. Layers are resolved when slurmctld starts, before dynamic (`slurmd -Z`) nodes register.
   - Fix: the 26.11 `slurm.conf` declares `NodeName=c1`/`c2` with `NodeAddr=qpu2611-cpu-worker-N`. The worker entrypoint starts `slurmd -N c<N>` when its name is in `slurm.conf`; 26.05.2 has no `NodeName` lines and still registers dynamically.
   - Side effect: slurmctld logs `_set_node_addrs: failure on qpu2611-cpu-worker-N` at start, because the workers don't exist until slurmctld is healthy. It recovered once they started.
2. **`innodb_snapshot_isolation`.**
   - slurmdbd 26.11.0 logged: `error: innodb_snapshot_isolation is enabled, which is not supported by Slurm and will cause slurmdbd to fatal when a write conflicts with a concurrent transaction. Set innodb_snapshot_isolation=OFF.` MariaDB 12.3.4 reported it as 1.
   - The mysql service now takes `MARIADB_INNODB_SNAPSHOT_ISOLATION`: default `ON` (MariaDB's own default, so 26.05.2 is unchanged), `OFF` in `.env.26.11`. After that, slurmdbd logged `innodb_snapshot_isolation: 0` and no error. slurmdbd 26.05.2 doesn't log this check.
3. **No `scontrol show hres` in 26.11.0** ("invalid entity:hres for keyword:show"). HRES resources and layers show in `scontrol show license`.
4. **YAML booleans.** slurmctld logs debug-level warnings that `disable_hres`/`disable_layer: false` were read as strings. The plugin's own `resources.yaml.example` writes them the same way, and they had no visible effect.
5. **Job IDs restart.** After the 26.11 containers were recreated, job IDs restarted at 1, because `StateSaveLocation` isn't on a volume, while the accounting database kept the earlier jobs. `sacct -j 1,2,3` shows the latest of each; `--duplicates` shows both.
6. **Build environment (specific to the machine that built it, no repo change).**
   - Docker builds failed in `dnf` with `SSL certificate problem: self-signed certificate in certificate chain`, because the host re-signs outbound TLS from build containers with a CA they don't trust. Pulls from Docker Hub also hit `429 Too Many Requests`.
   - Workaround: pull the same base images (same digests) from a Docker Hub mirror, and add the host's CA to the two build bases as local-only images under the upstream tags.
   - On a host without TLS interception or registry limits, none of this is needed. The repo's Dockerfile is unchanged.
7. **Not set up:** the plugin's `TaskProlog` (QRMI variables for jobs) and per-user credentials (`user_credentials: off`).

**The 26.05.2 default, after these changes** (same machine, unchanged commands):
- `cluster/verify_qpu.sh`: PASS.
- `jobs/verify_aer.sh`: PASS.
- `policy/repro_rehold.sh`: PASS.
- `policy/repro_badconstraints.sh`: PASS.
- `make baseline-reactive SEED=1`: PASS, all four checks. Its output went to a scratch dir, not `results/`.
- Unit tests: feed 27, workload 6, policy 25, OK.

**Not done:** running the policies or a sweep on 26.11, and comparing HRES with the reactive loop. This entry only shows the plugin holding and releasing a job on the feed's state.

## 2026-11-23: Forecast error at N = 120, seeds 1–5, + fresh N = 0 control (simulated)

**Setup:**
- **Runs:** predictive with the feed's `FORECAST_ERR_MIN`, workload seed s, feed seed 100+s, RUN_MIN 30, 36×. Run unattended with `policy/run_forecast_err.sh`, which committed and pushed each run as it finished.
  - A fresh N = 0 control on seed 1: `results/forecast_err/N0/seed1/`.
  - N = 120 on seeds 1–5: `results/forecast_err/N120/seed<s>/`.
- **Checks:** all six runs passed, and all jobs completed. Each job manifest is byte-identical to that seed's sweep runs (checked per run; md5s in `runs.log`).
- **Table:** `results/forecast_err/table.md`. Drift, the recal schedule and job times are assumed.

**N = 120, per seed** (feed min). Waits are p95 for this run, with the seed's predictive N = 0 sweep run in brackets. Recals = in the run / early / early by more than the cushion. A negative actual margin means a job was still running when the recal began (overlap). Trade is vs reactive: saved / extra QPU+hybrid wait / ratio.

| Seed | Overlap jobs / min | From early recals | From late recals | Reactive overlap | Recals | Largest early offset | Smallest actual margin | Cushion | QPU-only p95 | Hybrid p95 | Classical p95 | Gate held / releases / re-holds | Trade vs reactive |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 / 0 | 0 / 0 | 0 / 0 | 69 | 4 / 2 / 1 | 36.83 | 9.3 | 29.4 | 123.6 (121.8) | 156.6 (156) | 14.4 (13.2) | 6 / 32 / 0 | 69 / 822.6 / 11.9 |
| 2 | 0 / 0 | 0 / 0 | 0 / 0 | 67.2 | 6 / 4 / 3 | 94.33 | 3.6 | 31.8 | 156 (77.4) | 159 (67.2) | 12 (10.8) | 4 / 20 / 1 | 67.2 / 801 / 11.9 |
| 3 | 2 / 37.8 | 2 / 37.8 | 0 / 0 | 65.4 | 6 / 4 / 2 | 118.63 | -36 | 32.4 | 133.2 (141.6) | 117 (161.4) | 16.2 (10.8) | 3 / 24 / 0 | 27.6 / 772.8 / 28 |
| 4 | 0 / 0 | 0 / 0 | 0 / 0 | 21 | 6 / 3 / 2 | 111.37 | 5.8 | 30.6 | 15.6 (33) | 23.4 (23.4) | 1.8 (1.8) | 2 / 27 / 0 | 21 / 91.2 / 4.3 |
| 5 | 0 / 0 | 0 / 0 | 0 / 0 | 96.6 | 6 / 4 / 3 | 75.3 | 13.2 | 31.2 | 70.2 (175.8) | 130.2 (130.8) | 5.4 (1.8) | 2 / 21 / 0 | 96.6 / 246.6 / 2.6 |

**Seed 1, three runs** (QPU-only / hybrid / classical wait p95, feed min; the sweep run is from an earlier session, the other two from this one):
- N = 0 sweep run: 121.8 / 156 / 13.2.
- Fresh N = 0 control: 121.2 / 150.6 / 20.4.
- N = 120: 123.6 / 156.6 / 14.4.

**What these runs show** (observations, five seeds at one N):
- **Overlap at N = 120.**
  - Overlap occurred in 1 of 5 seeds: seed 3, 2 jobs, 37.8 feed min. Reactive had 65.4 on that seed.
  - Both of seed 3's jobs (`qpu-014`, `qpu-036`, on c2) were already running when a recal came earlier than published, by +102.23 and +118.63 feed min. Neither started inside a recal window.
  - Recals that came later than published caused no overlap in any seed.
- **The cushion is necessary, not sufficient.**
  - 11 in-run recals came early by more than the run's worst-case cushion (29.4–32.4 feed min). Only 2 of them (both seed 3) caused overlap.
  - In the others, no QPU/hybrid job was running close enough to the true start. Example: seed 2's qpu1 recal, 94 feed min early, came 224 feed min after the last QPU/hybrid job on c2 ended.
  - Near misses: smallest actual margins of 3.6 (seed 2), 5.8 (seed 4) and 9.3 feed min (seed 1).
- **Waits move both ways vs the sweep's N = 0 runs.**
  - QPU-only p95 was higher at N = 120 in seed 2 (156 vs 77.4) and lower in seeds 3–5.
  - Hybrid p95 was higher in seed 2 (159 vs 67.2) and lower in seed 3 (117 vs 161.4).
  - Seed 2 had two recals published 50 and 105 feed min before they began, which makes the gate hold jobs longer. That's consistent with its higher waits, but not separated from other causes.
- **Trade vs reactive ranged from 2.6 to 28** across seeds at N = 120. Seed 3's 28 is because its saved overlap fell to 27.6.
- **Session and run-to-run variation (classical waits).**
  - The fresh N = 0 control's classical p95 is 20.4 feed min, and `classical-039` / `-040` waited 45 / 34 wall s. That's close to the N = 15–60 runs (21–22.2; 47–49 / 35–37 s), not to the sweep's N = 0 run (13.2; 16 / 4 s). So the earlier N = 0 vs N > 0 difference can't be put down to N.
  - In this same session, with the same manifest, N = 120 seed 1 had classical p95 14.4, and those two jobs waited 17 / 6 s.
  - So these two jobs' waits differ by about 30 s between runs, and from these runs neither N nor session alone accounts for it.
  - Wait and trade comparisons between N = 120 and the sweep's N = 0 runs mix N with session for seeds 2–5. Only seed 1 has a same-session N = 0 control.
- **Limits.** One N, five seeds, 4–6 recals per run. These are observations, not results.

## 2026-11-23: Forecast-error experiment (simulated, one seed)

**Why:** in the 5-seed sweep, the predictive policy read the exact recal start, so its 0 overlap held by construction. This asks what happens when the published start is wrong.

**Setup:**
- **Feed:** `--forecast-err-min N` (`FORECAST_ERR_MIN`) publishes `next_recal.start` = true start + u·N feed min.
  - u ~ U(−1, 1) is seeded per (feed seed, QPU, true start), so every N uses the same draws, scaled.
  - The recal itself (status `paused`, the logged QPU_OUT/QPU_IN) still happens at the true start.
  - N = 0 draws nothing. Its output is byte-identical to the previous feed across 17,280 checked states (6 seeds, 3 feed-days, every 3 min).
  - Every (true, published, offset) is in each run's `forecast.log`.
- **Runs:** predictive only, workload seed 1, feed seed 101, RUN_MIN 30, at N = 15, 30, 60, in `results/forecast_err/N<k>/seed1/`. All three passed their checks, and 55/55 jobs completed in each.
- **Baselines:** the committed static, reactive and predictive (N = 0) seed-1 runs. Static and reactive don't read `next_recal`, so they're unaffected by N. The job manifest is byte-identical across all six.
- **Table:** `results/forecast_err/table.md`, built by `policy/forecast_table.py`.

| Metric | static | reactive | predictive N=0 | predictive N=15 | predictive N=30 | predictive N=60 |
|---|---|---|---|---|---|---|
| Forecast error N (feed min) | – | – | 0 | 15 | 30 | 60 |
| Largest early offset in the run (feed min) | – | – | 0 | 4.6 | 9.2 | 18.42 |
| Smallest gate cushion: limit − actual run + poll (feed min) | – | – | 30 | 29.4 | 29.4 | 29.4 |
| Recal-overlap jobs | 6 | 2 | 0 | 0 | 0 | 0 |
| Recal overlap (feed min) | 116.4 | 69 | 0 | 0 | 0 | 0 |
| … from recals earlier than published: jobs | – | – | 0 | 0 | 0 | 0 |
| … from recals earlier than published: feed min | – | – | 0 | 0 | 0 | 0 |
| … from recals later than published: jobs | – | – | 0 | 0 | 0 | 0 |
| … from recals later than published: feed min | – | – | 0 | 0 | 0 | 0 |
| QPU-only wait p95 (feed min) | 16.2 | 81 | 121.8 | 120.6 | 124.2 | 123.6 |
| Hybrid wait p95 (feed min) | 1.2 | 6 | 156 | 150.6 | 156.6 | 156.6 |
| Classical wait p95 (feed min) | 1.2 | 1.2 | 13.2 | 21 | 21.6 | 22.2 |
| Completion p95 (feed min) | 79.2 | 111.6 | 172.8 | 175.8 | 175.2 | 175.8 |
| Jobs completed / total | 55/55 | 55/55 | 55/55 | 55/55 | 55/55 | 55/55 |
| Gate: jobs kept held at least once | – | – | 7 | 7 | 7 | 7 |
| Gate: releases | – | – | 32 | 32 | 32 | 32 |
| Gate: re-holds | – | – | 0 | 0 | 0 | 0 |
| Gate: ExcNodeList updates | – | – | 7 | 6 | 7 | 7 |

**Per-recal offsets** (published − true, feed min; > 0 = the recal came earlier than published). There were four recals in the run's feed time:

| Recal | N = 15 | N = 30 | N = 60 |
|---|---|---|---|
| qpu0 full | +0.83 | +1.67 | +3.33 |
| qpu1 full | −0.42 | −0.85 | −1.7 |
| qpu0 quick | −2.88 | −5.77 | −11.53 |
| qpu1 quick | +4.6 | +9.2 | +18.42 |

**Early/late split:** 0 overlap from recals that came earlier than published, and 0 from recals that came later, at every N.

**What one seed shows:**
- **Why there was no overlap.** The gate starts a QPU job only if start + Slurm limit + one poll ≤ published start. An early recal can therefore reach a job only if offset > (limit − actual run time) + poll.
  - The smallest such cushion in these runs was 29.4 feed min (a ~21 s job with a 60 s limit, plus the 6-feed-min poll). The largest early offset was 18.42 feed min.
  - The cushion condition is **necessary, not sufficient**: it's a worst-case bound for a job started at the last moment the gate allows.
  - The **actual** smallest margin was larger: true start of the next recal on the job's node − job end, over QPU/hybrid jobs.
    - N = 0 (sweep): 66.8 feed min.
    - N = 15: 50.2 (`hybrid-008` on c1).
    - N = 30: 67.8 (`qpu-011` on c2).
    - N = 60: 67.8 (`qpu-011` on c2).
  - Job times are converted to feed time via each run's `queue.log`, at sacct's 1 s (= 0.6 feed min) resolution. The row is in `results/forecast_err/table.md`.
- **The slack comes from the time-limit rule.** `limit = ceil(1.5·hold) + 30 s`, rounded up to whole minutes by Slurm. This experiment shows that slack absorbing forecast errors up to 18 feed min. It doesn't show how predictive behaves when an early offset exceeds the cushion.
  - With N = 60, a draw beyond ~0.49 would be needed. Seed 1's four in-run draws are 0.06, −0.03, −0.19 and 0.31.
  - **These draws were small by chance.** `forecast.log` has two recals just after the run's feed end (~18:12–18:15):
    - qpu0 quick at 18:26:55, u = 0.219.
    - qpu1 quick at 19:03:14, u = 0.914: +54.85 feed min at N = 60.
  - A slightly longer run would have included a large early offset.
- **Waits.** Late recals (offset < 0) can only make the gate hold jobs longer. QPU-only and hybrid p95 stayed within 6 feed min of N = 0 (120.6–124.2 vs 121.8; 150.6–156.6 vs 156). Gate counts were the same at every N (7 kept held, 32 releases, 0 re-holds).
- **Classical p95** was 21–22.2 feed min at N = 15–60, vs 13.2 at N = 0. Classical n = 23, so p95 is the second-largest wait.
  - The same jobs drive it in all three N > 0 runs: `classical-039` waited 47–49 wall s and `classical-040` 35–37 wall s. At N = 0, they waited 16 s and 4 s.
  - **This mixes N with session.** The N = 0 run is from the sweep (started 2026-11-23 00:22Z). The N > 0 runs came from a later session, after a container reboot (16:36–17:38Z).
  - So the difference can't be attributed to N from these runs. A fresh N = 0 control in the same session as new N > 0 runs is the comparison that separates them.
- **Limits.** This is one seed with four recals. These are observations, not results. Testing offsets beyond the cushion would need more seeds, larger N, or shorter time limits.

## 2026-11-23: 5-seed sweep (simulated)

`make sweep SEEDS="1 2 3 4 5"` on the x86_64 Docker cluster (Slurm 26.05.2). QPUs are GRES counters, and the feed is simulated at 36× (1 wall s = 0.6 feed min). Drift, the recal schedule and job times are assumed.
- **Settings:** for seed N, all three policies use workload seed N and feed seed 100+N, with a byte-identical job manifest. `RUN_MIN=30`.
- **Runs:** seed 1 is the smoke run (skipped as already passed). The 12 new runs all passed their checks on the first attempt, and all jobs completed in all 15 runs.
- **Tables:** `results/sweep_table.md` and `results/sweep_summary.csv`. Values are median across seeds [min–max], in feed minutes.

| Metric | static | reactive | predictive |
|---|---|---|---|
| Recal-overlap jobs | 6 [3–8] | 2 [1–3] | 0 [0–0] |
| Recal overlap (feed min) | 116.4 [75–185.4] | 67.2 [21–96.6] | 0 [0–0] |
| QPU-only wait median | 0 [0–0.3] | 0 [0–10.2] | 2.4 [1.5–30.6] |
| QPU-only wait p95 | 24.6 [1.8–32.4] | 31.2 [3–81] | 121.8 [33–175.8] |
| Hybrid wait p95 | 9 [1.2–46.2] | 17.4 [1.2–46.2] | 130.8 [23.4–161.4] |
| Classical wait p95 | 1.8 [0.6–12] | 1.8 [0.6–14.4] | 10.8 [1.8–13.2] |
| Completion p95 | 117 [79.2–144.6] | 117 [82.2–144.6] | 172.8 [118.2–223.8] |
| Gate: jobs kept held at least once | – | – | 6 [2–7] |
| Gate: re-holds | – | – | 0 [0–1] |

**Recal overlap per seed** (feed min, static → reactive → predictive):

| Seed | static | reactive | predictive |
|---|---|---|---|
| 1 | 116.4 | 69 | 0 |
| 2 | 91.8 | 67.2 | 0 |
| 3 | 185.4 | 65.4 | 0 |
| 4 | 75 | 21 | 0 |
| 5 | 127.8 | 96.6 | 0 |

- Reactive's remaining overlap is jobs already running when a recal began.
- **Predictive's 0 is by construction.** The feed applies its recal jitter (±15 min full, ±20 min quick) when it builds each recal window, and `next_recal.start` publishes that window's own start (`feed/calibration_feed.py`, `_day_windows` and `qpu_state`). So the predictive policy reads the exact time each recal begins, and its 0 recal overlap holds by construction. It says nothing about how the rule does when the forecast is wrong.
- In no predictive run did a QPU/hybrid job's start + Slurm time limit cross the next logged `QPU_OUT` on its node. The smallest margin was 17 wall s (seed 5). That's checked against the logged poll times, the same windows the overlap metric uses.

**p95 is one job.** p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum. Per seed, QPU-only n = 12–19 and hybrid n = 5–13.

**Cost varies a lot by seed.** Predictive vs reactive p95, per seed:

| Seed | QPU-only | hybrid |
|---|---|---|
| 1 | 1.5× | 26× |
| 2 | 2.5× | 1.6× |
| 3 | 3.2× | 3.5× |
| 4 | 11× | 1.3× |
| 5 | 5.9× | 109× |

- So QPU-only is 1.5–11× and hybrid 1.3–109×. The 109× is seed 5, where hybrid n = 5 and reactive's hybrid p95 is 1.2 feed min.
- The ratio of the medians across seeds is about 3.9× (QPU-only) and 7.5× (hybrid). The per-seed spread is the better description.

**Re-holds in real runs.** Two gate re-holds, both released again and COMPLETED. Gate events for each: `gate_release gate_rehold gate_release`.
- Seed 2: `hybrid-019`, on c1.
- Seed 3: `qpu-036`, on c1.

**The seed-1 classical-wait explanation doesn't generalize.** In seed 1, predictive's higher classical p95 came with more backfill starts (7 vs 1 static, 0 reactive). Across seeds it isn't specific to predictive. Static seed 3 also had classical p95 = 12 feed min, with 6 classical jobs started by backfill, against 2 reactive and 4 predictive. Classical backfill starts per run, seeds 2–5:
- static: 2 / 6 / 1 / 0
- reactive: 2 / 2 / 0 / 1
- predictive: 3 / 4 / 0 / 2

These counts are from the new `Flags` column in `sacct.txt`; seed 1's file predates it. So classical waits of this size happen under any policy when QPU/hybrid jobs pile up ahead of classical ones. That predictive raises them is not established by these five seeds.

**Not comparable across policies:**
- Submit rejections, because held submits are accepted while every QPU is out.
- Overlap windows start at the loop's poll times (every 10 s), the same for every policy.

## 2026-11-22: Predictive (recal-timing) policy + 3-policy sweep runner

Everything here is **simulated**: the QPUs are Slurm GRES counters, the jobs run on Aer (CPU), and recal windows come from the simulated feed. The claim being tested is narrow: what does seeing a recal *before* it starts buy you? Slurm 26.11 HRES and the reactive loop from 2026-11-18 only act once a recal has started.

**Per-job time limits.** Every job used to get `--time=00:10:00`, far longer than any hold (max 240 s), and a rule based on time limits would have blocked almost everything. `gen.py` now sets `limit_s = ceil(hold_s × 1.5) + 30` as `--time=MM:SS`. **Slurm rounds limits up to whole minutes:** `--time=01:45` became `TimeLimit=00:02:00` on 26.05.2. So the manifest also records `slurm_limit_s`, and the predictive rule uses the limit Slurm enforces (read from `squeue %l`), not the requested one. A test checks that `hold_s < limit_s ≤ slurm_limit_s`. The same manifest is used for all three policies.

**The rule** (`policy/predictive.py`, pure function `fits()`): a QPU job may start on a QPU only if that QPU is online (with `healthy` not false) and, in feed time, `now + limit + one poll interval ≤ next_recal.start`. Wall time is converted to feed time with `feed_speed` from `run_config.json`, so at 36× a 2-minute limit is 72 feed minutes and the 10 s poll adds 6. Unit tests cover: fits, doesn't fit, the exact boundary, a recal already running, two QPUs with one fitting, and none or both fitting.

**Exact forecast.** The feed applies its recal jitter (±15 min full, ±20 min quick) when it builds each recal window, and `next_recal.start` publishes that window's own start (`feed/calibration_feed.py`, `_day_windows` and `qpu_state`). So the predictive policy reads the exact time each recal begins, and its 0 recal overlap holds by construction. It says nothing about how the rule does when the forecast is wrong.

**Mechanism on 26.05.2** (no HRES):
- QPU jobs are submitted held (`gen.py --hold-qpu`).
- About every second, the gate computes which QPUs fit each pending QPU job. If some fit, it sets `scontrol update ExcNodeList=<nodes that don't fit>` and releases the job. If none fit, the job stays held. A released job that stops fitting is held again with `scontrol uhold`, and a changed fitting set updates `ExcNodeList`. This per-job table (held/released × fits/none/changed) is the pure function `decide()`, with unit tests.
- **Hold reasons:** the gate runs as root, and as root `scontrol hold` is an *admin* hold. Checked live on 26.05.2: `scontrol hold` → `JobHeldAdmin`, `scontrol uhold` → `JobHeldUser`, `sbatch --hold` → `JobHeldUser`. The first version re-held with `scontrol hold` but only treated `JobHeldUser` as held. So a re-held job would have looked "released" forever and never been released (from reading the code; it never happened, because no re-hold fired in the smoke run). Now re-holds use `uhold`, and both reasons count as held.
- **`fits()` edge cases (unit tests):** a `next_recal.start` already in the past doesn't fit; `status: online` with `healthy: false` doesn't fit, matching `reactive.py`'s rule; a QPU with no state yet doesn't fit.
- The feed is still polled every 10 s. Between polls, feed time is extrapolated from the last poll at `feed_speed`, so held jobs aren't kept waiting for the next poll.
- Every hold, release and exclude is logged to `transitions.log` with the job, its limit, and the time to each QPU's next recal (feed min).
- Checked live against a stub feed. A job that fit only on c1 got `ExcNodeList=c2` and ran on c1. With both QPUs near a recal, a job stayed held until qpu1's recal moved out, then ran on c2.
- **Re-hold, live** (`policy/repro_rehold.sh`, stub feed, 2026-11-23):
  - Blockers held both QPUs, and job 355 (2-min limit = 72 feed min) was released and pended on `Resources`.
  - The stub then moved both recals to 30 feed min out. The gate logged `gate_rehold`, and the job went to `JobHeldUser` within ~1 s.
  - With qpu1's recal moved back to 600 min, it was released with `ExcNodeList=c1` and COMPLETED on c2.
  - Gate events for the job: `gate_release gate_rehold gate_release`. PASS.

**How this differs from an HRES prerun gate:** HRES evaluates a job in `hres_controller_job_prerun`, just before it would start, with `job.end_time = start + time limit`, and can say "not now" for that one scheduling attempt. Here the decision is made from outside the scheduler, ahead of time: there's up to ~1 s of gate lag, and a decision can be stale by the time Slurm picks the job. The comparison itself is the same, so it maps onto an HRES prerun gate later.

**A held submit is accepted while every QPU is out.** `sbatch --hold --gres=qpu:1` succeeded with `qpu:0` on both nodes, where the same submit without `--hold` is rejected ("Requested node configuration is not available", 2026-11-18). Released after the QPUs returned, the job ran normally. So predictive never sees submit rejections, while static and reactive can. The `submit_rejections` column isn't comparable across policies, and a rejected job's delay is still counted as QPU wait.

**Policies in the sweep:** static = `reactive.py --observe-only` (logs the recal windows, never touches nodes, so its overlap is measured the same way); reactive = `reactive.py`; predictive = `predictive.py`. `make sweep SEEDS="…"` runs every policy for each seed with workload seed N and feed seed 100+N, so recal timing varies between seeds but not between policies. Output goes to `results/<policy>/seed<N>/`; `policy/aggregate.py` writes `results/sweep_summary.csv` and `sweep_table.md`, and `policy/plot_sweep.py` writes `results/sweep.png`. [PR #4](https://github.com/ArshMalik02/qpu-aware-scheduling/pull/4)'s seed-1 results used the old 10-minute limits and are archived under `results/archive/pr4-week4-reactive/`, not compared.

**Smoke run (seed 1, feed seed 101, RUN_MIN=30, 36×; simulated, x86_64 Docker cluster).** All three runs PASS their checks. The manifest is byte-identical across policies (55 jobs: 19 QPU, 13 hybrid, 23 classical), and all 55 complete in each run. Waits and overlaps are in feed minutes (1 wall s = 0.6 feed min); `results/sweep_table.md` has the full table.

| Metric | static | reactive | predictive |
|---|---|---|---|
| Recal-overlap jobs | 6 | 2 | 0 |
| Recal overlap (feed min) | 116.4 | 69 | 0 |
| QPU-only wait median / p95 | 0 / 16.2 | 0 / 81 | 2.4 / 121.8 |
| Hybrid wait p95 | 1.2 | 6 | 156 |
| Classical wait p95 | 1.2 | 1.2 | 13.2 |
| Completion median / p95 | 22.2 / 79.2 | 22.2 / 111.6 | 32.4 / 172.8 |
| Submit rejections | 0 | 0 | 0 |
| Gate: jobs kept held at least once / releases / re-holds | – | – | 7 / 32 / 0 |

**Recal overlap is the intersection of each QPU/hybrid job's [start, end) with every [QPU_OUT, QPU_IN) window on its node** (QPU_IN missing → run end). The first version counted only jobs already running at the QPU_OUT instant, which misses jobs that *start* during a recal. That happens mainly under static, which never takes a QPU out. Under reactive a job can still start on a QPU in the ≤10 s between the recal starting and the loop's next poll. But the window starts at the *logged* QPU_OUT (the poll time), so such starts aren't visible to the metric: they count as jobs already running at QPU_OUT. The same poll lag applies to every policy's windows. Re-summarized from the committed seed-1 run directories (no re-run):
- static: 6 jobs, 194 wall s = 116.4 feed min. `qpu-033` and `hybrid-012` were running at QPU_OUT; `qpu-014`, `hybrid-018`, `hybrid-020` and `qpu-037` started inside a window.
- reactive: 2 jobs / 69 feed min.
- predictive: 0.

"Gate: jobs kept held at least once" counts jobs the gate found no fitting QPU for at least once. Every QPU job is submitted held under predictive, so "held" alone means nothing.

What one seed shows:
- Static: 6 jobs overlapped a recal (116.4 feed min).
- Reactive: 2 (69 feed min). It stopped the four jobs that static let start inside a recal, but `qpu-033` (42 feed min) and `hybrid-012` (27 feed min) were already running when their recal began, and reactive only blocks new starts.
- Predictive: 0. It didn't start those two, because their time limits didn't fit before the recal.
- It pays for this in wait: QPU-only p95 went from 81 to 121.8 feed min and hybrid p95 from 6 to 156, because a job is held until it fits before the next recal.
- **p95 here is one job.** `stats()` takes the value at index int(0.95·n), so for n ≤ 20 the p95 *is* the max: QPU-only n = 19, hybrid n = 13. Reactive's 81 is `qpu-014` alone (next: 16.2). Classical (n = 23) p95 is the second-largest wait.
- **Classical p95 rose to 13.2 feed min (22 wall s) under predictive.** `queue.log` shows the slow classical jobs (`classical-019`, `-024`, `-036`, `-039`: 11–24 wall s) PENDING with reason `Priority`, behind released QPU/hybrid jobs pending on `Resources`.
  - `sacct -o Flags` shows all four were started by the backfill scheduler (`SchedBackfill`), not the main one. Under predictive, 7 of 23 classical jobs were started by backfill, against 1 under static and 0 under reactive.
  - So the delay is backfill timing: the main scheduler won't start a lower-priority job behind a blocked one in the same partition, and backfill runs every `bf_interval`. That's 30 s by default, and this cluster sets no `SchedulerParameters`.
  - The flags are verified. That the default is 30 s and that the main scheduler stops at the blocked job come from Slurm's documented behaviour; I didn't check them against slurmctld's logs.
- Makespan is identical (1816 wall s) in all three, because the last job to finish is a late classical arrival.
- The re-hold path (`gate_rehold`) wasn't triggered in this run; it was exercised separately against a stub feed (above).
- This is one seed, so these are observations, not a result.

**Full sweep estimate:** `make sweep SEEDS="1 2 3 4 5"` is 15 runs at about 36 min each (30 min of arrivals, drain, setup), so about 540 min (9 h). The worst case, if every queue uses its full 15-min drain, is 15 × 47 = 705 min. The seed-1 smoke run took 92 min for three runs (23:20–00:52 UTC), about 31 min per run.

**Unattended sweep:**
- **Resume:** `run_sweep.sh` skips any policy/seed whose `summary.json` has every check passing (`FORCE=1` re-runs it), and retries a failed run once. So after an interruption, re-running the same command resumes. With seed 1 already committed, the 5-seed sweep runs the other 12 (about 432 min, 7.2 h).
- **Cleanup on failure:** `run_baseline.sh` cancels a leftover queue and waits for it to empty instead of failing, and waits again after the drain-timeout `scancel`. On any early exit, including a signal, an EXIT trap stops `gen.py`, cancels the run's jobs, waits for an empty queue and stops the loop, which restores both QPUs.
- **Tested:** SIGTERM mid-submit exits in ~1 s with an empty queue and both QPUs at `qpu:1`. A leftover job before a run is cancelled by the preflight.

## 2026-11-18: Reactive up/down loop (HRES-like) on 26.05.2

Everything here is **simulated**: the QPUs are Slurm GRES counters, the jobs run on Aer (CPU), and QPU state comes from the simulated feed.

**Step 3: can a node's QPU be taken out without draining the node?** Tested on the `cluster/` setup (Slurm 26.05.2, dynamic nodes registered with `--conf "Gres=qpu:1"`, no `gres.conf`). **Yes: `scontrol update NodeName=c1 Gres=qpu:0` works, and so does restoring with `Gres=qpu:1`.**

| Check | Result |
|---|---|
| `scontrol update NodeName=c1 Gres=qpu:0` | rc 0; `sinfo` shows `c1 qpu:0`, node state unchanged (`IDLE+DYNAMIC_NORM`) |
| QPU job submitted while c1 = `qpu:0` and c2's QPU busy | PENDING, reason `Resources` |
| CPU-only job on c1 at the same time | RUNNING: removing the QPU doesn't block CPU work |
| `scontrol update NodeName=c1 Gres=qpu:1` | rc 0; the pending QPU job started on c1 within one scheduling pass |
| `qpu:0` while a QPU job is *running* on c1 | Accepted. The running job isn't touched and completed normally (`COMPLETED 0:0`); c1 stays `qpu:0` |
| slurmd restart on c1 while at `qpu:0` | c1 **stays** `qpu:0`: the controller keeps its stored value over the node's `--conf` (same behavior as the 2026-10-26 stale-record bug) |

So the DRAIN/RESUME fallback isn't needed, and CPU-only jobs keep running while a QPU is out, which is what HRES does too. Two differences from HRES: the pending reason is `Resources`, not `HRESDisabled`; and because the controller keeps `qpu:0` across slurmd restarts, the loop is the only thing that restores a QPU, so it has to restore every node when it exits.

**The loop and the workload.** `make baseline-reactive SEED=1` does the following:
- starts the feed as a sidecar (`docker compose --profile reactive`, seed 42, 36× speed, so ~30 min of wall time ≈ 18 h of feed time);
- runs `policy/reactive.py` in slurmctld: it polls every 10 s and sets `Gres=qpu:0/1` per node, with qpu0→c1 and qpu1→c2;
- submits `workload/gen.py --seed 1`: 35 jobs over 20 min, 12 QPU-only Bell, 8 hybrid toy-VQE (`-c2`) and 15 classical, each holding its resources for a seeded, *assumed* time;
- drains the queue, restores the QPUs, and writes everything to `results/reactive/seed<N>/`. That run's results are in `results/archive/pr4-week4-reactive/seed1-x86_64/`.

**What broke:**
1. *All QPUs out → sbatch rejects QPU jobs.* The first full run died when `sbatch --gres=qpu:1` failed with `Requested node configuration is not available`. That happens while the two daily full recals overlap (feed ≈ 03:55–04:13), because with `qpu:0` on every node, no node is configured for the job at all. HRES would accept the job and hold it with `HRESDisabled`. Fix: `gen.py` retries those jobs every 5 s without delaying other arrivals, logs `submit_delay_s`, and `summarize.py` counts that delay as QPU wait. In the passing run, `hybrid-012` was rejected once and accepted 5 s later.

**Results** (seed 1, x86_64, simulated; times UTC). Feed speed 36× (from `run_config.json`), so 1 wall second = 0.6 feed minutes. Every wait is given as wall s / feed min. The workload manifest is byte-identical to the first run's.

| | Value |
|---|---|
| Jobs | 35, all COMPLETED |
| Loop transitions | 5 × QPU_OUT, 5 × QPU_IN, matching the feed's recal windows as seen by the loop, up to one poll late (qpu0 quick 00:00–00:24, full 02:31–04:13, quick 10:14–10:56; qpu1 full 03:55–05:37, quick 11:38–12:20, feed time) |
| Polls with a QPU out | 49 of 127 |
| **Recal overlap** (QPU/hybrid jobs RUNNING on a node when its QPU went out) | **1 job**: `hybrid-032` on c2, **55 s / 33.0 feed min** |
| QPU wait, QPU-only jobs | mean 21.2 s / 12.7 min, median 0 / 0, p95 = max 86 s / 51.6 min |
| QPU wait, hybrid jobs | mean 1.3 s / 0.8 min, max 5 s / 3.0 min (the one submit rejection) |
| Classical queue wait | mean 1.7 s / 1.0 min, max 11 s / 6.6 min |
| Submit rejections (all QPUs out) | 1 (`hybrid-012`, 5 s / 3.0 min) |
| BadConstraints rechecks | 0 in this run (see below) |
| Checks | all jobs COMPLETED ✔; QPU taken out and restored ✔; QPU job PENDING (`Resources`) while a QPU was out ✔ (21 polls); classical job RUNNING on a node whose QPU was out ✔ (3 polls) → **PASS** |

Recal overlap is the number a predictive policy should bring down: a reactive loop only acts after a recal has started, so a job already holding the QPU keeps it. `summarize.py` measures it from `jobs.csv` and `transitions.log` alone. A non-reactive policy can produce the same `transitions.log` with `reactive.py --observe-only`, so all three policies are measured the same way.

Excerpt: c1's QPU went out at feed 02:30 for the full recal, and `qpu-006` then pended while c2's QPU was busy:

```
[22:44:43Z] feed=2026-11-01T02:30:50Z c1/qpu0 QPU_OUT qpu:1->0 (paused: full recalibration in progress (simulated))
queue.log 22:45:03Z feed 02:42:52  qpus {c1: 0, c2: 1}
  144|qpu-006|PENDING|Resources|gres/qpu:1|
  143|qpu-005|RUNNING|None|gres/qpu:1|c2
jobs.csv: qpu-006 submit 22:44:55, start 22:45:34 on c2 → QPU wait 39 s / 23.4 feed min
```

**aarch64 (M1) run.** `make baseline-reactive SEED=1` also passed on the M1 Mac (Docker Desktop), in `results/archive/pr4-week4-reactive/seed1-aarch64/`. Same config (feed seed 42, 36×, 20 min at 1.5/min), and the manifest is byte-identical to the x86_64 run. Before it, the M1 cluster needed `scontrol delete nodename=c1,c2` plus a worker restart: both nodes were DOWN and c1's stored record showed GRES `(null)`, another stale controller record.

| Simulated, wall s / feed min | aarch64 (M1) | x86_64 (Linux) |
|---|---|---|
| Jobs | 35, all COMPLETED | 35, all COMPLETED |
| Loop transitions | 5 × QPU_OUT, 5 × QPU_IN | 5 × QPU_OUT, 5 × QPU_IN |
| Polls with a QPU out | 46 of 125 | 49 of 127 |
| **Recal overlap** | **1 job, `hybrid-032` on c2: 49 s / 29.4 min** | **1 job, `hybrid-032` on c2: 55 s / 33.0 min** |
| QPU wait, QPU-only (mean; p95 = max) | 21.2 s / 12.7 min; 82 s / 49.2 min | 21.2 s / 12.7 min; 86 s / 51.6 min |
| QPU wait, hybrid (max) | 2 s / 1.2 min | 5 s / 3.0 min |
| Classical queue wait (mean; max) | 2.8 s / 1.7 min; 22 s / 13.2 min | 1.7 s / 1.0 min; 11 s / 6.6 min |
| Rejected at submit (all QPUs out) | 0 | 1 (`hybrid-012`, 5 s) |
| BadConstraints rechecks | 0 | 0 |
| Checks | PASS | PASS |

The same job overlaps a recal on both architectures, for a similar length, so the overlap metric gives the same answer across machines. The submit rejection only happened on x86_64: `hybrid-012` arrives within a few seconds of the brief window when both QPUs are out, so whether it hits that window depends on run timing.

**Two more things broke while rerunning:**
2. *Nodes DOWN after a Docker restart.* After the Docker daemon restarted, slurmctld marked c1 and c2 `DOWN` ("Node unexpectedly rebooted"). One run had every job stuck in `ReqNodeNotAvail` until the drain timeout cancelled all 35. The old checks didn't catch it: jobs pending behind down nodes were counted as "pending while QPU out". Fixes:
   - the run script now resumes down nodes and stops before submitting if they stay down;
   - new check 0 requires every job to have COMPLETED;
   - check 2 now counts only reason `Resources`.
3. *QPU jobs stuck in `BadConstraints`.* In another run, `qpu-011` was pending (`Resources`) when the second QPU also went out (both out ≈ feed 03:58–04:10). Slurm re-evaluated it against a cluster with no `qpu` configured, set it to `BadConstraints`, and never re-checked it after the QPUs returned. I reproduced this on its own; `scontrol hold` + `release` makes the job re-validate and run. The loop now does that on every poll where a QPU is in, and logs a `recheck` event. It wasn't triggered in the committed run, because no QPU job happened to be pending at the moment both QPUs went out.

**BadConstraints repro (`policy/repro_badconstraints.sh`).** The recheck path wasn't triggered in the committed seed-1 run, so a script triggers it on purpose. It runs the real `reactive.py` (2 s polling) against a stub feed whose per-QPU status the script sets:
1. qpu0 paused, so c1 goes to `qpu:0`.
2. A blocker job holds c2's QPU, and the victim QPU job pends.
3. qpu1 is paused too, so every QPU is out.
4. Both come back online.

PASS on x86_64 (output below) and on the M1 (aarch64) (simulated):

```
[02:52:23Z] step 1: qpu0 paused -> loop takes c1's QPU out
[02:52:29Z]     victim 175: PENDING Resources
[02:52:29Z] step 3: qpu1 paused too -> every QPU out      (c1 qpu:0, c2 qpu:0)
[02:52:33Z]     victim 175: PENDING BadConstraints
[02:52:33Z] step 4: both online -> loop restores both QPUs and rechecks stuck jobs
[2026-11-19T02:52:33Z] feed=stub job 175: BadConstraints after all QPUs were out; hold+release to re-validate
[02:52:37Z]     victim 175: COMPLETED
[02:52:38Z] PASS: victim went Resources -> BadConstraints, was rechecked by the loop, and COMPLETED (simulated)
```

The repro also passed on the M1 (aarch64), as reported by the person who ran it (that output isn't committed). Without the recheck the job stays `BadConstraints` after the QPUs return (reproduced by hand earlier the same day: still stuck 35 s after both QPUs and the blocker were cleared).

**Not like HRES:** the pending reason is `Resources`, not `HRESDisabled`; when every QPU is out, new jobs are rejected at submit and already-pending ones go to `BadConstraints` (both above) instead of being held; there's no admission check on slots, `busy` or status age; there's up to one poll (10 s ≈ 6 min of feed time) of lag each way; and nothing restores a QPU except the loop.

**Takeaway:** taking the QPU out by GRES count gives the HRES effect on 26.05.2 (QPU jobs wait, CPU work continues) for 49 of 127 polls in this run. The wait lands on QPU-only jobs (p95 86 s / 51.6 feed min, simulated). One hybrid job (`hybrid-032`) was already running when its node's QPU went out and kept it for another 55 s / 33.0 feed min: that's the recal overlap a reactive loop can't avoid and a predictive policy should reduce. The case HRES handles better is when every QPU is out at once (submit rejections, `BadConstraints`).

**Next:** policy 1 (static) and policy 3 (simple predictive) on the same seeded workload, then the comparison table (3 seeds).

## 2026-11-03: Aer job through --gres=qpu:1 + toy VQE timing

**Setup:** the Docker cluster from `cluster/` (Slurm 26.05.2, nodes c1 and c2, each with `qpu:1`), run on **x86_64** Linux. Qiskit 2.6.1, qiskit-aer 0.18.2, numpy 2.5.4 and scipy 1.18.1 are baked into the image from wheels: `cluster/requirements-jobs.txt`, plus `cluster/constraints-jobs.txt` (the `pip freeze`) passed with `-c` so transitive dependencies are pinned too. Two batch jobs (`jobs/`), each with `--gres=qpu:1 -c1 --mem=500M`, were submitted together by `jobs/verify_aer.sh`. Everything is **simulated**: Aer on CPU, and the `qpu` GRES is a counter.

**What broke:**
1. *Docker Hub rate limit.* The first from-scratch rebuild got `429 Too Many Requests` resolving `golang:1.26-bookworm` and was still failing after about 7.5 min of backoff, so I first tested the pip layer on top of the existing image. A later retry went through: the full `docker compose build` from scratch with the final layer (`-r` + `-c`) passes, `pip freeze` on c1 matches `constraints-jobs.txt` exactly, and `verify_qpu.sh` still passes.
2. *verify_aer.sh false PASS.* The output checks were a Python heredoc piped into `docker exec` without `-i`, so Python read empty stdin, exited 0, and checked nothing. Fixed: the checks now live in `jobs/check_outputs.py`, and the script fails unless the checker prints a sentinel. Negative test: corrupted Bell counts (3500/596) give `BAD` and exit 1.
3. *GRES allocation not visible after the fact.* Once a job completes, `scontrol show job -d` shows `GRES=` empty, and sacct `AllocTRES` has no `gres/qpu` because it isn't in `AccountingStorageTRES`. Fix: each job runs `scontrol show job -d` on itself while RUNNING (saved as `*.alloc.txt`), and `verify_aer.sh` requires `GRES=qpu` there. On timeout, `verify_aer.sh` now cancels both jobs and copies nothing; I tested this with `VERIFY_TIMEOUT_S=1` (both CANCELLED, exit 1, results unchanged).

**Results** (jobs 6 and 7 of a fresh cluster; outputs in `jobs/results/x86_64/`):

Bell, 4096 shots, `seed_simulator=1234`, on c1: `{"00": 2074, "11": 2022}`. Allocation captured in each job: `Nodes=c1 CPU_IDs=0 Mem=500 GRES=qpu(CNT:1)`.

| Toy VQE (COBYLA, maxiter 30), on c1 | |
|---|---|
| Iterations | 30 |
| Σ quantum_s (Aer estimator calls) | 0.1283 s |
| Σ classical_s (optimizer + overhead + binding) | 0.0547 s |
| Quantum fraction | 0.701 |
| setup_s (imports, build, transpile) | 0.963 s |
| Total wall (script) | 1.146 s |

| sacct (times UTC) | Submit | Start | Queue wait | Elapsed | Node |
|---|---|---|---|---|---|
| aer_bell (6) | 19:32:31 | 19:32:31 | 0 s | 00:00:01 | c1 |
| vqe_toy (7) | 19:32:32 | 19:32:34 | 2 s | 00:00:01 | c1 |

There were two free qpu GRES slots, yet vqe_toy sat PENDING (`None`) for about 2 s until the next scheduling pass and then ran on c1 after aer_bell had finished. In an earlier run both started in the same second, on different nodes. sacct has 1 s resolution. Across three x86_64 runs the quantum fraction was 0.64–0.70 and setup 0.96–2.0 s, so treat these as rough. Here setup is about 5× the whole optimization loop. These numbers reflect this Docker setup on x86_64, not hardware.

**aarch64 (M1) run.** The same commands passed on the M1 Mac (Docker Desktop, `uname -m` = `aarch64`): `cd cluster && docker compose up -d --build && ./verify_qpu.sh && cd .. && jobs/verify_aer.sh`. `verify_qpu.sh` gave 2 RUNNING, 1 PENDING (Resources), and `verify_aer.sh` passed with `GRES=qpu(CNT:1)` captured on c1 and c2. Run 2 (jobs 6 and 7), after `docker cp --quiet` was added, passed the same way. Outputs for both runs are in `jobs/results/aarch64/`.

| Simulated, Docker cluster | aarch64 run 1 (jobs 4, 5) | aarch64 run 2 (jobs 6, 7) | x86_64 (Linux) |
|---|---|---|---|
| Bell counts (4096 shots, seed 1234) | `{"00": 2074, "11": 2022}` | `{"00": 2074, "11": 2022}` | `{"00": 2074, "11": 2022}` |
| VQE iterations | 30 | 30 | 30 |
| Σ quantum_s | 0.1371 s | 0.0989 s | 0.1283 s |
| Σ classical_s | 0.0826 s | 0.0528 s | 0.0547 s |
| Quantum fraction | 0.624 | 0.652 | 0.701 |
| setup_s | 3.681 s | 2.261 s | 0.963 s |
| Total wall (script) | 3.902 s | 2.413 s | 1.146 s |
| Queue wait (sacct, UTC) | aer_bell 0 s, vqe_toy 1 s | 0 s, 0 s | aer_bell 0 s, vqe_toy 2 s |
| sacct Elapsed | 4 s, 4 s | 2 s, 3 s | 1 s, 1 s |

- The Bell counts are identical across architectures with the same seed.
- The VQE final energy is bit-identical between the two aarch64 runs (−1.3567740895783653), but differs slightly on x86_64 (−1.3487) with identical seeds and pins. So the optimizer's path reproduces exactly on the same architecture but not across architectures. That's a reproducibility note about this setup, not a physics result.
- Setup varies a lot from run to run on the same M1 (3.7 s vs 2.3 s), and it's slower than on x86_64. These are different machines and different Docker VMs, so this isn't a chip comparison. The quantum fraction lands in the same 0.62–0.70 range everywhere.
- On macOS, `wc -l` pads its count with spaces (`RUNNING=       2`). `verify_qpu.sh` now strips the padding (cosmetic; the numeric check already worked).

**Where QRMI acquire/release would sit in this job** (if it ran under the QRMI SPANK plugin, spank-plugins@3455388):
- *Acquire:* in `slurm_spank_init_post_opt` in slurmstepd, after nodes are allocated. It calls `is_accessible` and `acquire`; on failure the error is deferred to `task_init`, which cancels the job ([docs/landscape.md](docs/landscape.md)). So acquire runs after allocation and before `python3 aer_bell.py` starts, and the scheduler never looked at QPU state when it placed the job.
- *Release:* in `slurm_spank_exit`, "called once just before slurmstepd exits in remote context" ([`spank_qrmi.c` L722](https://github.com/qiskit-community/spank-plugins/blob/3455388/plugins/spank_qrmi/spank_qrmi.c#L722)). It walks the acquired resources and calls `_release_qpu` ([L740](https://github.com/qiskit-community/spank-plugins/blob/3455388/plugins/spank_qrmi/spank_qrmi.c#L740)), which calls `qrmi_resource_release` ([L898](https://github.com/qiskit-community/spank-plugins/blob/3455388/plugins/spank_qrmi/spank_qrmi.c#L898)). So the QPU is held from just after allocation until the step exits, including the classical parts of the loop.

**Takeaway:** in this toy loop the simulated quantum calls are about two-thirds of the iteration time, but the job holds its `qpu:1` (and, under QRMI, the acquired QPU) for the whole run, setup included. Nothing in this path asks whether the QPU is calibrated.

**Next:** Week 3: feed QPU state into the scheduler.

## 2026-11-02: Week 1 landscape: where QPU state is static

In every Slurm integration I read (the QRMI SPANK plugin, the QRMI license-poller example, QDMI/MQT Core, Pasqal via QRMI, LRZ/MQSS), the most live QPU state that reaches the scheduler is an up/busy flag at admission. The SPANK plugin checks only `is_accessible` inside slurmstepd *after* allocation and cancels the job on failure.
Nothing I found passes calibration drift, recal windows or a prediction into placement or backfill. The closest measured work (Rocco et al., arXiv:2508.04217) releases classical nodes per job phase, not by QPU state.
Signals to target: day-to-day drift (lag-1 ACF 0.10–0.20, Deng et al. Table I), 40/100-min recal windows (Mansfield et al.), and hybrid-job idle under IBM's architecture 2.
Every row was re-checked against source at a pinned commit, or against the paper's full text. qBraid OS and Qblox/NVQLink are still unverified. Full table and sources: [docs/landscape.md](docs/landscape.md).

## 2026-11-02: Cluster moved into the repo + calibration feed skeleton

Week 2, part 1. Everything is **simulated**.

**Cluster (`cluster/`).** Copied in slurm-docker-cluster tag 3.0.2 (`9001503`, Slurm 26.05.5 default; now pinned to 26.05.2) and applied `experiments/week0/gres-qpu.patch`. Bring it up with `docker compose up -d --build`, then check it with `./verify_qpu.sh`. I tested from a clean `down -v` on an x86_64 Linux Docker host, not the M1. The image build there needed the sandbox's proxy CA injected into a scratch copy of the Dockerfile; the committed Dockerfile doesn't include that.

```
NODELIST GRES STATE
c1 qpu:1 idle
c2 qpu:1 idle
   JOBID NAME     STATE NODELIST(REASON) NODELIST
       3   q3   PENDING  (Resources)
       2   q2   RUNNING           c1 c1
       1   q1   RUNNING           c2 c2
```

Same result as Week 0: 2 RUNNING, 1 PENDING (Resources).

**What broke:**
1. *Stale config, root cause.* `/etc/slurm` is a named volume, and Docker seeds a named volume from the image only when it creates it. After a rebuild the volume keeps the old slurm.conf, which is the likely source of the Oct 26 `qpu:0` record. Fix: the image keeps `/etc/slurm.baked/slurm.conf`, and the slurmctld entrypoint copies it over on start, before any worker registers. Test: I set the volume's file back to `GresTypes=gpu` and ran `down` then `up` without `-v`. It came back as `gpu,qpu`, both nodes showed `qpu:1`, and the test passed.
2. *Worker crashed on startup (upstream race).* `qpu-cpu-worker-2` exited 1 because it started 0.2 s before worker-1. `detect_replica_number` stopped at the first DNS name that didn't resolve yet and returned 1, and `set -e` then killed the entrypoint. Fix: scan every index and retry for up to 15 s.
3. *Node naming.* Without a `.env`, the compose project name didn't match the `slurm-` prefix the entrypoint resolves, so nodes would have fallen back to container IDs. Fix: `name: ${COMPOSE_PROJECT_NAME:-qpu}` in compose, plus a matching worker default. This also keeps the volumes separate from the old Week 0 checkout.

**spank-plugins demo (15-min look).** `demo/qrmi/slurm-docker-cluster/INSTALL.md` pins slurm-docker-cluster **0.9.0** (Slurm 25.05.3, static nodes, a login node). Its `file.patch` rewrites that layout (slurm.conf, plugstack.conf, qrmi_config.json, compose), so it won't apply to 3.0.2. Using it for Week 3 means either running the demo as a separate cluster or porting plugstack.conf, qrmi_config.json and the QRMI build onto `cluster/`. Plan unchanged.

*Update (same day): simulated_quantum_resource, **verified**.* The `qiskit-community/...` URL doesn't exist; the repo is [`qrmi-community/simulated_quantum_resource`](https://github.com/qrmi-community/simulated_quantum_resource) (QRMI's `.github/workflows/e2e.yml` L137 checks it out from there). At `5f7b75d`, `get_backend_details()` in `qsa_sim/qsa_service.py` returns `"status": "online"` and `"locked": False` as literals (L309-310; L304-305 before commit `becd5e0`, Oct 31). No other code path sets a backend status, so a QRMI `status()` against this simulator always reads online. For Week 3 that means the simulator can't produce paused/offline on its own, so recal windows have to come from our feed (or a patch to the simulator).

**Calibration feed (`feed/`).** A stdlib HTTP service with `GET /qpus` and `GET /qpus/<id>/state`; `?at=` pins the time. State is a pure function of seed, QPU id and simulated time, with `--speed` to speed up the clock. Model: a full recal every day (100 min), a quick recal about every 6 h (40 min), with `paused` while a recal runs; daily quality follows an AR(1) with φ = 0.15, so a score from yesterday's calibration says little about today's (lag-1 ACF 0.10–0.20); drift since the last recal; 5 %/day maintenance outages (an assumed default, not from a source). There are 11 unit tests, including a sample ACF of 0.15 ± 0.06 over 3000 days. Sample (`--seed 42`, `GET /qpus/qpu1/state?at=2026-11-03T03:00:00Z`):

```json
{"id": "qpu1", "status": "online", "status_reason": "calibrated (simulated)",
 "next_recal": {"start": "2026-11-03T03:53:43Z", "kind": "full", "duration_min": 100},
 "metrics": {"t1_us": 223.5, "readout_err": 0.01438, "gate_err_1q": 0.0003404},
 "updated_at": "2026-11-03T03:00:00Z", "simulated": true}
```

**Takeaway:** Slurm still sees only `qpu:1`. The feed now knows qpu1 goes into a 100-minute full recal at 03:53, but nothing connects the two yet.

**Next:** rerun `./verify_qpu.sh` on the M1 (aarch64) to confirm. Week 3: have a Slurm hook (job_submit.lua or a SPANK plugin) read `/qpus/<id>/state`, and put the feed in compose.

## 2026-10-26 — Fake QPU resource (GRES) + contention test

**Setup:** same cluster. Added a count-only `qpu` GRES. Both CPU workers come from one compose service, so each got one QPU (2 total).

**Changes** (in slurm-docker-cluster; saved as `experiments/week0/gres-qpu.patch`):
- `config/26.05/slurm.conf`: `GresTypes=gpu` → `GresTypes=gpu,qpu`
- `docker-entrypoint.sh`: dynamic slurmd registration `--conf "Feature=cpu"` → `--conf "Feature=cpu Gres=qpu:1"`

Nodes register dynamically (`slurmd -Z`), so there are no `NodeName=` lines. A node advertises its GRES at startup. No `gres.conf` needed for a count-only resource.

**Bug: the controller trusted its stale record over the node.** The workers restarted before the new slurm.conf was pushed, so slurmctld logged `Invalid GRES configured on node c1: qpu:1` and stored both nodes with 0 QPUs. After a full restart it logged `Ignoring excess count on node c1 (1 > 0)`: the node reported 1, the controller kept its stored 0. Fix: `scontrol delete nodename=c1,c2` and restart the workers. Both then showed `qpu:1`.

**Contention test:** 3 jobs, each `--gres=qpu:1 --mem=500M -c1`, on 2 QPUs.

| Job | State | Node |
|---|---|---|
| q1 | RUNNING | c2 |
| q2 | RUNNING | c1 |
| q3 | PENDING (Resources) | — |

Both nodes showed CPUs `1/3/0/4` (3 idle each). The only thing blocking q3 was the QPU. c2 showed `mixed-`: the backfill scheduler had already planned it for q3.

**Takeaway:** Slurm sees a QPU as a counter, 1 or 0. It doesn't know whether the QPU just recalibrated or is drifting.

**Next:** quantum execution stack: run circuits on Aer and a fake IBM backend, time a toy VQE loop (classical vs quantum), find where QRMI acquire/release sits in a Slurm job. Week 2 packaging note: bake or push slurm.conf before workers start, to avoid the stale-record bug.

## 2026-10-14 — Slurm from the inside + overcommit test

**Setup:** slurm-docker-cluster (Slurm 26.05.2, EL9 aarch64) on an M1 MacBook Air via Docker Desktop. Two worker nodes (c1, c2). Each reports 4 CPUs and 7851 MB (the Docker VM's full budget), so Slurm sees 8 CPUs; the VM has 4.

**Overcommit test:** `burn.sbatch` hashes 12 GB of zeros (`head -c 12G /dev/zero | sha256sum`), 1 CPU and 500 MB per job. Arrays of 1, 4, 8 jobs, average ElapsedRaw from sacct, 2 runs.

| Concurrent jobs | Run 1 | Run 2 | Avg | vs baseline |
|---|---|---|---|---|
| 1 | 42.0s | 43.0s | 42.5s | 1.0× |
| 4 | 45.0s | 45.2s | 45.1s | 1.06× |
| 8 | 91.1s | 92.8s | 92.0s | 2.16× |

All 8 ran simultaneously (4 per node). The ~6% at n=4 is background containers sharing the CPUs. Takeaway: the scheduler only knows what nodes report.

**Other findings:**

1. Slurm runs a copy of the submitted script (/var/spool/slurm/jobNNNNN/slurm_script), so editing the file after sbatch changes nothing.
2. A job's final state comes from the last command's exit code (job 1 did its work but ended FAILED from a stray line).
3. With CR_CORE_MEMORY and DefMemPerNode=UNLIMITED, a 1-CPU job with no --mem took all 7851M of a node, so arrays ran 1 per node. --mem=500M fixed it (8 at once).
4. Backfill: a small job first showed PENDING (Priority), then the backfill pass started it ~30 s later. The big job's start estimate = the running job's start + its declared time limit.

**Caveat:** numbers on this setup reflect scheduling behavior, not real hardware speed.

**Next:** fake `qpu` GRES (nodes register dynamically, so config may live in slurmd startup rather than slurm.conf).
