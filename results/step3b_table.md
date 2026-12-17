# Step 3b: Step 3 drift arms on seeds 6-10, pooled with seeds 1-5 (simulated)

Everything is **simulated**: QPUs are HRES licenses on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). The drift model and every drift parameter are **assumptions**. For seed N each run uses workload seed N and feed seed 100+N, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, 10 s poll, default time limits (ceil(hold·1.5)+30 s), and the same job manifest as results/static/seed<N>/ (byte-identical).

**Drift parameters** (assumptions, identical for seeds 1-10): R = 0.07/feed h, S = 0.5, T = 0.5; R0 = 0.07/feed h (A2 only); FORECAST_ERR_MIN 0, no on-demand recals.

- **A1-pp-hidden**: predictive-pinned, drift reading not published, drift recals unannounced.
- **A2-pp-drift**: predictive-pinned-drift, drift reading published; the gate also requires error_ratio + R0·(limit + poll, feed h) < 1 + T.

Seeds 1-5 are the Step 3 runs in results/step3/ (read, not re-run; results/step3_table.md is unchanged). Seeds 6-10 are new. Metric definitions are those of results/step3_table.md (the functions are imported from policy/step3_table.py). p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum. A run that failed one of summarize.py's sanity checks is marked ‡.

## Seeds 1-5 (Step 3 runs)

Slurm: A1-pp-hidden: 26.11.0; A2-pp-drift: 26.11.0.

| Metric | A1-pp-hidden median | A2-pp-drift median | A1-pp-hidden seed 1 | A1-pp-hidden seed 2 | A1-pp-hidden seed 3 | A1-pp-hidden seed 4 | A1-pp-hidden seed 5 | A2-pp-drift seed 1 | A2-pp-drift seed 2 | A2-pp-drift seed 3 | A2-pp-drift seed 4 | A2-pp-drift seed 5 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Unannounced drift recals that started during the run (both QPUs) | 1 | 1 | 4 | 0 | 0 | 1 | 2 | 4 | 0 | 0 | 1 | 2 |
| Overlap from drift recals (true windows, feed min) | 0 | 0 | 28.9 | 0 | 0 | 0 | 8.4 | 0 | 0 | 0 | 0 | 0 |
| Jobs that overlapped a drift recal (true windows) | 0 | 0 | 1 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 |
| Overlap from announced quick/full recals (true windows, feed min) | 0 | 0 | 0 | 0.1 | 0 | 0 | 0 | 0 | 0.1 | 0 | 0.3 | 0 |
| Total recal overlap vs the feed's true windows (feed min) | 0.1 | 0 | 28.9 | 0.1 | 0 | 0 | 8.4 | 0 | 0.1 | 0 | 0.3 | 0 |
| Total recal overlap, PR #5 metric (poll-time windows, feed min) | 0 | 0 | 28.2 | 0 | 0 | 0 | 4.2 | 0 | 0 | 0 | 0 | 0 |
| QPU-only wait median (feed min) | 30 | 51.9 | 88.2 | 24.6 | 72.6 | 1.8 | 30 | 87.6 | 24.9 | 72 | 1.8 | 51.9 |
| QPU-only wait p95 (feed min) | 223.8 | 223.8 | 230.4 | 223.8 | 250.8 | 174 | 213 | 230.4 | 223.8 | 250.8 | 174.6 | 210 |
| Hybrid wait median (feed min) | 78 | 75.6 | 78 | 82.2 | 70.2 | 1.8 | 148.8 | 78 | 75.6 | 70.2 | 4.8 | 148.2 |
| Hybrid wait p95 (feed min) | 186.6 | 186.6 | 186.6 | 127.2 | 215.4 | 118.2 | 210 | 186.6 | 127.8 | 215.4 | 118.8 | 210 |
| QPU time paused by a recal, any kind (fraction of the run's feed time) | 0.16 | 0.16 | 0.2 | 0.147 | 0.139 | 0.161 | 0.191 | 0.201 | 0.147 | 0.14 | 0.162 | 0.191 |
| Error ratio at job start, median (ground truth, raw) | 1.12 | 1.1 | 1.1768 | 1.0945 | 1.1203 | 1.0487 | 1.1299 | 1.1738 | 1.0954 | 1.1192 | 1.0539 | 1.0526 |
| Error ratio at job start, median, starts corrected for 1 s sacct resolution | 1.12 | 1.09 | 1.1768 | 1.087 | 1.1203 | 1.0487 | 1.1299 | 1.1738 | 1.0878 | 1.1192 | 1.0425 | 1.0526 |
| Error ratio at job start, p95 (ground truth, raw) | 1.44 | 1.36 | 1.4553 | 1.4372 | 1.3611 | 1.3653 | 1.4468 | 1.4645 | 1.6294 | 1.3602 | 1.3627 | 1.2974 |
| Error ratio at job start, p95, starts corrected | 1.41 | 1.36 | 1.4553 | 1.4137 | 1.3611 | 1.3653 | 1.4468 | 1.4645 | 1.4144 | 1.3602 | 1.3459 | 1.2974 |
| Fraction of QPU/hybrid jobs started above Q = 1.25 (raw) | 0.21 | 0.21 | 0.3125 | 0.2105 | 0.2083 | 0.1852 | 0.2857 | 0.3125 | 0.2105 | 0.2083 | 0.1852 | 0.1905 |
| Fraction started above Q, starts corrected | 0.21 | 0.19 | 0.3125 | 0.1579 | 0.2083 | 0.1852 | 0.2857 | 0.3125 | 0.1579 | 0.2083 | 0.1481 | 0.1905 |
| Jobs held by the drift rule alone (recomputed from the gate log; approximate) | – | 1 | – | – | – | – | – | 4 | 0 | 0 | 1 | 2 |

## Seeds 6-10 (Step 3b runs)

Slurm: A1-pp-hidden: 26.11.0; A2-pp-drift: 26.11.0.

| Metric | A1-pp-hidden median | A2-pp-drift median | A1-pp-hidden seed 6 | A1-pp-hidden seed 7 | A1-pp-hidden seed 8 | A1-pp-hidden seed 9 | A1-pp-hidden seed 10 | A2-pp-drift seed 6 | A2-pp-drift seed 7 | A2-pp-drift seed 8 | A2-pp-drift seed 9 | A2-pp-drift seed 10 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Unannounced drift recals that started during the run (both QPUs) | 2 | 2 | 2 | 3 | 1 | 4 | 0 | 2 | 3 | 1 | 4 | 0 |
| Overlap from drift recals (true windows, feed min) | 0 | 0 | 0 | 80 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Jobs that overlapped a drift recal (true windows) | 0 | 0 | 0 | 2 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Overlap from announced quick/full recals (true windows, feed min) | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Total recal overlap vs the feed's true windows (feed min) | 0 | 0 | 0 | 80 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Total recal overlap, PR #5 metric (poll-time windows, feed min) | 0 | 0 | 39.6 | 84.6 | 0 | 0 | 0 | 39.6§ | 0 | 0 | 0 | 0 |
| QPU-only wait median (feed min) | 41.4 | 56.4 | 97.8 | 76.2 | 37.8 | 40.8 | 41.4 | 90.3§ | 106.2 | 36.6 | 56.4 | 42 |
| QPU-only wait p95 (feed min) | 188.4 | 220.2 | 339 | 188.4 | 203.4 | 183.6 | 156.6 | 303.6§ | 235.8 | 203.4 | 220.2 | 157.2 |
| Hybrid wait median (feed min) | 96.6 | 96 | 229.2 | 70.2 | 96.6 | 144.9 | 78 | 251.4§ | 84.6 | 96 | 180 | 79.2 |
| Hybrid wait p95 (feed min) | 247.8 | 355.2 | 522 | 177 | 247.8 | 355.2 | 153 | 522§ | 404.4 | 247.8 | 355.2 | 152.4 |
| QPU time paused by a recal, any kind (fraction of the run's feed time) | 0.16 | 0.16 | 0.137 | 0.214 | 0.16 | 0.205 | 0.157 | 0.136 | 0.199 | 0.16 | 0.205 | 0.156 |
| Error ratio at job start, median (ground truth, raw) | 1.1 | 1.1 | 1.1235 | 1.0842 | 1.0807 | 1.1805 | 1.0965 | 1.1356§ | 1.139 | 1.0793 | 1.0867 | 1.0976 |
| Error ratio at job start, median, starts corrected for 1 s sacct resolution | 1.1 | 1.1 | 1.1235 | 1.0842 | 1.0807 | 1.1805 | 1.0965 | 1.1356§ | 1.139 | 1.0793 | 1.0867 | 1.0976 |
| Error ratio at job start, p95 (ground truth, raw) | 1.38 | 1.38 | 1.3774 | 1.4108 | 1.1784 | 1.4354 | 1.2654 | 1.3805§ | 1.3831 | 1.1809 | 1.4279 | 1.2652 |
| Error ratio at job start, p95, starts corrected | 1.38 | 1.38 | 1.3774 | 1.4108 | 1.1784 | 1.4354 | 1.2654 | 1.3805§ | 1.3831 | 1.1809 | 1.4279 | 1.2652 |
| Fraction of QPU/hybrid jobs started above Q = 1.25 (raw) | 0.18 | 0.15 | 0.1765 | 0.2439 | 0.037 | 0.3793 | 0.0714 | 0.1515§ | 0.3171 | 0.037 | 0.3103 | 0.0714 |
| Fraction started above Q, starts corrected | 0.18 | 0.15 | 0.1765 | 0.2439 | 0.037 | 0.3793 | 0.0714 | 0.1515§ | 0.3171 | 0.037 | 0.3103 | 0.0714 |
| Jobs held by the drift rule alone (recomputed from the gate log; approximate) | – | 4 | – | – | – | – | – | 4§ | 4 | 0 | 4 | 0 |

## Seeds 1-10 pooled

Slurm: A1-pp-hidden: 26.11.0; A2-pp-drift: 26.11.0.

| Metric | A1-pp-hidden median | A2-pp-drift median | A1-pp-hidden seed 1 | A1-pp-hidden seed 2 | A1-pp-hidden seed 3 | A1-pp-hidden seed 4 | A1-pp-hidden seed 5 | A1-pp-hidden seed 6 | A1-pp-hidden seed 7 | A1-pp-hidden seed 8 | A1-pp-hidden seed 9 | A1-pp-hidden seed 10 | A2-pp-drift seed 1 | A2-pp-drift seed 2 | A2-pp-drift seed 3 | A2-pp-drift seed 4 | A2-pp-drift seed 5 | A2-pp-drift seed 6 | A2-pp-drift seed 7 | A2-pp-drift seed 8 | A2-pp-drift seed 9 | A2-pp-drift seed 10 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Unannounced drift recals that started during the run (both QPUs) | 1.5 | 1.5 | 4 | 0 | 0 | 1 | 2 | 2 | 3 | 1 | 4 | 0 | 4 | 0 | 0 | 1 | 2 | 2 | 3 | 1 | 4 | 0 |
| Overlap from drift recals (true windows, feed min) | 0 | 0 | 28.9 | 0 | 0 | 0 | 8.4 | 0 | 80 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Jobs that overlapped a drift recal (true windows) | 0 | 0 | 1 | 0 | 0 | 0 | 1 | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Overlap from announced quick/full recals (true windows, feed min) | 0 | 0 | 0 | 0.1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0.1 | 0 | 0.3 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Total recal overlap vs the feed's true windows (feed min) | 0 | 0 | 28.9 | 0.1 | 0 | 0 | 8.4 | 0 | 80 | 0 | 0 | 0 | 0 | 0.1 | 0 | 0.3 | 0 | 0§ | 0 | 0 | 0 | 0 |
| Total recal overlap, PR #5 metric (poll-time windows, feed min) | 0 | 0 | 28.2 | 0 | 0 | 0 | 4.2 | 39.6 | 84.6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 39.6§ | 0 | 0 | 0 | 0 |
| QPU-only wait median (feed min) | 41.1 | 54.15 | 88.2 | 24.6 | 72.6 | 1.8 | 30 | 97.8 | 76.2 | 37.8 | 40.8 | 41.4 | 87.6 | 24.9 | 72 | 1.8 | 51.9 | 90.3§ | 106.2 | 36.6 | 56.4 | 42 |
| QPU-only wait p95 (feed min) | 208.2 | 222 | 230.4 | 223.8 | 250.8 | 174 | 213 | 339 | 188.4 | 203.4 | 183.6 | 156.6 | 230.4 | 223.8 | 250.8 | 174.6 | 210 | 303.6§ | 235.8 | 203.4 | 220.2 | 157.2 |
| Hybrid wait median (feed min) | 80.1 | 81.9 | 78 | 82.2 | 70.2 | 1.8 | 148.8 | 229.2 | 70.2 | 96.6 | 144.9 | 78 | 78 | 75.6 | 70.2 | 4.8 | 148.2 | 251.4§ | 84.6 | 96 | 180 | 79.2 |
| Hybrid wait p95 (feed min) | 198.3 | 212.7 | 186.6 | 127.2 | 215.4 | 118.2 | 210 | 522 | 177 | 247.8 | 355.2 | 153 | 186.6 | 127.8 | 215.4 | 118.8 | 210 | 522§ | 404.4 | 247.8 | 355.2 | 152.4 |
| QPU time paused by a recal, any kind (fraction of the run's feed time) | 0.16 | 0.16 | 0.2 | 0.147 | 0.139 | 0.161 | 0.191 | 0.137 | 0.214 | 0.16 | 0.205 | 0.157 | 0.201 | 0.147 | 0.14 | 0.162 | 0.191 | 0.136 | 0.199 | 0.16 | 0.205 | 0.156 |
| Error ratio at job start, median (ground truth, raw) | 1.11 | 1.1 | 1.1768 | 1.0945 | 1.1203 | 1.0487 | 1.1299 | 1.1235 | 1.0842 | 1.0807 | 1.1805 | 1.0965 | 1.1738 | 1.0954 | 1.1192 | 1.0539 | 1.0526 | 1.1356§ | 1.139 | 1.0793 | 1.0867 | 1.0976 |
| Error ratio at job start, median, starts corrected for 1 s sacct resolution | 1.11 | 1.09 | 1.1768 | 1.087 | 1.1203 | 1.0487 | 1.1299 | 1.1235 | 1.0842 | 1.0807 | 1.1805 | 1.0965 | 1.1738 | 1.0878 | 1.1192 | 1.0425 | 1.0526 | 1.1356§ | 1.139 | 1.0793 | 1.0867 | 1.0976 |
| Error ratio at job start, p95 (ground truth, raw) | 1.39 | 1.37 | 1.4553 | 1.4372 | 1.3611 | 1.3653 | 1.4468 | 1.3774 | 1.4108 | 1.1784 | 1.4354 | 1.2654 | 1.4645 | 1.6294 | 1.3602 | 1.3627 | 1.2974 | 1.3805§ | 1.3831 | 1.1809 | 1.4279 | 1.2652 |
| Error ratio at job start, p95, starts corrected | 1.39 | 1.37 | 1.4553 | 1.4137 | 1.3611 | 1.3653 | 1.4468 | 1.3774 | 1.4108 | 1.1784 | 1.4354 | 1.2654 | 1.4645 | 1.4144 | 1.3602 | 1.3459 | 1.2974 | 1.3805§ | 1.3831 | 1.1809 | 1.4279 | 1.2652 |
| Fraction of QPU/hybrid jobs started above Q = 1.25 (raw) | 0.21 | 0.2 | 0.3125 | 0.2105 | 0.2083 | 0.1852 | 0.2857 | 0.1765 | 0.2439 | 0.037 | 0.3793 | 0.0714 | 0.3125 | 0.2105 | 0.2083 | 0.1852 | 0.1905 | 0.1515§ | 0.3171 | 0.037 | 0.3103 | 0.0714 |
| Fraction started above Q, starts corrected | 0.2 | 0.17 | 0.3125 | 0.1579 | 0.2083 | 0.1852 | 0.2857 | 0.1765 | 0.2439 | 0.037 | 0.3793 | 0.0714 | 0.3125 | 0.1579 | 0.2083 | 0.1481 | 0.1905 | 0.1515§ | 0.3171 | 0.037 | 0.3103 | 0.0714 |
| Jobs held by the drift rule alone (recomputed from the gate log; approximate) | – | 1.5 | – | – | – | – | – | – | – | – | – | – | 4 | 0 | 0 | 1 | 2 | 4§ | 4 | 0 | 4 | 0 |

## Jobs that overlapped a drift recal (true windows)

Per seed and arm, every QPU/hybrid job whose run overlapped a drift recal of its QPU (job times mapped to feed time through queue.log; 1 s sacct resolution = 0.6 feed min).

| Run | Job | QPU | Drift recal (feed, true) | Overlap (feed min) |
|---|---|---|---|---|
| A1-pp-hidden/seed1 | hybrid-001 (8235) | qpu0 | 00:25–01:05 | 28.9 |
| A1-pp-hidden/seed5 | qpu-030 (8624) | qpu0 | 14:56–15:36 | 8.4 |
| A1-pp-hidden/seed7 | qpu-016 (9235) | qpu0 | 06:35–07:15 | 40 |
| A1-pp-hidden/seed7 | hybrid-017 (9236) | qpu1 | 07:11–07:51 | 40 |

- A1-pp-hidden, seeds 1-5: 2 of 5 seeds with a drift-recal overlap, 2 jobs in total (seed 1: hybrid-001, seed 5: qpu-030).
- A1-pp-hidden, seeds 6-10: 1 of 5 seeds with a drift-recal overlap, 2 jobs in total (seed 7: hybrid-017, qpu-016).
- A1-pp-hidden, seeds 1-10 pooled: 3 of 10 seeds with a drift-recal overlap, 4 jobs in total (seed 1: hybrid-001, seed 5: qpu-030, seed 7: hybrid-017, qpu-016).
- A2-pp-drift, seeds 1-5: 0 of 5 seeds with a drift-recal overlap, 0 jobs in total.
- A2-pp-drift, seeds 6-10: 0 of 5 seeds with a drift-recal overlap, 0 jobs in total.
- A2-pp-drift, seeds 1-10 pooled: 0 of 10 seeds with a drift-recal overlap, 0 jobs in total.

## Summed QPU+hybrid wait, A2 − A1 per seed

Sum over QPU/hybrid jobs of (qpu_wait_s in A2-pp-drift − qpu_wait_s in A1-pp-hidden), feed min (same manifest in both runs). Positive = A2 waited longer in total.

| Block | seed 1 | seed 2 | seed 3 | seed 4 | seed 5 | seed 6 | seed 7 | seed 8 | seed 9 | seed 10 | median |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Seeds 1-5 (Step 3 runs) | 77.4 | -12 | 0 | 147.6 | 128.4 |  |  |  |  |  | 77.4 |
| Seeds 6-10 (Step 3b runs) |  |  |  |  |  | 123§ | 1572.6 | -3 | 349.8 | 5.4 | 123 |
| Seeds 1-10 pooled | 77.4 | -12 | 0 | 147.6 | 128.4 | 123§ | 1572.6 | -3 | 349.8 | 5.4 | 100.2 |

§ Seed 6: qpu-045 (9216) never ran in A2-pp-drift and is left out of that seed's sum; it waited at least 601.8 feed min there before it was cancelled at the drain end (its wait in the other arm: 468.6 feed min). Counting it at that lower bound, the seed's A2 − A1 would be at least 256.2 feed min.

A2 − A1 > 0 on 7 seeds (1, 4, 5, 6, 7, 9, 10), < 0 on 2 (2, 8), = 0 on the rest that have both runs.

## Job starts corrected for 1 s sacct resolution, seeds 6-10

Same rule as results/step3_table.md (step3_table.correct_starts): a QPU/hybrid start that falls inside a true recal window of its QPU with at most 36 feed s (one wall second) left is evaluated at the recal's end + 1 s. Gate release and QPU_IN are wall times from transitions.log, where present.

No job start was moved.

## Jobs that never ran (§)

Submitted jobs missing from sacct.txt. run_baseline.sh cancels whatever is still queued when the 15 min drain ends; a job the gate still held was never eligible, so `sacct -S` leaves it out, and summarize.py's checks (which read sacct rows only) pass. The run's wait, start-ratio, overlap and gate values (marked §) are computed without it; the feed-only rows (drift recals started, paused fraction) use no per-job data and aren't marked, although a held job can lengthen the run's feed span they cover. Its wait below is a lower bound (first to last queue.log poll).

| Run | Job | Last queue state | Waited at least (feed min) |
|---|---|---|---|
| A2-pp-drift/seed6 | qpu-045 (9216) | PENDING (JobHeldUser) | 601.8 |
