# Step 3: calibration drift (simulated)

Everything is **simulated**: QPUs are HRES licenses (and GRES counters) on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). The drift model, its rate, spread and trigger, the reading noise, the drift recal duration and the recal schedule are **assumptions**. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, 10 s poll, default time limits (ceil(hold·1.5)+30 s), and the same job manifest as results/static/seed<N>/ (byte-identical).

**Drift base D** (assumptions): R = 0.07/feed h, S = 0.5, T = 0.5; FORECAST_ERR_MIN 0, no on-demand recals, every quick/full recal published as soon as it is the next one. Each QPU's simulated error ratio grows from 1.0 after every recal at a rate R·exp(S·z) per feed hour (z drawn per segment) and a 40 min drift recal pauses the QPU when it reaches 1 + T, if that recal fits before the next announced one and misses maintenance. The drift is time-driven, not load-driven. The published reading carries ~2% relative noise (an assumption).

- **A1-pp-hidden**: predictive-pinned, drift reading not published, drift recals unannounced.
- **A2-pp-drift**: predictive-pinned-drift, drift reading published; the gate also requires error_ratio + R0·(limit + poll, feed h) < 1 + T, R0 = 0.07/feed h (an assumption).
- **B1-pp-announced**: predictive-pinned with drift recals announced like the schedule (a bracket, not a realistic feed).
- **A3-rh-hidden**: reservations-hres, drift reading not published, drift recals unannounced.
- **E0 predictive-pinned** and **E0 reservations-hres**: no drift, exact schedule; earlier runs read from results/pinned_predictive/ and results/forecast_err_26.11/E0/reservations-hres/, **not re-run**.

**Slurm 26.11.0** for every step 3 run (`CLUSTER_ENV_FILE=.env.26.11`); each column header lists the version(s) of its runs. A run that failed one of summarize.py's sanity checks is marked ‡ and listed below the tables.

- Overlap rows as in step2_table.md: the PR #5 metric (poll-time windows) and the overlap with the feed's true windows (job times mapped to feed time through queue.log; 1 s sacct resolution = 0.6 feed min), here split into drift recals and announced quick/full recals.
- Error-ratio rows use the feed's noise-free error_ratio() at each job's feed time (summarize.py drift_quality), never the noisy reading; E0 runs have no drift, so they show –. The "corrected" rows move starts that 1 s sacct resolution places in the last 36 feed s of a recal to the recal's end + 1 s (rule and jobs in the last section); the raw rows are kept.
- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).
- **Trade vs X** = (extra QPU+hybrid wait X adds) / (recal overlap it saves, PR #5 metric), per seed; only defined where X both saves overlap and adds wait. It isn't a cost model.
- n = 5 seeds and each run sees only a few drift recals, so many differences are within noise.

## Recal-overlap jobs

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 1 | 0 | 0 | 0 | 1 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 1 | 1 |
| 4 | 0 | 0 | 0 | 0 | 1 | 1 |
| 5 | 0 | 1 | 0 | 0 | 0 | 2 |
| **median** | 0 | 0 | 0 | 0 | 0 | 1 |

## Recal overlap (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 28.2 | 0 | 0 | 0 | 27.6 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 3 | 2.4 |
| 4 | 0 | 0 | 0 | 0 | 1.8 | 1.2 |
| 5 | 0 | 4.2 | 0 | 0 | 0 | 9.6 |
| **median** | 0 | 0 | 0 | 0 | 0 | 2.4 |

## Recal overlap vs the feed's true windows (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 28.9 | 0 | 0 | 0 | 33.3 |
| 2 | 0 | 0.1 | 0.1 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0.1 | 0 | 0 |
| 4 | 0 | 0 | 0.3 | 0 | 0 | 0 |
| 5 | 0.1 | 8.4 | 0 | 0 | 0 | 10.2 |
| **median** | 0 | 0.1 | 0 | 0 | 0 | 0 |

## QPU-only wait median (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 70.2 | 88.2 | 87.6 | 89.4 | 83.4 | 86.4 |
| 2 | 24.9 | 24.6 | 24.9 | 19.2 | 30.3 | 29.4 |
| 3 | 71.4 | 72.6 | 72 | 73.2 | 84 | 84 |
| 4 | 1.8 | 1.8 | 1.8 | 2.4 | 0 | 0.6 |
| 5 | 2.1 | 30 | 51.9 | 56.1 | 2.4 | 2.1 |
| **median** | 24.9 | 30 | 51.9 | 56.1 | 30.3 | 29.4 |

## QPU-only wait p95 (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 230.4 | 230.4 | 230.4 | 231 | 245.4 | 244.8 |
| 2 | 223.2 | 223.8 | 223.8 | 219 | 228 | 227.4 |
| 3 | 250.8 | 250.8 | 250.8 | 251.4 | 256.8 | 256.8 |
| 4 | 168.7 | 174 | 174.6 | 174.6 | 176.4 | 176.4 |
| 5 | 210 | 213 | 210 | 265.2 | 222 | 222 |
| **median** | 223.2 | 223.8 | 223.8 | 231 | 228 | 227.4 |

## Hybrid wait p95 (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 186.6 | 186.6 | 186.6 | 367.8 | 189.6 | 190.2 |
| 2 | 127.2 | 127.2 | 127.8 | 127.2 | 135 | 135 |
| 3 | 222 | 215.4 | 215.4 | 216 | 219.6 | 219.6 |
| 4 | 112.8 | 118.2 | 118.8 | 119.4 | 120.6 | 121.2 |
| 5 | 210 | 210 | 210 | 358.2 | 222.6 | 222.6 |
| **median** | 186.6 | 186.6 | 186.6 | 216 | 189.6 | 190.2 |

## Classical wait p95 (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 |
| 2 | 1.2 | 0.6 | 0.6 | 0.6 | 0 | 0.6 |
| 3 | 1.8 | 1.2 | 1.8 | 1.2 | 0.6 | 0.6 |
| 4 | 1.8 | 1.8 | 0.6 | 0.6 | 0.6 | 0.6 |
| 5 | 0.6 | 1.2 | 0.6 | 1.8 | 0.6 | 0.6 |
| **median** | 1.2 | 1.2 | 0.6 | 1.2 | 0.6 | 0.6 |

## Completion p95 (feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 224.4 | 224.4 | 224.4 | 226.8 | 237.6 | 228.6 |
| 2 | 183 | 183 | 183.6 | 177.6 | 191.4 | 191.4 |
| 3 | 291.6 | 285.6 | 285 | 286.2 | 289.8 | 289.8 |
| 4 | 163.8 | 166.2 | 160.8 | 162 | 178.2 | 191.4 |
| 5 | 240 | 245.4 | 245.4 | 336 | 247.8 | 247.8 |
| **median** | 224.4 | 224.4 | 224.4 | 226.8 | 237.6 | 228.6 |

## Unannounced drift recals that started during the run (both QPUs)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 4 | 4 | 0 | 0 | 4 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 1 | 1 | 0 | 0 | 1 |
| 5 | 0 | 2 | 2 | 0 | 0 | 2 |
| **median** | 0 | 1 | 1 | 0 | 0 | 1 |

## Announced drift recals that started during the run (B1 only)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 4 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 1 | 0 | 0 |
| 5 | 0 | 0 | 0 | 2 | 0 | 0 |
| **median** | 0 | 0 | 0 | 1 | 0 | 0 |

## Announced quick/full recals that started during the run

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 4 | 4 | 4 | 6 | 4 | 4 |
| 2 | 6 | 6 | 6 | 6 | 6 | 6 |
| 3 | 6 | 6 | 6 | 6 | 6 | 6 |
| 4 | 6 | 6 | 6 | 6 | 6 | 6 |
| 5 | 6 | 6 | 6 | 6 | 6 | 6 |
| **median** | 6 | 6 | 6 | 6 | 6 | 6 |

## QPU time paused by a recal, any kind (fraction of the run's feed time)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0.128 | 0.2 | 0.201 | 0.208 | 0.128 | 0.201 |
| 2 | 0.146 | 0.147 | 0.147 | 0.147 | 0.146 | 0.147 |
| 3 | 0.139 | 0.139 | 0.14 | 0.139 | 0.14 | 0.14 |
| 4 | 0.145 | 0.161 | 0.162 | 0.162 | 0.144 | 0.157 |
| 5 | 0.156 | 0.191 | 0.191 | 0.179 | 0.156 | 0.19 |
| **median** | 0.14 | 0.16 | 0.16 | 0.16 | 0.14 | 0.16 |

## Overlap from drift recals (true windows, feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 28.9 | 0 | 0 | 0 | 33.3 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 8.4 | 0 | 0 | 0 | 10.2 |
| **median** | 0 | 0 | 0 | 0 | 0 | 0 |

## Overlap from announced quick/full recals (true windows, feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0.1 | 0.1 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0.1 | 0 | 0 |
| 4 | 0 | 0 | 0.3 | 0 | 0 | 0 |
| 5 | 0.1 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 | 0 |

## Error ratio at job start, median over QPU/hybrid jobs (ground truth)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 1.1768 | 1.1738 | 1.1125 | – | 1.1997 |
| 2 | – | 1.0945 | 1.0954 | 1.082 | – | 1.0925 |
| 3 | – | 1.1203 | 1.1192 | 1.136 | – | 1.1109 |
| 4 | – | 1.0487 | 1.0539 | 1.0444 | – | 1.0584 |
| 5 | – | 1.1299 | 1.0526 | 1.0536 | – | 1.1451 |
| **median** | – | 1.12 | 1.1 | 1.08 | – | 1.11 |

## Error ratio at job start, median, starts corrected for 1 s sacct resolution (see the last section)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 1.1768 | 1.1738 | 1.1125 | – | 1.1997 |
| 2 | – | 1.087 | 1.0878 | 1.082 | – | 1.0925 |
| 3 | – | 1.1203 | 1.1192 | 1.1207 | – | 1.1109 |
| 4 | – | 1.0487 | 1.0425 | 1.0444 | – | 1.0584 |
| 5 | – | 1.1299 | 1.0526 | 1.0536 | – | 1.1451 |
| **median** | – | 1.12 | 1.09 | 1.08 | – | 1.11 |

## Error ratio at job start, p95 (ground truth)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 1.4553 | 1.4645 | 1.3598 | – | 1.4558 |
| 2 | – | 1.4372 | 1.6294 | 1.4145 | – | 1.4128 |
| 3 | – | 1.3611 | 1.3602 | 1.3603 | – | 1.3569 |
| 4 | – | 1.3653 | 1.3627 | 1.3496 | – | 1.3632 |
| 5 | – | 1.4468 | 1.2974 | 1.284 | – | 1.4445 |
| **median** | – | 1.44 | 1.36 | 1.36 | – | 1.41 |

## Error ratio at job start, p95, starts corrected for 1 s sacct resolution

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 1.4553 | 1.4645 | 1.3598 | – | 1.4558 |
| 2 | – | 1.4137 | 1.4144 | 1.4145 | – | 1.4128 |
| 3 | – | 1.3611 | 1.3602 | 1.3603 | – | 1.3569 |
| 4 | – | 1.3653 | 1.3459 | 1.3496 | – | 1.3632 |
| 5 | – | 1.4468 | 1.2974 | 1.284 | – | 1.4445 |
| **median** | – | 1.41 | 1.36 | 1.36 | – | 1.41 |

## Mean error ratio over a job's run, mean over jobs (ground truth, sampled each feed min)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 1.2167 | 1.2039 | 1.1539 | – | 1.2357 |
| 2 | – | 1.1363 | 1.1372 | 1.1339 | – | 1.141 |
| 3 | – | 1.1663 | 1.1656 | 1.1657 | – | 1.1548 |
| 4 | – | 1.1256 | 1.1119 | 1.1088 | – | 1.1291 |
| 5 | – | 1.1894 | 1.1461 | 1.1316 | – | 1.2103 |
| **median** | – | 1.17 | 1.15 | 1.13 | – | 1.15 |

## Fraction of QPU/hybrid jobs started above Q = 1 + T/2 (ground truth)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 0.3125 | 0.3125 | 0.1875 | – | 0.3438 |
| 2 | – | 0.2105 | 0.2105 | 0.1579 | – | 0.1579 |
| 3 | – | 0.2083 | 0.2083 | 0.2083 | – | 0.1667 |
| 4 | – | 0.1852 | 0.1852 | 0.1481 | – | 0.1852 |
| 5 | – | 0.2857 | 0.1905 | 0.1905 | – | 0.3333 |
| **median** | – | 0.21 | 0.21 | 0.19 | – | 0.19 |

## Fraction of QPU/hybrid jobs started above Q, starts corrected for 1 s sacct resolution

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | 0.3125 | 0.3125 | 0.1875 | – | 0.3438 |
| 2 | – | 0.1579 | 0.1579 | 0.1579 | – | 0.1579 |
| 3 | – | 0.2083 | 0.2083 | 0.2083 | – | 0.1667 |
| 4 | – | 0.1852 | 0.1481 | 0.1481 | – | 0.1852 |
| 5 | – | 0.2857 | 0.1905 | 0.1905 | – | 0.3333 |
| **median** | – | 0.21 | 0.19 | 0.19 | – | 0.19 |

## Jobs the gate kept held at least once

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 11 | 12 | 16 | 16 | 0 | 0 |
| 2 | 10 | 10 | 10 | 10 | 0 | 0 |
| 3 | 10 | 10 | 10 | 10 | 0 | 0 |
| 4 | 8 | 8 | 9 | 9 | 0 | 0 |
| 5 | 9 | 10 | 12 | 14 | 0 | 0 |
| **median** | 10 | 10 | 10 | 10 | 0 | 0 |

## Gate releases

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 32 | 32 | 33 | 33 | 0 | 0 |
| 2 | 20 | 20 | 20 | 20 | 0 | 0 |
| 3 | 25 | 25 | 25 | 25 | 0 | 0 |
| 4 | 27 | 27 | 27 | 27 | 0 | 0 |
| 5 | 21 | 22 | 22 | 22 | 0 | 0 |
| **median** | 25 | 25 | 25 | 25 | 0 | 0 |

## Gate re-holds

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 1 | 1 | 0 | 0 |
| 2 | 1 | 1 | 1 | 1 | 0 | 0 |
| 3 | 1 | 1 | 1 | 1 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 1 | 1 | 1 | 0 | 0 |
| **median** | 0 | 1 | 1 | 1 | 0 | 0 |

## Jobs held by the drift rule alone (recomputed from the gate log; approximate)

| Seed | E0 predictive-pinned (26.11.0) | A1-pp-hidden (26.11.0) | A2-pp-drift (26.11.0) | B1-pp-announced (26.11.0) | E0 reservations-hres (26.11.0) | A3-rh-hidden (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | – | – | 4 | – | – | – |
| 2 | – | – | 0 | – | – | – |
| 3 | – | – | 0 | – | – | – |
| 4 | – | – | 1 | – | – | – |
| 5 | – | – | 2 | – | – | – |
| **median** | – | – | 1 | – | – | – |

## Trade vs A2-pp-drift (ratio extra/saved; saved / extra in feed min)

| Seed | A1-pp-hidden (26.11.0) |
|---|---|
| 1 | 2.7 (28.2 / 77.4) |
| 2 | n/a: A2-pp-drift waits less (0 / -12) |
| 3 | n/a: A2-pp-drift waits less (0 / 0) |
| 4 | n/a: no overlap saved (0 / 147.6) |
| 5 | 30.6 (4.2 / 128.4) |
| **median ratio** (seeds where defined) | 16.65 (n=2; excludes seeds 2 and 3, where A2-pp-drift waited less) |

## Trade vs B1-pp-announced (ratio extra/saved; saved / extra in feed min)

| Seed | A1-pp-hidden (26.11.0) |
|---|---|
| 1 | 12.7 (28.2 / 359.4) |
| 2 | n/a: B1-pp-announced waits less (0 / -48.6) |
| 3 | n/a: B1-pp-announced waits less (0 / -12.6) |
| 4 | n/a: no overlap saved (0 / 153) |
| 5 | 214.6 (4.2 / 901.2) |
| **median ratio** (seeds where defined) | 113.65 (n=2; excludes seeds 2 and 3, where B1-pp-announced waited less) |

## Job starts corrected for 1 s sacct resolution

Rule (the "corrected" rows): a QPU/hybrid job whose start, mapped to feed time, falls inside a true recal window of its QPU with at most 36 feed s (one wall second) left is evaluated at the recal's end + 1 s. sacct starts have 1 s resolution, and the error ratio keeps growing during a recal and resets only at its end, so such a start can show the pre-reset ratio although the job started after the reset. The raw rows are kept. Gate release and QPU_IN are the wall times logged by the loop (transitions.log), where present.

| Run | Job | QPU | sacct start (wall) | Mapped start (feed) | Recal true end (feed) | Feed s before end | QPU_IN (wall) | Gate release (wall) | Ratio raw → corrected |
|---|---|---|---|---|---|---|---|---|---|
| A1-pp-hidden/seed2 | qpu-035 (8379) | qpu0 | 02:31:10 | 19:19:30 | 19:19:37 (quick) | 7.0 | 02:31:10 | 02:31:10 | 1.4372 → 1.0 |
| A2-pp-drift/seed2 | hybrid-007 (8389) | qpu0 | 02:43:52 | 06:05:44 | 06:05:47 (full) | 3.0 | 02:43:52 | 02:43:52 | 1.6294 → 1.0 |
| A2-pp-drift/seed4 | qpu-035 (8580) | qpu1 | 05:27:19 | 18:13:27 | 18:13:48 (quick) | 21.0 | 05:27:19 | 05:27:19 | 1.573 → 1.0 |
| B1-pp-announced/seed3 | qpu-008 (8996) | qpu0 | 14:48:55 | 04:41:14 | 04:41:21 (full) | 7.0 | 14:48:55 | 14:48:55 | 1.1706 → 1.0 |
