# Step 2: reservations + live status, tighter time limits, announcement lead time (simulated)

Everything is **simulated**: QPUs are HRES licenses (and GRES counters) on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). Drift, the recal schedule and cadence, job times, the forecast-error parameters, the time-limit rules and the announcement lead times are **assumptions**. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, rate 1.5/min, DRAIN_MIN 15, 10 s poll, and the same job manifest as results/static/seed<N>/ (TIGHT runs: the same jobs, only the time limits differ).

**Slurm 26.11.0** for every run here (`CLUSTER_ENV_FILE=.env.26.11`); the version is in each column header. A run that failed one of summarize.py's sanity checks is marked ‡ and listed under its table. Columns from PR #10 (reservations, predictive, predictive-pinned, reactive at the current limits and full announcement) are read from its run directories, not re-run.

**reservations-hres** = reservations + live status: the same per-job license requests and license-only reservations from the published schedule as reservations, with the vendor HRES plugin ON (resources.yaml), so a QPU the feed reports paused also blocks new license jobs (HRESDisabled). The plugin notices a status change on its 10 s maintenance cycle (11–14 s wall, about 7–8 feed min, in the 2026-12-03 check). reservations runs the same licenses without the plugin.

- **Overlap rows** as in pinned_forecast_table.md: the PR #5 metric (poll-time windows) and the overlap with the feed's true windows (job times mapped to feed time through queue.log; 1 s sacct resolution = 0.6 feed min), split by recal type.
- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).
- **Trade vs X** = (extra QPU+hybrid wait X adds) / (recal overlap it saves, PR #5 metric), per seed; only defined where X both saves overlap and adds wait. It isn't a cost model.
- n = 5 seeds, and each E2/E3 run has only 2 on-demand recals (one per QPU), so many differences are within noise.

## Block A: reservations + live status, scenarios E0–E3 (simulated; parameters are assumptions)

- **E0** (FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0): exact forecast (control)
- **E1** (FORECAST_ERR_MIN=60, ONDEMAND_PER_DAY=0): announced recals shifted, published start = true start + U(-60, +60) feed min
- **E2** (FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=1): one unannounced 40 min on-demand recal per QPU per simulated day, exact announced schedule
- **E3** (FORECAST_ERR_MIN=60, ONDEMAND_PER_DAY=1): shifted announced recals (±60 feed min) + one on-demand recal per QPU per day

*Pinning: reservations, reservations-hres and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin license in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism.*

### A E0: exact forecast (control) (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 3 | 0 | 0 | 0 | 3 |
| 2 | 0 | 0 | 0 | 0 | 2 |
| 3 | 2 | 1 | 0 | 0 | 2 |
| 4 | 1 | 1 | 0 | 0 | 1 |
| 5 | 2 | 0 | 0 | 0 | 2 |
| **median** | 2 | 0 | 0 | 0 | 2 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 7.2 | 0 | 0 | 0 | 63 |
| 2 | 0 | 0 | 0 | 0 | 60.6 |
| 3 | 7.2 | 3 | 0 | 0 | 106.2 |
| 4 | 4.2 | 1.8 | 0 | 0 | 26.4 |
| 5 | 7.2 | 0 | 0 | 0 | 37.8 |
| **median** | 7.2 | 0 | 0 | 0 | 60.6 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0.3 | 0 | 0 | 0 | 72.3 |
| 2 | 0 | 0 | 0 | 0 | 68.2 |
| 3 | 0 | 0 | 0 | 0 | 106.8 |
| 4 | 0.2 | 0 | 0 | 0 | 29.4 |
| 5 | 0.3 | 0 | 0 | 0.1 | 45.7 |
| **median** | 0.2 | 0 | 0 | 0 | 68.2 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 70.8 | 83.4 | 1.8 | 70.2 | 0 |
| 2 | 25.8 | 30.3 | 1.8 | 24.9 | 0 |
| 3 | 77.4 | 84 | 26.4 | 71.4 | 1.2 |
| 4 | 0 | 0 | 1.8 | 1.8 | 0 |
| 5 | 2.1 | 2.4 | 14.1 | 2.1 | 0.6 |
| **median** | 25.8 | 30.3 | 1.8 | 24.9 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 231 | 245.4 | 115.8 | 230.4 | 75.6 |
| 2 | 229.2 | 228 | 78 | 223.2 | 31.8 |
| 3 | 257.4 | 256.8 | 135.6 | 250.8 | 31.2 |
| 4 | 175.8 | 176.4 | 33.6 | 168.7 | 14.4 |
| 5 | 223.2 | 222 | 169.8 | 210 | 84.6 |
| **median** | 229.2 | 228 | 115.8 | 223.2 | 31.8 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 183.6 | 189.6 | 147 | 186.6 | 13.8 |
| 2 | 126 | 135 | 70.8 | 127.2 | 41.4 |
| 3 | 219.6 | 219.6 | 150 | 222 | 45.6 |
| 4 | 120.6 | 120.6 | 21.6 | 112.8 | 11.4 |
| 5 | 222.6 | 222.6 | 124.8 | 210 | 1.2 |
| **median** | 183.6 | 189.6 | 124.8 | 186.6 | 13.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 12 | 1.2 | 1.2 |
| 2 | 0.6 | 0 | 16.2 | 1.2 | 14.4 |
| 3 | 1.2 | 0.6 | 16.2 | 1.8 | 12 |
| 4 | 1.8 | 0.6 | 1.8 | 1.8 | 1.2 |
| 5 | 0.6 | 0.6 | 1.2 | 0.6 | 6 |
| **median** | 1.2 | 0.6 | 12 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 223.8 | 237.6 | 171.6 | 224.4 | 111 |
| 2 | 179.4 | 191.4 | 129 | 183 | 118.2 |
| 3 | 289.8 | 289.8 | 212.4 | 291.6 | 144.6 |
| 4 | 165.6 | 178.2 | 117 | 163.8 | 117 |
| 5 | 247.2 | 247.8 | 172.8 | 240 | 92.4 |
| **median** | 223.8 | 237.6 | 171.6 | 224.4 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0.3 | 0 | 0 | 0 | 72.3 |
| 2 | 0 | 0 | 0 | 0 | 68.2 |
| 3 | 0 | 0 | 0 | 0 | 106.8 |
| 4 | 0.2 | 0 | 0 | 0 | 29.4 |
| 5 | 0.3 | 0 | 0 | 0.1 | 45.7 |
| **median** | 0.2 | 0 | 0 | 0 | 68.2 |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | n/a: predictive-pinned waits less (7.2 / -8.4) | n/a: predictive-pinned waits less (0 / -196.2) | 35.3 (63 / 2223) |
| 2 | n/a: predictive-pinned waits less (0 / -4.8) | n/a: predictive-pinned waits less (0 / -75) | 16.6 (60.6 / 1008.6) |
| 3 | 0.1 (7.2 / 0.6) | n/a: predictive-pinned waits less (3 / -210) | 18.7 (106.2 / 1989.6) |
| 4 | n/a: predictive-pinned waits less (4.2 / -17.9) | n/a: predictive-pinned waits less (1.8 / -88.1) | 22.2 (26.4 / 585.7) |
| 5 | n/a: predictive-pinned waits less (7.2 / -45) | n/a: predictive-pinned waits less (0 / -87) | 24.5 (37.8 / 927) |
| **median ratio** (seeds where defined) | 0.1 (n=1; excludes seeds 1 and 2 and 4 and 5, where predictive-pinned waited less) | – (n=0) | 22.2 (n=5) |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | n/a: predictive waits less (7.2 / -1435.8) | n/a: predictive waits less (0 / -1623.6) | 12.6 (63 / 795.6) |
| 2 | n/a: predictive waits less (0 / -753) | n/a: predictive waits less (0 / -823.2) | 4.3 (60.6 / 260.4) |
| 3 | n/a: predictive waits less (7.2 / -1301.4) | n/a: predictive waits less (3 / -1512) | 6.5 (106.2 / 687.6) |
| 4 | n/a: predictive waits less (4.2 / -505.2) | n/a: predictive waits less (1.8 / -575.4) | 3.7 (26.4 / 98.4) |
| 5 | n/a: predictive waits less (7.2 / -413.4) | n/a: predictive waits less (0 / -455.4) | 14.8 (37.8 / 558.6) |
| **median ratio** (seeds where defined) | – (n=0) | – (n=0) | 6.5 (n=5) |

### A E1: announced recals shifted, published start = true start + U(-60, +60) feed min (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 2 | 0 | 0 | 0 | 3 |
| 2 | 3 | 0 | 0‡ | 0 | 2 |
| 3 | 3 | 1 | 1 | 0 | 3 |
| 4 | 5 | 0 | 0 | 0 | 2 |
| 5 | 2 | 0 | 0 | 0 | 2 |
| **median** | 3 | 0 | 0 | 0 | 2 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 19.2 | 0 | 0 | 0 | 63 |
| 2 | 66 | 0 | 0‡ | 0 | 61.8 |
| 3 | 53.4 | 0.6 | 4.2 | 0 | 107.4 |
| 4 | 46.8 | 0 | 0 | 0 | 45 |
| 5 | 42.6 | 0 | 0 | 0 | 37.8 |
| **median** | 46.8 | 0 | 0 | 0 | 61.8 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 13.2 | 0 | 0 | 0 | 72.6 |
| 2 | 61.4 | 0 | 0‡ | 0 | 68.7 |
| 3 | 43.3 | 0 | 5.8 | 0 | 107.4 |
| 4 | 42.1 | 0 | 1.9 | 0 | 49.1 |
| 5 | 38 | 0 | 0 | 0 | 45.5 |
| **median** | 42.1 | 0 | 0 | 0 | 68.7 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 65.4 | 64.8 | 1.8 | 70.8 | 0 |
| 2 | 44.1 | 71.1 | 1.8‡ | 61.8 | 0 |
| 3 | 127.2 | 127.2 | 26.4 | 73.2 | 0.6 |
| 4 | 0 | 19.2 | 0 | 1.8 | 0 |
| 5 | 32.7 | 42.6 | 1.8 | 51.6 | 0.9 |
| **median** | 44.1 | 64.8 | 1.8 | 61.8 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 245.4 | 245.4 | 115.2 | 231 | 75.6 |
| 2 | 229.2 | 226.8 | 114‡ | 224.4 | 32.4 |
| 3 | 311.4 | 311.4 | 114.6 | 250.8 | 31.8 |
| 4 | 117 | 176.4 | 16.8 | 174.6 | 0.6 |
| 5 | 241.2 | 241.2 | 115.2 | 209.4 | 84.6 |
| **median** | 241.2 | 241.2 | 114.6 | 224.4 | 32.4 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 181.2 | 189.6 | 145.2 | 188.4 | 13.8 |
| 2 | 159 | 156.6 | 55.2‡ | 127.8 | 40.8 |
| 3 | 246 | 246.6 | 104.4 | 216 | 46.8 |
| 4 | 76.2 | 121.2 | 104.4 | 118.8 | 12 |
| 5 | 241.2 | 241.2 | 124.8 | 223.2 | 1.2 |
| **median** | 181.2 | 189.6 | 104.4 | 188.4 | 13.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 12 | 1.2 | 1.2 |
| 2 | 0.6 | 0.6 | 17.4‡ | 1.8 | 14.4 |
| 3 | 0.6 | 1.8 | 15.6 | 1.8 | 12 |
| 4 | 1.8 | 0.6 | 1.8 | 1.8 | 1.8 |
| 5 | 0.6 | 1.2 | 1.8 | 1.2 | 6 |
| **median** | 0.6 | 1.2 | 12 | 1.8 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 219 | 228 | 171 | 225 | 111 |
| 2 | 215.4 | 258.6 | 149.4‡ | 253.2 | 118.2 |
| 3 | 309.6 | 328.8 | 160.2 | 286.2 | 144.6 |
| 4 | 150.6 | 177.6 | 123 | 161.4 | 117 |
| 5 | 247.2 | 248.4 | 125.4 | 245.4 | 92.4 |
| **median** | 219 | 248.4 | 149.4 | 245.4 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0‡ | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 4.4 |
| 2 | 0 | 0 | 0‡ | 0 | 68.7 |
| 3 | 0 | 0 | 5.8 | 0 | 67.4 |
| 4 | 0 | 0 | 1.9 | 0 | 30.5 |
| 5 | 0 | 0 | 0 | 0 | 45.5 |
| **median** | 0 | 0 | 0 | 0 | 45.5 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 13.2 | 0 | 0 | 0 | 68.2 |
| 2 | 61.4 | 0 | 0‡ | 0 | 0 |
| 3 | 43.3 | 0 | 0 | 0 | 40 |
| 4 | 42.1 | 0 | 0 | 0 | 18.6 |
| 5 | 38 | 0 | 0 | 0 | 0 |
| **median** | 42.1 | 0 | 0 | 0 | 18.6 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0‡ | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | 12.9 (19.2 / 248.4) | n/a: no overlap saved (0 / 40.8) | 35.8 (63 / 2254.2) |
| 2 | n/a: predictive-pinned waits less (66 / -82.8) | n/a: predictive-pinned waits less (0 / -262.2) | 20.8 (61.8 / 1286.4) |
| 3 | n/a: predictive-pinned waits less (53.4 / -198) | n/a: predictive-pinned waits less (0.6 / -345.6) | 20.1 (107.4 / 2159.4) |
| 4 | n/a: predictive-pinned waits less (46.8 / -55.2) | n/a: predictive-pinned waits less (0 / -294) | 13.8 (45 / 620.4) |
| 5 | 9.4 (42.6 / 399.6) | n/a: no overlap saved (0 / 208.8) | 35.3 (37.8 / 1335.6) |
| **median ratio** (seeds where defined) | 11.15 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | – (n=0) | 20.8 (n=5) |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | n/a: predictive waits less (19.2 / -1201.2) | n/a: predictive waits less (0 / -1408.8) | 12.8 (63 / 804.6) |
| 2 | n/a: predictive waits less (66 / -1037.4) | n/a: predictive waits less (0 / -1216.8) | 5.4 (61.8 / 331.8) |
| 3 | n/a: predictive waits less (49.2 / -1687.8) | n/a: predictive waits less (-3.6 / -1835.4) | 6.5 (103.2 / 669.6) |
| 4 | n/a: predictive waits less (46.8 / -499.2) | n/a: predictive waits less (0 / -738) | 3.9 (45 / 176.4) |
| 5 | n/a: predictive waits less (42.6 / -636.6) | n/a: predictive waits less (0 / -827.4) | 7.9 (37.8 / 299.4) |
| **median ratio** (seeds where defined) | – (n=0) | – (n=0) | 6.5 (n=5) |

‡ A E1 predictive seed 2: failed check 3_classical_running_on_qpu_out_node (its values are kept; see DEVLOG).

### A E2: one unannounced 40 min on-demand recal per QPU per simulated day, exact announced schedule (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 8 | 1 | 1 | 1 | 3 |
| 2 | 1 | 0 | 0 | 0 | 2 |
| 3 | 3 | 2 | 1 | 1 | 4 |
| 4 | 5 | 3 | 1 | 1 | 3 |
| 5 | 3 | 2 | 0 | 2 | 2 |
| **median** | 3 | 2 | 1 | 1 | 3 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 45.6 | 12 | 42.6 | 4.8 | 63.6 |
| 2 | 0.6 | 0 | 0 | 0 | 61.2 |
| 3 | 36 | 31.8 | 27 | 27.6 | 166.8 |
| 4 | 22.8 | 15.6 | 12 | 6 | 50.4 |
| 5 | 67.8 | 64.8 | 0 | 58.8 | 37.8 |
| **median** | 36 | 15.6 | 12 | 6 | 61.2 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 36.6 | 15.6 | 40 | 10 | 73.4 |
| 2 | 0 | 0 | 0 | 0 | 68.1 |
| 3 | 28.9 | 29.4 | 29.6 | 30.2 | 173.9 |
| 4 | 19.9 | 19.8 | 17.3 | 10.7 | 55.2 |
| 5 | 66.5 | 65.8 | 0.1 | 64.4 | 45.2 |
| **median** | 28.9 | 19.8 | 17.3 | 10.7 | 68.1 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 45 | 76.2 | 2.4 | 81.6 | 0 |
| 2 | 26.4 | 29.7 | 2.1 | 24.6 | 0 |
| 3 | 79.8 | 84 | 25.2 | 70.2 | 7.2 |
| 4 | 0 | 0 | 1.8 | 2.4 | 0.6 |
| 5 | 2.7 | 1.5 | 6 | 28.5 | 0.9 |
| **median** | 26.4 | 29.7 | 2.4 | 28.5 | 0.6 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 231.6 | 244.8 | 115.2 | 232.8 | 75.6 |
| 2 | 229.2 | 227.4 | 79.8 | 223.2 | 31.8 |
| 3 | 258.6 | 256.8 | 130.8 | 247.2 | 34.3 |
| 4 | 177 | 176.4 | 94.2 | 168.6 | 1.2 |
| 5 | 223.2 | 222 | 169.8 | 212.4 | 84 |
| **median** | 229.2 | 227.4 | 115.2 | 223.2 | 34.3 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 183 | 190.2 | 147 | 189 | 16.8 |
| 2 | 125.4 | 135 | 72 | 126 | 40.8 |
| 3 | 219.6 | 220.8 | 151.2 | 222 | 46.2 |
| 4 | 121.2 | 120.6 | 22.2 | 113.4 | 11.4 |
| 5 | 222.6 | 222.6 | 125.4 | 210.6 | 1.2 |
| **median** | 183 | 190.2 | 125.4 | 189 | 16.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 13.8 | 1.2 | 2.4 |
| 2 | 0.6 | 0.6 | 13.2 | 0.6 | 9 |
| 3 | 0.6 | 1.8 | 16.2 | 1.8 | 12 |
| 4 | 0.6 | 0.6 | 1.8 | 0.6 | 1.8 |
| 5 | 0.6 | 0.6 | 1.2 | 1.2 | 6 |
| **median** | 0.6 | 0.6 | 13.2 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 216.6 | 228.6 | 166.2 | 228 | 111 |
| 2 | 180.6 | 191.4 | 130.2 | 181.8 | 118.8 |
| 3 | 289.8 | 290.4 | 214.2 | 292.2 | 144.6 |
| 4 | 161.4 | 190.8 | 117.6 | 164.4 | 117 |
| 5 | 247.2 | 247.2 | 168 | 241.2 | 92.4 |
| **median** | 216.6 | 228.6 | 166.2 | 228 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 36.5 | 15.6 | 40 | 10 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 28.9 | 29.4 | 29.6 | 30.2 | 35.5 |
| 4 | 19.8 | 19.8 | 17.3 | 10.7 | 6.6 |
| 5 | 66.5 | 65.8 | 0 | 64.4 | 0 |
| **median** | 28.9 | 19.8 | 17.3 | 10.7 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0.1 | 0 | 0 | 0 | 73.4 |
| 2 | 0 | 0 | 0 | 0 | 68.1 |
| 3 | 0 | 0 | 0 | 0 | 138.5 |
| 4 | 0.1 | 0 | 0 | 0 | 48.6 |
| 5 | 0 | 0 | 0.1 | 0 | 45.2 |
| **median** | 0 | 0 | 0 | 0 | 68.1 |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | 10.8 (40.8 / 440.4) | 17.5 (7.2 / 126) | 39.9 (58.8 / 2349) |
| 2 | n/a: predictive-pinned waits less (0.6 / -34.8) | n/a: predictive-pinned waits less (0 / -91.2) | 16 (61.2 / 982.2) |
| 3 | n/a: predictive-pinned waits less (8.4 / -31.8) | n/a: predictive-pinned waits less (4.2 / -238.8) | 13.8 (139.2 / 1922.4) |
| 4 | n/a: predictive-pinned waits less (16.8 / -1.8) | n/a: predictive-pinned waits less (9.6 / -114.6) | 13.4 (44.4 / 597) |
| 5 | 13.3 (9 / 119.4) | 14.6 (6 / 87.6) | n/a: no overlap saved (-21 / 1095.6) |
| **median ratio** (seeds where defined) | 12.05 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 16.05 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 14.9 (n=4) |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | n/a: predictive waits less (3 / -1208.4) | n/a: predictive waits less (-30.6 / -1522.8) | 33.3 (21 / 700.2) |
| 2 | n/a: predictive waits less (0.6 / -755.4) | n/a: predictive waits less (0 / -811.8) | 4.3 (61.2 / 261.6) |
| 3 | n/a: predictive waits less (9 / -1315.2) | n/a: predictive waits less (4.8 / -1522.2) | 4.6 (139.8 / 638.9) |
| 4 | n/a: predictive waits less (10.8 / -418.2) | n/a: predictive waits less (3.6 / -531) | 4.7 (38.4 / 180.6) |
| 5 | n/a: predictive waits less (67.8 / -465) | n/a: predictive waits less (64.8 / -496.8) | 13.5 (37.8 / 511.2) |
| **median ratio** (seeds where defined) | – (n=0) | – (n=0) | 4.7 (n=5) |

### A E3: shifted announced recals (±60 feed min) + one on-demand recal per QPU per day (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 8 | 1 | 1 | 1 | 4 |
| 2 | 3 | 0 | 0 | 0 | 2 |
| 3 | 4 | 2 | 2 | 1 | 4 |
| 4 | 7 | 2 | 2 | 1 | 3 |
| 5 | 3 | 1 | 0 | 1 | 2 |
| **median** | 4 | 1 | 1 | 1 | 3 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 70.2 | 1.8 | 42.6 | 4.8 | 66.6 |
| 2 | 59.4 | 0 | 0 | 0 | 61.2 |
| 3 | 78.6 | 28.8 | 34.8 | 27.6 | 167.4 |
| 4 | 52.2 | 13.8 | 13.8 | 6 | 51 |
| 5 | 90 | 42 | 0 | 36.6 | 37.8 |
| **median** | 70.2 | 13.8 | 13.8 | 6 | 61.2 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 62 | 5.3 | 40 | 5.3 | 76.9 |
| 2 | 55 | 0 | 0 | 0 | 68 |
| 3 | 69.8 | 29.5 | 37.7 | 30 | 174.9 |
| 4 | 51.5 | 19.2 | 19.4 | 12 | 55.8 |
| 5 | 78.5 | 40 | 0 | 40.1 | 45.4 |
| **median** | 62 | 19.2 | 19.4 | 12 | 68 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 73.2 | 85.8 | 1.8 | 82.2 | 0 |
| 2 | 46.8 | 73.8 | 2.7 | 60.3 | 0 |
| 3 | 126.6 | 127.2 | 26.4 | 82.8 | 6.6 |
| 4 | 0.6 | 19.8 | 1.8 | 1.8 | 0 |
| 5 | 31.5 | 42.6 | 2.1 | 51.3 | 0.9 |
| **median** | 46.8 | 73.8 | 2.1 | 60.3 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 231.6 | 245.4 | 115.2 | 232.8 | 75 |
| 2 | 229.2 | 229.2 | 114.6 | 220.2 | 31.8 |
| 3 | 311.4 | 310.8 | 111 | 246.6 | 34.3 |
| 4 | 116.4 | 176.4 | 94.2 | 168.6 | 0.6 |
| 5 | 240.6 | 240.6 | 114 | 211.2 | 84.6 |
| **median** | 231.6 | 240.6 | 114 | 220.2 | 34.3 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 181.2 | 189.6 | 147 | 188.4 | 15 |
| 2 | 160.2 | 157.2 | 57 | 128.4 | 40.8 |
| 3 | 246 | 246.6 | 108.6 | 219.6 | 46.2 |
| 4 | 76.2 | 121.2 | 22.8 | 113.4 | 11.4 |
| 5 | 240.6 | 240.6 | 124.8 | 218.4 | 1.2 |
| **median** | 181.2 | 189.6 | 108.6 | 188.4 | 15 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 1.8 | 1.2 | 8.4 | 1.2 | 2.4 |
| 2 | 0.6 | 0.6 | 13.2 | 1.2 | 9 |
| 3 | 0.6 | 1.2 | 16.8 | 0.6 | 12 |
| 4 | 0.6 | 0.6 | 1.8 | 0.6 | 1.8 |
| 5 | 1.2 | 0.6 | 1.2 | 1.2 | 6 |
| **median** | 0.6 | 0.6 | 8.4 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 225 | 228 | 168.6 | 226.8 | 110.4 |
| 2 | 216.6 | 265.2 | 150.6 | 253.8 | 118.2 |
| 3 | 311.4 | 329.4 | 160.8 | 289.8 | 144.6 |
| 4 | 150.6 | 190.8 | 118.2 | 165.6 | 117 |
| 5 | 247.2 | 247.8 | 126.6 | 241.2 | 92.4 |
| **median** | 225 | 247.8 | 150.6 | 241.2 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 53.9 | 5.3 | 40 | 5.3 | 4.2 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 28.9 | 29.5 | 29.4 | 30 | 35.5 |
| 4 | 11.5 | 19.2 | 16.8 | 12 | 7.2 |
| 5 | 40 | 40 | 0 | 40 | 0 |
| **median** | 28.9 | 19.2 | 16.8 | 12 | 4.2 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 4.2 |
| 2 | 0 | 0 | 0 | 0 | 68 |
| 3 | 0 | 0 | 8.3 | 0 | 99.5 |
| 4 | 0 | 0 | 2.6 | 0 | 30 |
| 5 | 0 | 0 | 0 | 0 | 45.4 |
| **median** | 0 | 0 | 0 | 0 | 45.4 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 8.1 | 0 | 0 | 0 | 68.5 |
| 2 | 55 | 0 | 0 | 0 | 0 |
| 3 | 41 | 0 | 0 | 0 | 40 |
| 4 | 40 | 0 | 0 | 0 | 18.6 |
| 5 | 38.5 | 0 | 0 | 0.1 | 0 |
| **median** | 40 | 0 | 0 | 0 | 18.6 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | 2.7 (65.4 / 178.8) | n/a: predictive-pinned waits less (-3 / -132) | 38 (61.8 / 2349) |
| 2 | n/a: predictive-pinned waits less (59.4 / -123) | n/a: predictive-pinned waits less (0 / -304.2) | 20.6 (61.2 / 1261.8) |
| 3 | n/a: predictive-pinned waits less (51 / -183.6) | n/a: predictive-pinned waits less (1.2 / -346.2) | 15.3 (139.8 / 2144.9) |
| 4 | n/a: predictive-pinned waits less (46.2 / -73.2) | n/a: predictive-pinned waits less (7.8 / -339) | 13.4 (45 / 603.6) |
| 5 | 6.8 (53.4 / 364.2) | 35 (5.4 / 189) | 1096 (1.2 / 1315.2) |
| **median ratio** (seeds where defined) | 4.75 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 35 (n=1; excludes seeds 1 and 2 and 3 and 4, where predictive-pinned waited less) | 20.6 (n=5) |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reservations-hres (26.11.0) | reactive (26.11.0) |
|---|---|---|---|
| 1 | n/a: predictive waits less (27.6 / -1418.4) | n/a: predictive waits less (-40.8 / -1729.2) | 31.3 (24 / 751.8) |
| 2 | n/a: predictive waits less (59.4 / -1034.4) | n/a: predictive waits less (0 / -1215.6) | 5.7 (61.2 / 350.4) |
| 3 | n/a: predictive waits less (43.8 / -1686) | n/a: predictive waits less (-6 / -1848.6) | 4.8 (132.6 / 642.5) |
| 4 | n/a: predictive waits less (38.4 / -465) | n/a: predictive waits less (0 / -730.8) | 5.7 (37.2 / 211.8) |
| 5 | n/a: predictive waits less (90 / -619.2) | n/a: predictive waits less (42 / -794.4) | 8.8 (37.8 / 331.8) |
| **median ratio** (seeds where defined) | – (n=0) | – (n=0) | 5.7 (n=5) |

## Block B: time limits, current vs TIGHT, under E1 (simulated; the limit rules are assumptions)

- **current**: limit_s = ceil(hold_s · 1.5) + 30 (PR #10 runs; reservations-hres from Block A).
- **TIGHT**: limit_s = ceil(hold_s · 1.1) + 10. Slurm 26.11.0 rounds every limit up to whole minutes, so 60 s is the shortest effective limit (results/step2/timelimit/step0_26.11.0.log).
- E1: announced recals shifted, published start = true start + U(-60, +60) feed min (an assumption).
- **Margin** = published start of the job's next recal − the job's end, over QPU/hybrid jobs that ended before that recal's true start (feed min; negative = ended after the published start, before a recal that came late).

*Pinning: reservations, reservations-hres and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin license in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism.*

### Recal-overlap jobs

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 3 | 3 |
| 2 | 3 | 3 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 2 | 2 |
| 3 | 3 | 4 | 1 | 2 | 1 | 2 | 0 | 1 | 3 | 2 |
| 4 | 5 | 6 | 0 | 1 | 0 | 0 | 0 | 0 | 2 | 2 |
| 5 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 2 |
| **median** | 3 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 2 |

### Recal overlap (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 19.2 | 17.4 | 0 | 0 | 0 | 0 | 0 | 0 | 63 | 63 |
| 2 | 66 | 65.4 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 61.8 | 60.6 |
| 3 | 53.4 | 48.6 | 0.6 | 28.2 | 4.2 | 19.8 | 0 | 18.6 | 107.4 | 106.2 |
| 4 | 46.8 | 60.6 | 0 | 1.8 | 0 | 0 | 0 | 0 | 45 | 45 |
| 5 | 42.6 | 33 | 0 | 0 | 0 | 0 | 0 | 0 | 37.8 | 37.8 |
| **median** | 46.8 | 48.6 | 0 | 0 | 0 | 0 | 0 | 0 | 61.8 | 60.6 |

### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 13.2 | 12 | 0 | 0.9 | 0 | 0 | 0 | 0 | 72.6 | 74.1 |
| 2 | 61.4 | 61.4 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 68.7 | 68.2 |
| 3 | 43.3 | 42.3 | 0 | 29 | 5.8 | 27 | 0 | 19.8 | 107.4 | 107.7 |
| 4 | 42.1 | 56.4 | 0 | 0 | 1.9 | 1.9 | 0 | 0 | 49.1 | 49.4 |
| 5 | 38 | 30.1 | 0 | 0 | 0 | 0 | 0 | 0 | 45.5 | 46.5 |
| **median** | 42.1 | 42.3 | 0 | 0 | 0 | 0 | 0 | 0 | 68.7 | 68.2 |

### QPU-only wait median (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 65.4 | 1.2 | 64.8 | 1.2 | 1.8 | 3 | 70.8 | 2.4 | 0 | 0.6 |
| 2 | 44.1 | 43.5 | 71.1 | 47.7 | 1.8‡ | 1.8‡ | 61.8 | 38.1 | 0 | 0.3 |
| 3 | 127.2 | 25.8 | 127.2 | 25.8 | 26.4 | 7.8 | 73.2 | 18 | 0.6 | 1.2 |
| 4 | 0 | 0 | 19.2 | 4.2 | 0 | 1.8 | 1.8 | 1.8 | 0 | 0 |
| 5 | 32.7 | 1.2 | 42.6 | 9.3 | 1.8 | 3 | 51.6 | 23.7 | 0.9 | 0.9 |
| **median** | 44.1 | 1.2 | 64.8 | 9.3 | 1.8 | 3 | 61.8 | 18 | 0 | 0.6 |

### QPU-only wait p95 (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 245.4 | 110.4 | 245.4 | 117.6 | 115.2 | 138.6 | 231 | 138.6 | 75.6 | 75.6 |
| 2 | 229.2 | 165.6 | 226.8 | 234 | 114‡ | 114.6‡ | 224.4 | 217.8 | 32.4 | 31.8 |
| 3 | 311.4 | 223.8 | 311.4 | 251.4 | 114.6 | 96.6 | 250.8 | 238.8 | 31.8 | 32.4 |
| 4 | 117 | 117 | 176.4 | 176.4 | 16.8 | 14.4 | 174.6 | 174.6 | 0.6 | 0.6 |
| 5 | 241.2 | 241.2 | 241.2 | 240.6 | 115.2 | 114 | 209.4 | 210 | 84.6 | 84.6 |
| **median** | 241.2 | 165.6 | 241.2 | 234 | 114.6 | 114 | 224.4 | 210 | 32.4 | 32.4 |

### Hybrid wait p95 (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 181.2 | 85.2 | 189.6 | 85.2 | 145.2 | 90 | 188.4 | 88.8 | 13.8 | 14.4 |
| 2 | 159 | 159 | 156.6 | 157.2 | 55.2‡ | 56.4‡ | 127.8 | 127.8 | 40.8 | 41.4 |
| 3 | 246 | 246 | 246.6 | 246 | 104.4 | 106.8 | 216 | 217.2 | 46.8 | 45.6 |
| 4 | 76.2 | 76.2 | 121.2 | 120.6 | 104.4 | 22.8 | 118.8 | 118.8 | 12 | 12 |
| 5 | 241.2 | 241.2 | 241.2 | 240.6 | 124.8 | 124.8 | 223.2 | 210 | 1.2 | 1.2 |
| **median** | 181.2 | 159 | 189.6 | 157.2 | 104.4 | 90 | 188.4 | 127.8 | 13.8 | 14.4 |

### Classical wait p95 (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 1.2 | 1.2 | 12 | 12.6 | 1.2 | 1.2 | 1.2 | 1.2 |
| 2 | 0.6 | 0.6 | 0.6 | 0.6 | 17.4‡ | 16.2‡ | 1.8 | 0.6 | 14.4 | 14.4 |
| 3 | 0.6 | 1.2 | 1.8 | 0.6 | 15.6 | 13.8 | 1.8 | 0.6 | 12 | 12 |
| 4 | 1.8 | 1.8 | 0.6 | 0.6 | 1.8 | 1.8 | 1.8 | 1.8 | 1.8 | 1.8 |
| 5 | 0.6 | 0.6 | 1.2 | 0.6 | 1.8 | 1.8 | 1.2 | 1.2 | 6 | 6 |
| **median** | 0.6 | 1.2 | 1.2 | 0.6 | 12 | 12.6 | 1.8 | 1.2 | 6 | 6 |

### Completion p95 (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 219 | 141.6 | 228 | 144.6 | 171 | 147 | 225 | 146.4 | 111 | 111 |
| 2 | 215.4 | 201 | 258.6 | 213.6 | 149.4‡ | 150.6‡ | 253.2 | 178.8 | 118.2 | 118.2 |
| 3 | 309.6 | 272.4 | 328.8 | 300.6 | 160.2 | 156.6 | 286.2 | 286.8 | 144.6 | 144.6 |
| 4 | 150.6 | 150.6 | 177.6 | 177.6 | 123 | 118.2 | 161.4 | 163.8 | 117 | 117 |
| 5 | 247.2 | 102 | 248.4 | 111.6 | 125.4 | 92.4 | 245.4 | 150.6 | 92.4 | 92.4 |
| **median** | 219 | 150.6 | 248.4 | 177.6 | 149.4 | 147 | 245.4 | 163.8 | 117 | 117 |

### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 1 | 0 | 0.9 | 0 | 0 | 0 | 0 | 4.4 | 4.5 |
| 2 | 0 | 0 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 68.7 | 68.2 |
| 3 | 0 | 19.9 | 0 | 19.4 | 5.8 | 27 | 0 | 19.8 | 67.4 | 67.7 |
| 4 | 0 | 16.2 | 0 | 0 | 1.9 | 1.9 | 0 | 0 | 30.5 | 30.8 |
| 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 45.5 | 46.5 |
| **median** | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 45.5 | 46.5 |

### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 13.2 | 11 | 0 | 0 | 0 | 0 | 0 | 0 | 68.2 | 69.6 |
| 2 | 61.4 | 61.4 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 0 | 0 |
| 3 | 43.3 | 22.4 | 0 | 9.6 | 0 | 0 | 0 | 0 | 40 | 40 |
| 4 | 42.1 | 40.2 | 0 | 0 | 0 | 0 | 0 | 0 | 18.6 | 18.6 |
| 5 | 38 | 30.1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| **median** | 42.1 | 30.1 | 0 | 0 | 0 | 0 | 0 | 0 | 18.6 | 18.6 |

### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

### Margin to the next published recal start, median over QPU/hybrid jobs that ended before it (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 202.8 | 202.2 | 211.6 | 196.6 | 224.4 | 286.4 | 233.4 | 217.7 | 216.5 | 215.8 |
| 2 | 235.6 | 227.7 | 269.4 | 269.4 | 225.3‡ | 223.9‡ | 289.4 | 281.4 | 210.3 | 210.1 |
| 3 | 150 | 145.6 | 162.1 | 146.8 | 180.4 | 159.1 | 191.6 | 156.1 | 141.6 | 141.4 |
| 4 | 220.7 | 221 | 254.4 | 252.7 | 203.7 | 163.5 | 267.5 | 265.7 | 197.4 | 197.1 |
| 5 | 176.9 | 146.6 | 192.2 | 162.4 | 162.7 | 156.2 | 221.6 | 193.8 | 160.1 | 159.6 |
| **median** | 202.8 | 202.2 | 211.6 | 196.6 | 203.7 | 163.5 | 233.4 | 217.7 | 197.4 | 197.1 |

### Margin to the next published recal start, p5 (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 49.13 | 37.18 | 49.03 | 37.28 | 57.07 | 41.63 | 59.13 | 40.9 | 43.1 | 41.8 |
| 2 | 73.23 | 57.02 | 73.32 | 58.22 | 55.62‡ | 59.57‡ | 73.05 | 69.75 | -13.28 | -14.67 |
| 3 | 74.58 | 45.05 | 75.17 | 44.98 | 77.13 | 26.62 | 102.32 | 45.27 | -4.38 | -4.65 |
| 4 | 66.18 | 66.17 | 66.13 | 66.17 | 54.77 | 51.98 | 66.47 | 66.45 | 2.45 | 1.55 |
| 5 | 43.38 | 16.98 | 60.02 | 43.55 | 65.72 | 57.08 | 59.78 | 59.52 | 17.05 | 16.52 |
| **median** | 66.18 | 45.05 | 66.13 | 44.98 | 57.07 | 51.98 | 66.47 | 59.52 | 2.45 | 1.55 |

### Margin to the next published recal start, min (feed min)

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 32.33 | 31.65 | 32.23 | 31.75 | 49.13 | 36.23 | 50 | 37.3 | 7.92 | 7.82 |
| 2 | 73.23 | 57.02 | 73.32 | 58.22 | 55.62‡ | 59.57‡ | 73.05 | 69.75 | -13.28 | -14.67 |
| 3 | 47.32 | 26.55 | 46.7 | 25.88 | 71.78 | 26.62 | 45.92 | 26.77 | -24.62 | -24.88 |
| 4 | 55.77 | 55.75 | 55.12 | 55.75 | 43.97 | 43.37 | 55.45 | 55.43 | 1.45 | 0.55 |
| 5 | 43.38 | 16.98 | 44.2 | 16.28 | 58.52 | 41.28 | 59.78 | 59.52 | 17.05 | 16.52 |
| **median** | 47.32 | 31.65 | 46.7 | 31.75 | 55.62 | 41.28 | 55.45 | 55.43 | 1.45 | 0.55 |

### Jobs that ended within 10 feed min of the next published recal start

| Seed | reservations, current (26.11.0) | reservations, TIGHT (26.11.0) | reservations-hres, current (26.11.0) | reservations-hres, TIGHT (26.11.0) | predictive, current (26.11.0) | predictive, TIGHT (26.11.0) | predictive-pinned, current (26.11.0) | predictive-pinned, TIGHT (26.11.0) | reactive, current (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 1 |
| 2 | 0 | 0 | 0 | 0 | 0‡ | 0‡ | 0 | 0 | 1 | 1 |
| 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 4 | 4 |
| 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 2 |
| 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 1 |

### Trade vs predictive-pinned, current (ratio extra/saved; saved / extra in feed min)

| Seed | reservations, current (26.11.0) | reservations-hres, current (26.11.0) | reactive, current (26.11.0) |
|---|---|---|---|
| 1 | 12.9 (19.2 / 248.4) | n/a: no overlap saved (0 / 40.8) | 35.8 (63 / 2254.2) |
| 2 | n/a: predictive-pinned@current waits less (66 / -82.8) | n/a: predictive-pinned@current waits less (0 / -262.2) | 20.8 (61.8 / 1286.4) |
| 3 | n/a: predictive-pinned@current waits less (53.4 / -198) | n/a: predictive-pinned@current waits less (0.6 / -345.6) | 20.1 (107.4 / 2159.4) |
| 4 | n/a: predictive-pinned@current waits less (46.8 / -55.2) | n/a: predictive-pinned@current waits less (0 / -294) | 13.8 (45 / 620.4) |
| 5 | 9.4 (42.6 / 399.6) | n/a: no overlap saved (0 / 208.8) | 35.3 (37.8 / 1335.6) |
| **median ratio** (seeds where defined) | 11.15 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned@current waited less) | – (n=0) | 20.8 (n=5) |

### Trade vs predictive-pinned, TIGHT (ratio extra/saved; saved / extra in feed min)

| Seed | reservations, TIGHT (26.11.0) | reservations-hres, TIGHT (26.11.0) | reactive, TIGHT (26.11.0) |
|---|---|---|---|
| 1 | 20.4 (17.4 / 355.8) | n/a: no overlap saved (0 / 226.8) | 11.8 (63 / 744) |
| 2 | n/a: predictive-pinned@tight waits less (65.4 / -114.6) | n/a: predictive-pinned@tight waits less (0 / -336.6) | 16.9 (60.6 / 1026) |
| 3 | n/a: predictive-pinned@tight waits less (30 / -117.6) | n/a: predictive-pinned@tight waits less (9.6 / -209.4) | 16.5 (87.6 / 1443.6) |
| 4 | 1 (60.6 / 61.2) | n/a: predictive-pinned@tight waits less (1.8 / -262.2) | 14 (45 / 628.8) |
| 5 | 6.2 (33 / 203.4) | n/a: no overlap saved (0 / 139.2) | 18.6 (37.8 / 703.8) |
| **median ratio** (seeds where defined) | 6.2 (n=3; excludes seeds 2 and 3, where predictive-pinned@tight waited less) | – (n=0) | 16.5 (n=5) |

‡ B E1 predictive, current seed 2: failed check 3_classical_running_on_qpu_out_node (its values are kept; see DEVLOG).
‡ B E1 predictive, TIGHT seed 2: failed check 3_classical_running_on_qpu_out_node (its values are kept; see DEVLOG).

## Block C: announcement lead time on the E2 base (simulated; lead times are assumptions)

- E2 base: exact announced schedule (FORECAST_ERR_MIN=0) and one unannounced 40 min on-demand recal per QPU per simulated day.
- **L** (`--announce-lead-min`): a recal is visible as next_recal only from its true start − L feed min; before that next_recal is null. reservations and reservations-hres then reserve each recal as it is announced (make_reservations.py watch, every 5 wall s); predictive-pinned's gate sees it at its next poll. **L=∞** is the E2 runs (every recal published as soon as it is the next one; reservations made up front).
- **Cadence (assumption, unchanged):** the feed's model has a daily full recal and quick recals about every 6 h. Over the E2-base runs (15 runs), each run spans 18.2–21.6 simulated hours and has a median of 4 recals per QPU (of which 1 on-demand), with a QPU paused by a recal for a median 17.7% of the time. That is denser than the real centers' full-recal cadence (about twice a week on one system), so overlap per run is not a prediction for real systems.

*Pinning: reservations, reservations-hres and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin license in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism.*

### Recal-overlap jobs

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 3 | 7 | 8 | 0 | 1 | 1 | 0 | 1 | 1 |
| 2 | 3 | 1 | 1 | 2 | 1 | 0 | 1 | 0 | 0 |
| 3 | 5 | 2 | 3 | 3 | 2 | 2 | 3 | 1 | 1 |
| 4 | 3 | 4 | 5 | 1 | 2 | 3 | 1 | 1 | 1 |
| 5 | 4 | 4 | 3 | 1 | 1 | 2 | 1 | 1 | 2 |
| **median** | 3 | 4 | 3 | 1 | 1 | 2 | 1 | 1 | 1 |

### Recal overlap (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 28.8 | 42.6 | 45.6 | 0 | 12 | 12 | 0 | 5.4 | 4.8 |
| 2 | 43.8 | 0.6 | 0.6 | 39.6 | 1.2 | 0 | 36.6 | 0 | 0 |
| 3 | 163.2 | 31.8 | 36 | 129 | 31.8 | 31.8 | 130.2 | 27.6 | 27.6 |
| 4 | 7.2 | 13.8 | 22.8 | 6 | 12 | 15.6 | 5.4 | 6 | 6 |
| 5 | 39 | 45 | 67.8 | 34.8 | 42 | 64.8 | 40.2 | 36 | 58.8 |
| **median** | 39 | 31.8 | 36 | 34.8 | 12 | 15.6 | 36.6 | 6 | 6 |

### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 22.9 | 36.5 | 36.6 | 0 | 16.1 | 15.6 | 0 | 10.1 | 10 |
| 2 | 40 | 0 | 0 | 40 | 0 | 0 | 40 | 0 | 0 |
| 3 | 167.2 | 30.6 | 28.9 | 135.1 | 30.7 | 29.4 | 133.6 | 29.4 | 30.2 |
| 4 | 7.8 | 19.6 | 19.9 | 7.8 | 19.7 | 19.8 | 7.2 | 10.8 | 10.7 |
| 5 | 40.7 | 40.4 | 66.5 | 40.8 | 40 | 65.8 | 40.1 | 39.8 | 64.4 |
| **median** | 40 | 30.6 | 28.9 | 40 | 19.7 | 19.8 | 40 | 10.8 | 10.7 |

### QPU-only wait median (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 1.2 | 43.8 | 45 | 1.2 | 51 | 76.2 | 2.4 | 47.4 | 81.6 |
| 2 | 0 | 22.8 | 26.4 | 0.3 | 22.2 | 29.7 | 1.8 | 21.3 | 24.6 |
| 3 | 7.8 | 78.6 | 79.8 | 23.4 | 82.2 | 84 | 16.2 | 73.8 | 70.2 |
| 4 | 0 | 0 | 0 | 0 | 0.6 | 0 | 1.8 | 1.8 | 2.4 |
| 5 | 23.4 | 9.3 | 2.7 | 23.7 | 9.6 | 1.5 | 23.4 | 24 | 28.5 |
| **median** | 1.2 | 22.8 | 26.4 | 1.2 | 22.2 | 29.7 | 2.4 | 24 | 28.5 |

### QPU-only wait p95 (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 110.4 | 149.4 | 231.6 | 117 | 156 | 244.8 | 115.2 | 153.6 | 232.8 |
| 2 | 87 | 122.4 | 229.2 | 86.4 | 121.8 | 227.4 | 79.8 | 117 | 223.2 |
| 3 | 136.2 | 257.4 | 258.6 | 167.4 | 255.6 | 256.8 | 161.4 | 251.4 | 247.2 |
| 4 | 58.2 | 177 | 177 | 57.6 | 177 | 176.4 | 55.2 | 168.6 | 168.6 |
| 5 | 144.6 | 222 | 223.2 | 160.8 | 220.8 | 222 | 149.4 | 211.8 | 212.4 |
| **median** | 110.4 | 177 | 229.2 | 117 | 177 | 227.4 | 115.2 | 168.6 | 223.2 |

### Hybrid wait p95 (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 80.4 | 183 | 183 | 80.4 | 190.2 | 190.2 | 80.4 | 187.8 | 189 |
| 2 | 121.8 | 130.8 | 125.4 | 121.8 | 130.8 | 135 | 127.8 | 128.4 | 126 |
| 3 | 103.8 | 219 | 219.6 | 103.2 | 219 | 220.8 | 106.2 | 186.6 | 222 |
| 4 | 106.2 | 121.2 | 121.2 | 106.2 | 121.2 | 120.6 | 104.4 | 112.8 | 113.4 |
| 5 | 1.2 | 221.4 | 222.6 | 1.8 | 221.4 | 222.6 | 1.8 | 210 | 210.6 |
| **median** | 103.8 | 183 | 183 | 103.2 | 190.2 | 190.2 | 104.4 | 186.6 | 189 |

### Classical wait p95 (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0.6 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 |
| 2 | 1.2 | 1.8 | 0.6 | 1.2 | 1.8 | 0.6 | 0.6 | 1.2 | 0.6 |
| 3 | 1.2 | 0.6 | 0.6 | 0.6 | 1.2 | 1.8 | 1.8 | 1.2 | 1.8 |
| 4 | 1.8 | 1.8 | 0.6 | 1.2 | 0.6 | 0.6 | 0.6 | 1.8 | 0.6 |
| 5 | 0.6 | 1.8 | 0.6 | 1.2 | 0.6 | 0.6 | 0.6 | 1.2 | 1.2 |
| **median** | 1.2 | 1.8 | 0.6 | 1.2 | 1.2 | 0.6 | 0.6 | 1.2 | 1.2 |

### Completion p95 (feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 144.6 | 184.8 | 216.6 | 145.2 | 191.4 | 228.6 | 144.6 | 189 | 228 |
| 2 | 132 | 154.8 | 180.6 | 132 | 154.8 | 191.4 | 138 | 150 | 181.8 |
| 3 | 145.8 | 289.2 | 289.8 | 150.6 | 289.2 | 290.4 | 151.2 | 216.6 | 292.2 |
| 4 | 125.4 | 164.4 | 161.4 | 124.8 | 181.8 | 190.8 | 123.6 | 164.4 | 164.4 |
| 5 | 103.2 | 111.6 | 247.2 | 114.6 | 113.4 | 247.2 | 106.8 | 150 | 241.2 |
| **median** | 132 | 164.4 | 216.6 | 132 | 181.8 | 228.6 | 138 | 164.4 | 228 |

### Overlap from announced recals (true windows, feed min; = early + late + exact)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0.1 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2 | 40 | 0 | 0 | 40 | 0 | 0 | 40 | 0 | 0 |
| 3 | 105.4 | 0 | 0 | 105.2 | 0 | 0 | 104.2 | 0 | 0 |
| 4 | 0 | 0 | 0.1 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 40.7 | 0.4 | 0 | 40.8 | 0 | 0 | 40.1 | 0 | 0 |
| **median** | 40 | 0 | 0 | 40 | 0 | 0 | 40 | 0 | 0 |

### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 22.9 | 36.5 | 36.5 | 0 | 16.1 | 15.6 | 0 | 10.1 | 10 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 3 | 61.9 | 30.6 | 28.9 | 29.9 | 30.7 | 29.4 | 29.4 | 29.4 | 30.2 |
| 4 | 7.8 | 19.6 | 19.8 | 7.8 | 19.7 | 19.8 | 7.2 | 10.8 | 10.7 |
| 5 | 0 | 40 | 66.5 | 0 | 40 | 65.8 | 0 | 39.8 | 64.4 |
| **median** | 7.8 | 30.6 | 28.9 | 0 | 19.7 | 19.8 | 0 | 10.8 | 10.7 |

### Announced recals that started during the run

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 4 | 4 | 4 | 4 | 4 | 4 | 4 | 4 | 4 |
| 2 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| 3 | 5 | 6 | 6 | 6 | 6 | 6 | 5 | 6 | 6 |
| 4 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| 5 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| **median** | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |

### …of which known in advance (reserved before the start / announced to the loop)

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 4 | 4 | 4 | 4 | 4 | 4 | 4 | 4 | 4 |
| 2 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| 3 | 5 | 6 | 6 | 6 | 6 | 6 | 5 | 6 | 6 |
| 4 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| 5 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |
| **median** | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 | 6 |

### Failed reservation creates

| Seed | reservations, L=30 (26.11.0) | reservations, L=120 (26.11.0) | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=30 (26.11.0) | reservations-hres, L=120 (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) | predictive-pinned, L=30 (26.11.0) | predictive-pinned, L=120 (26.11.0) | predictive-pinned, L=∞ (E2) (26.11.0) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 0 | – | 0 | 0 | 0 | – | – | – |
| 2 | 0 | 0 | – | 0 | 0 | 0 | – | – | – |
| 3 | 0 | 0 | – | 0 | 0 | 0 | – | – | – |
| 4 | 0 | 0 | – | 0 | 0 | 0 | – | – | – |
| 5 | 0 | 0 | – | 0 | 0 | 0 | – | – | – |
| **median** | 0 | 0 | – | 0 | 0 | 0 | – | – | – |

### Trade vs predictive-pinned, L=30 (ratio extra/saved; saved / extra in feed min)

| Seed | reservations, L=30 (26.11.0) | reservations-hres, L=30 (26.11.0) |
|---|---|---|
| 1 | 2.2 (28.8 / 63) | n/a: predictive-pinned@L30 waits less (0 / -10.8) |
| 2 | 0.4 (7.2 / 3) | n/a: predictive-pinned@L30 waits less (3 / -34.8) |
| 3 | 8.4 (33 / 277.2) | n/a: predictive-pinned@L30 waits less (-1.2 / -46.2) |
| 4 | 11.7 (1.8 / 21) | n/a: predictive-pinned@L30 waits less (0.6 / -13.8) |
| 5 | n/a: no overlap saved (-1.2 / 32.4) | n/a: predictive-pinned@L30 waits less (-5.4 / -51.6) |
| **median ratio** (seeds where defined) | 5.3 (n=4) | – (n=0) |

### Trade vs predictive-pinned, L=120 (ratio extra/saved; saved / extra in feed min)

| Seed | reservations, L=120 (26.11.0) | reservations-hres, L=120 (26.11.0) |
|---|---|---|
| 1 | 4.9 (37.2 / 182.4) | n/a: predictive-pinned@L120 waits less (6.6 / -118.8) |
| 2 | n/a: predictive-pinned@L120 waits less (0.6 / -22.2) | n/a: predictive-pinned@L120 waits less (1.2 / -25.8) |
| 3 | n/a: predictive-pinned@L120 waits less (4.2 / -178.2) | n/a: predictive-pinned@L120 waits less (4.2 / -227.4) |
| 4 | n/a: predictive-pinned@L120 waits less (7.8 / -13.2) | n/a: predictive-pinned@L120 waits less (6 / -76.8) |
| 5 | 16.9 (9 / 152.4) | 18.7 (6 / 112.2) |
| **median ratio** (seeds where defined) | 10.9 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned@L120 waited less) | 18.7 (n=1; excludes seeds 1 and 2 and 3 and 4, where predictive-pinned@L120 waited less) |

### Trade vs predictive-pinned, L=∞ (E2) (ratio extra/saved; saved / extra in feed min)

| Seed | reservations, L=∞ (E2) (26.11.0) | reservations-hres, L=∞ (E2) (26.11.0) |
|---|---|---|
| 1 | 10.8 (40.8 / 440.4) | 17.5 (7.2 / 126) |
| 2 | n/a: predictive-pinned@Linf waits less (0.6 / -34.8) | n/a: predictive-pinned@Linf waits less (0 / -91.2) |
| 3 | n/a: predictive-pinned@Linf waits less (8.4 / -31.8) | n/a: predictive-pinned@Linf waits less (4.2 / -238.8) |
| 4 | n/a: predictive-pinned@Linf waits less (16.8 / -1.8) | n/a: predictive-pinned@Linf waits less (9.6 / -114.6) |
| 5 | 13.3 (9 / 119.4) | 14.6 (6 / 87.6) |
| **median ratio** (seeds where defined) | 12.05 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned@Linf waited less) | 16.05 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned@Linf waited less) |
