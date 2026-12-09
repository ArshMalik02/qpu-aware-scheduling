# Pinned predictive and forecast error (simulated)

Everything is **simulated**: QPUs are Slurm GRES counters or HRES licenses on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). Drift, the recal schedule, job times and the forecast-error parameters are **assumptions**. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, 10 s poll, and the same job manifest as results/static/seed<N>/.

**Slurm version** is in each column header (a 26.05.2 value is marked †; a run that failed one of summarize.py's sanity checks is marked ‡ and listed under its table). Everything new here ran on Slurm 26.11.0 (`CLUSTER_ENV_FILE=.env.26.11`); Table 1's static, reactive and predictive columns are the week-5 runs (26.11.0 reruns where they exist, else the PR #5 sweep on 26.05.2).

**predictive-pinned** is predictive with the same per-job single-QPU pinning as hres and reservations: each QPU/hybrid job requests `--gres=qpu:1 --licenses=qpu<k>:1` (same round-robin as hres/reservations, logged as `qpu_license`), submitted held. HRES licenses run without the plugin (resources.noplugin.yaml), so the license only pins; the GRES lets the loop take a QPU out during a recal and the gate release a job only onto its own QPU's node. predictive's rules are unchanged.

- **Two overlap rows**, as in week5_combined.md: "Recal overlap" is the PR #5 metric (windows from the loop's logged QPU_OUT/QPU_IN, i.e. poll times up to 10 s wall = 6 feed min after the true start and end); "vs the feed's true windows" uses the feed's own recal windows (job times mapped to feed time through each run's queue.log; 1 s sacct resolution = 0.6 feed min).
- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).
- **Trade vs predictive** = (extra QPU+hybrid wait predictive adds) / (recal overlap it saves, PR #5 metric), per seed; only defined where predictive both saves overlap and adds wait ("n/a: … waits less" = negative extra). It compares queue-wait minutes with QPU-recal minutes and isn't a cost model.

## Table 1: exact forecast (simulated)

### Recal-overlap jobs

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 6 | 3 | 3 | 3 | 0 | 0 |
| 2 | 5 | 2 | 3 | 1 | 0 | 0 |
| 3 | 6 | 2 | 2 | 2 | 0 | 0 |
| 4 | 3 | 2 | 3 | 1 | 0 | 0 |
| 5 | 7 | 2 | 2 | 2 | 0 | 0 |
| **median** | 6 | 2 | 3 | 2 | 0 | 0 |

*Pinning: hres, reservations and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). static, reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism. predictive vs predictive-pinned isolates that effect for the same gate.*

### Recal overlap (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 143.4 | 62.4 | 65.4 | 6.6 | 0 | 0 |
| 2 | 99.6 | 65.4 | 68.4 | 0.6 | 0 | 0 |
| 3 | 151.8 | 106.8 | 95.4 | 7.2 | 0 | 0 |
| 4 | 57 | 45 | 48 | 4.2 | 0 | 0 |
| 5 | 102.6 | 39 | 40.2 | 7.2 | 0 | 0 |
| **median** | 102.6 | 62.4 | 65.4 | 6.6 | 0 | 0 |

### Recal overlap vs the feed's true windows (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 144.6 | 72.9 | 65.1 | 0.3 | 0 | 0 |
| 2 | 101.8 | 80 | 67.5 | 0 | 0 | 0 |
| 3 | 145.5 | 104.3 | 104 | 0 | 0 | 0 |
| 4 | 56 | 48.6 | 48.6 | 0 | 0 | 0 |
| 5 | 110.4 | 46.4 | 46.9 | 0 | 0 | 0.1 |
| **median** | 110.4 | 72.9 | 65.1 | 0 | 0 | 0 |

### QPU-only wait median (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0 | 0 | 0.6 | 45 | 1.8 | 70.2 |
| 2 | 0 | 0 | 1.2 | 25.8 | 1.8 | 24.9 |
| 3 | 0 | 6 | 9 | 78.6 | 24.6 | 71.4 |
| 4 | 0 | 0 | 0 | 0 | 1.8 | 1.8 |
| 5 | 0 | 1.2 | 9.3 | 2.7 | 1.8 | 2.1 |
| **median** | 0 | 0 | 1.2 | 25.8 | 1.8 | 24.9 |

### QPU-only wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 15.6 | 75.6 | 33.6 | 231.6 | 114 | 230.4 |
| 2 | 31.2 | 31.8 | 60 | 229.2 | 77.4 | 223.2 |
| 3 | 25.8 | 38.4 | 136.2 | 258 | 135.6 | 250.8 |
| 4 | 0.6 | 0.6 | 33.6 | 176.4 | 31.8 | 168.7 |
| 5 | 30 | 84.6 | 151.8 | 223.2 | 169.8 | 210 |
| **median** | 25.8 | 38.4 | 60 | 229.2 | 114 | 223.2 |

### Hybrid wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 0.6 | 13.8 | 80.4 | 183.6 | 145.2 | 186.6 |
| 2 | 41.4 | 42 | 78.6 | 125.4 | 70.2 | 127.2 |
| 3 | 46.2 | 45.6 | 118.8 | 220.2 | 149.4 | 222 |
| 4 | 8.4 | 11.4 | 49.8 | 120.6 | 22.8 | 112.8 |
| 5 | 1.2 | 1.2 | 1.8 | 222.6 | 124.8 | 210 |
| **median** | 8.4 | 13.8 | 78.6 | 183.6 | 124.8 | 186.6 |

### Classical wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 1.2 | 1.2 | 16.8 | 1.2 |
| 2 | 14.4 | 14.4 | 0.6 | 0.6 | 15.6 | 1.2 |
| 3 | 11.4 | 12 | 1.8 | 1.8 | 16.2 | 1.8 |
| 4 | 1.8 | 1.8 | 0.6 | 1.8 | 1.2 | 1.8 |
| 5 | 1.2 | 6 | 0.6 | 1.2 | 1.8 | 0.6 |
| **median** | 1.8 | 6 | 0.6 | 1.2 | 15.6 | 1.2 |

### Completion p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) |
|---|---|---|---|---|---|---|
| 1 | 79.2 | 111 | 108 | 216.6 | 169.8 | 224.4 |
| 2 | 118.2 | 118.2 | 118.2 | 179.4 | 128.4 | 183 |
| 3 | 144.6 | 144.6 | 145.8 | 290.4 | 212.4 | 291.6 |
| 4 | 117 | 117 | 117 | 165.6 | 118.2 | 163.8 |
| 5 | 82.2 | 92.4 | 121.8 | 247.8 | 172.8 | 240 |
| **median** | 117 | 117 | 118.2 | 216.6 | 169.8 | 224.4 |

### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) |
|---|---|---|---|---|
| 1 | 6.4 (143.4 / 920.4) | 12.6 (62.4 / 786.6) | 11 (65.4 / 719.4) | n/a: predictive waits less (6.6 / -1204.2) |
| 2 | 2.6 (99.6 / 256.8) | 3.7 (65.4 / 238.8) | n/a: predictive waits less (68.4 / -11.4) | n/a: predictive waits less (0.6 / -772.2) |
| 3 | 4.8 (151.8 / 733.2) | 6.1 (106.8 / 651.6) | 1.5 (95.4 / 141) | n/a: predictive waits less (7.2 / -1305) |
| 4 | 2 (57 / 116.4) | 2.3 (45 / 105.6) | n/a: predictive waits less (48 / -12.6) | n/a: predictive waits less (4.2 / -517.8) |
| 5 | 7.4 (102.6 / 763.8) | 13 (39 / 508.8) | 6.5 (40.2 / 259.8) | n/a: predictive waits less (7.2 / -470.4) |
| **median ratio** (seeds where defined) | 4.8 (n=5) | 6.1 (n=5) | 6.5 (n=3; excludes seeds 2 and 4, where predictive waited less) | – (n=0) |

### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) |
|---|---|---|---|---|
| 1 | 16.4 (143.4 / 2358.6) | 35.7 (62.4 / 2224.8) | 33 (65.4 / 2157.6) | 35.5 (6.6 / 234) |
| 2 | 10.3 (99.6 / 1026) | 15.4 (65.4 / 1008) | 11.1 (68.4 / 757.8) | n/a: predictive-pinned waits less (0.6 / -3) |
| 3 | 13.4 (151.8 / 2032.8) | 18.3 (106.8 / 1951.2) | 15.1 (95.4 / 1440.6) | n/a: predictive-pinned waits less (7.2 / -5.4) |
| 4 | 10.7 (57 / 611.5) | 13.3 (45 / 600.7) | 10.1 (48 / 482.5) | n/a: predictive-pinned waits less (4.2 / -22.7) |
| 5 | 11.5 (102.6 / 1182.6) | 23.8 (39 / 927.6) | 16.9 (40.2 / 678.6) | n/a: predictive-pinned waits less (7.2 / -51.6) |
| **median ratio** (seeds where defined) | 11.5 (n=5) | 18.3 (n=5) | 15.1 (n=5) | 35.5 (n=1; excludes seeds 2 and 3 and 4 and 5, where predictive-pinned waited less) |

*Pinning: hres, reservations and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). static, reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism. predictive vs predictive-pinned isolates that effect for the same gate.*

## Table 2: forecast error (simulated; parameters are assumptions)

Scenarios (**assumed** parameters; same seeds, workloads and announced recal schedule in each):

- **E0** (FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0): exact forecast (control)
- **E1** (FORECAST_ERR_MIN=60, ONDEMAND_PER_DAY=0): announced recals shifted, published start = true start + U(-60, +60) feed min
- **E2** (FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=1): one unannounced 40 min on-demand recal per QPU per simulated day, exact announced schedule
- **E3** (FORECAST_ERR_MIN=60, ONDEMAND_PER_DAY=1): shifted announced recals (±60 feed min) + one on-demand recal per QPU per day

Shifted recals (`--forecast-err-min N`): the feed publishes next_recal.start = true start + U(-N, +N) feed min; the recal itself happens at the true start. On-demand recals (`--ondemand-per-day K`): K unannounced recals per QPU per simulated day, 40 feed min (quick_recal_min) long, at a seeded time between announced recals (never overlapping them). While one runs the feed reports the QPU `paused`, so reactive and predictive's loop take it out, but next_recal never shows it and make_reservations.py never reserves it.

The split rows use the feed's true windows: on-demand recals; announced recals whose true start was EARLIER than published (a job the gate or a reservation let start can run into it); LATER than published (these can only make the gate or a reservation hold jobs longer, plus overlap if the recal outlasts the published window); and at the published time. They add up to the true-window row.

*Pinning: hres, reservations and predictive-pinned pin each QPU/hybrid job to one QPU (round-robin in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). static, reactive and predictive use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not mechanism. predictive vs predictive-pinned isolates that effect for the same gate.*

### E0: exact forecast (control) (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 3 | 0 | 0 | 3 |
| 2 | 0 | 0 | 0 | 2 |
| 3 | 2 | 0 | 0 | 2 |
| 4 | 1 | 0 | 0 | 1 |
| 5 | 2 | 0 | 0 | 2 |
| **median** | 2 | 0 | 0 | 2 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 7.2 | 0 | 0 | 63 |
| 2 | 0 | 0 | 0 | 60.6 |
| 3 | 7.2 | 0 | 0 | 106.2 |
| 4 | 4.2 | 0 | 0 | 26.4 |
| 5 | 7.2 | 0 | 0 | 37.8 |
| **median** | 7.2 | 0 | 0 | 60.6 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0.3 | 0 | 0 | 72.3 |
| 2 | 0 | 0 | 0 | 68.2 |
| 3 | 0 | 0 | 0 | 106.8 |
| 4 | 0.2 | 0 | 0 | 29.4 |
| 5 | 0.3 | 0 | 0.1 | 45.7 |
| **median** | 0.2 | 0 | 0 | 68.2 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 70.8 | 1.8 | 70.2 | 0 |
| 2 | 25.8 | 1.8 | 24.9 | 0 |
| 3 | 77.4 | 26.4 | 71.4 | 1.2 |
| 4 | 0 | 1.8 | 1.8 | 0 |
| 5 | 2.1 | 14.1 | 2.1 | 0.6 |
| **median** | 25.8 | 1.8 | 24.9 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 231 | 115.8 | 230.4 | 75.6 |
| 2 | 229.2 | 78 | 223.2 | 31.8 |
| 3 | 257.4 | 135.6 | 250.8 | 31.2 |
| 4 | 175.8 | 33.6 | 168.7 | 14.4 |
| 5 | 223.2 | 169.8 | 210 | 84.6 |
| **median** | 229.2 | 115.8 | 223.2 | 31.8 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 183.6 | 147 | 186.6 | 13.8 |
| 2 | 126 | 70.8 | 127.2 | 41.4 |
| 3 | 219.6 | 150 | 222 | 45.6 |
| 4 | 120.6 | 21.6 | 112.8 | 11.4 |
| 5 | 222.6 | 124.8 | 210 | 1.2 |
| **median** | 183.6 | 124.8 | 186.6 | 13.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 1.2 | 12 | 1.2 | 1.2 |
| 2 | 0.6 | 16.2 | 1.2 | 14.4 |
| 3 | 1.2 | 16.2 | 1.8 | 12 |
| 4 | 1.8 | 1.8 | 1.8 | 1.2 |
| 5 | 0.6 | 1.2 | 0.6 | 6 |
| **median** | 1.2 | 12 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 223.8 | 171.6 | 224.4 | 111 |
| 2 | 179.4 | 129 | 183 | 118.2 |
| 3 | 289.8 | 212.4 | 291.6 | 144.6 |
| 4 | 165.6 | 117 | 163.8 | 117 |
| 5 | 247.2 | 172.8 | 240 | 92.4 |
| **median** | 223.8 | 171.6 | 224.4 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0.3 | 0 | 0 | 72.3 |
| 2 | 0 | 0 | 0 | 68.2 |
| 3 | 0 | 0 | 0 | 106.8 |
| 4 | 0.2 | 0 | 0 | 29.4 |
| 5 | 0.3 | 0 | 0.1 | 45.7 |
| **median** | 0.2 | 0 | 0 | 68.2 |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | n/a: predictive waits less (7.2 / -1435.8) | 12.6 (63 / 795.6) |
| 2 | n/a: predictive waits less (0 / -753) | 4.3 (60.6 / 260.4) |
| 3 | n/a: predictive waits less (7.2 / -1301.4) | 6.5 (106.2 / 687.6) |
| 4 | n/a: predictive waits less (4.2 / -505.2) | 3.7 (26.4 / 98.4) |
| 5 | n/a: predictive waits less (7.2 / -413.4) | 14.8 (37.8 / 558.6) |
| **median ratio** (seeds where defined) | – (n=0) | 6.5 (n=5) |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | n/a: predictive-pinned waits less (7.2 / -8.4) | 35.3 (63 / 2223) |
| 2 | n/a: predictive-pinned waits less (0 / -4.8) | 16.6 (60.6 / 1008.6) |
| 3 | 0.1 (7.2 / 0.6) | 18.7 (106.2 / 1989.6) |
| 4 | n/a: predictive-pinned waits less (4.2 / -17.9) | 22.2 (26.4 / 585.7) |
| 5 | n/a: predictive-pinned waits less (7.2 / -45) | 24.5 (37.8 / 927) |
| **median ratio** (seeds where defined) | 0.1 (n=1; excludes seeds 1 and 2 and 4 and 5, where predictive-pinned waited less) | 22.2 (n=5) |

### E1: announced recals shifted, published start = true start + U(-60, +60) feed min (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 2 | 0 | 0 | 3 |
| 2 | 3 | 0‡ | 0 | 2 |
| 3 | 3 | 1 | 0 | 3 |
| 4 | 5 | 0 | 0 | 2 |
| 5 | 2 | 0 | 0 | 2 |
| **median** | 3 | 0 | 0 | 2 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 19.2 | 0 | 0 | 63 |
| 2 | 66 | 0‡ | 0 | 61.8 |
| 3 | 53.4 | 4.2 | 0 | 107.4 |
| 4 | 46.8 | 0 | 0 | 45 |
| 5 | 42.6 | 0 | 0 | 37.8 |
| **median** | 46.8 | 0 | 0 | 61.8 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 13.2 | 0 | 0 | 72.6 |
| 2 | 61.4 | 0‡ | 0 | 68.7 |
| 3 | 43.3 | 5.8 | 0 | 107.4 |
| 4 | 42.1 | 1.9 | 0 | 49.1 |
| 5 | 38 | 0 | 0 | 45.5 |
| **median** | 42.1 | 0 | 0 | 68.7 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 65.4 | 1.8 | 70.8 | 0 |
| 2 | 44.1 | 1.8‡ | 61.8 | 0 |
| 3 | 127.2 | 26.4 | 73.2 | 0.6 |
| 4 | 0 | 0 | 1.8 | 0 |
| 5 | 32.7 | 1.8 | 51.6 | 0.9 |
| **median** | 44.1 | 1.8 | 61.8 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 245.4 | 115.2 | 231 | 75.6 |
| 2 | 229.2 | 114‡ | 224.4 | 32.4 |
| 3 | 311.4 | 114.6 | 250.8 | 31.8 |
| 4 | 117 | 16.8 | 174.6 | 0.6 |
| 5 | 241.2 | 115.2 | 209.4 | 84.6 |
| **median** | 241.2 | 114.6 | 224.4 | 32.4 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 181.2 | 145.2 | 188.4 | 13.8 |
| 2 | 159 | 55.2‡ | 127.8 | 40.8 |
| 3 | 246 | 104.4 | 216 | 46.8 |
| 4 | 76.2 | 104.4 | 118.8 | 12 |
| 5 | 241.2 | 124.8 | 223.2 | 1.2 |
| **median** | 181.2 | 104.4 | 188.4 | 13.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 1.2 | 12 | 1.2 | 1.2 |
| 2 | 0.6 | 17.4‡ | 1.8 | 14.4 |
| 3 | 0.6 | 15.6 | 1.8 | 12 |
| 4 | 1.8 | 1.8 | 1.8 | 1.8 |
| 5 | 0.6 | 1.8 | 1.2 | 6 |
| **median** | 0.6 | 12 | 1.8 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 219 | 171 | 225 | 111 |
| 2 | 215.4 | 149.4‡ | 253.2 | 118.2 |
| 3 | 309.6 | 160.2 | 286.2 | 144.6 |
| 4 | 150.6 | 123 | 161.4 | 117 |
| 5 | 247.2 | 125.4 | 245.4 | 92.4 |
| **median** | 219 | 149.4 | 245.4 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0‡ | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 4.4 |
| 2 | 0 | 0‡ | 0 | 68.7 |
| 3 | 0 | 5.8 | 0 | 67.4 |
| 4 | 0 | 1.9 | 0 | 30.5 |
| 5 | 0 | 0 | 0 | 45.5 |
| **median** | 0 | 0 | 0 | 45.5 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 13.2 | 0 | 0 | 68.2 |
| 2 | 61.4 | 0‡ | 0 | 0 |
| 3 | 43.3 | 0 | 0 | 40 |
| 4 | 42.1 | 0 | 0 | 18.6 |
| 5 | 38 | 0 | 0 | 0 |
| **median** | 42.1 | 0 | 0 | 18.6 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0‡ | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | n/a: predictive waits less (19.2 / -1201.2) | 12.8 (63 / 804.6) |
| 2 | n/a: predictive waits less (66 / -1037.4) | 5.4 (61.8 / 331.8) |
| 3 | n/a: predictive waits less (49.2 / -1687.8) | 6.5 (103.2 / 669.6) |
| 4 | n/a: predictive waits less (46.8 / -499.2) | 3.9 (45 / 176.4) |
| 5 | n/a: predictive waits less (42.6 / -636.6) | 7.9 (37.8 / 299.4) |
| **median ratio** (seeds where defined) | – (n=0) | 6.5 (n=5) |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | 12.9 (19.2 / 248.4) | 35.8 (63 / 2254.2) |
| 2 | n/a: predictive-pinned waits less (66 / -82.8) | 20.8 (61.8 / 1286.4) |
| 3 | n/a: predictive-pinned waits less (53.4 / -198) | 20.1 (107.4 / 2159.4) |
| 4 | n/a: predictive-pinned waits less (46.8 / -55.2) | 13.8 (45 / 620.4) |
| 5 | 9.4 (42.6 / 399.6) | 35.3 (37.8 / 1335.6) |
| **median ratio** (seeds where defined) | 11.15 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 20.8 (n=5) |

‡ E1 predictive seed 2: failed check 3_classical_running_on_qpu_out_node (its values are kept; see DEVLOG).

### E2: one unannounced 40 min on-demand recal per QPU per simulated day, exact announced schedule (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 8 | 1 | 1 | 3 |
| 2 | 1 | 0 | 0 | 2 |
| 3 | 3 | 1 | 1 | 4 |
| 4 | 5 | 1 | 1 | 3 |
| 5 | 3 | 0 | 2 | 2 |
| **median** | 3 | 1 | 1 | 3 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 45.6 | 42.6 | 4.8 | 63.6 |
| 2 | 0.6 | 0 | 0 | 61.2 |
| 3 | 36 | 27 | 27.6 | 166.8 |
| 4 | 22.8 | 12 | 6 | 50.4 |
| 5 | 67.8 | 0 | 58.8 | 37.8 |
| **median** | 36 | 12 | 6 | 61.2 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 36.6 | 40 | 10 | 73.4 |
| 2 | 0 | 0 | 0 | 68.1 |
| 3 | 28.9 | 29.6 | 30.2 | 173.9 |
| 4 | 19.9 | 17.3 | 10.7 | 55.2 |
| 5 | 66.5 | 0.1 | 64.4 | 45.2 |
| **median** | 28.9 | 17.3 | 10.7 | 68.1 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 45 | 2.4 | 81.6 | 0 |
| 2 | 26.4 | 2.1 | 24.6 | 0 |
| 3 | 79.8 | 25.2 | 70.2 | 7.2 |
| 4 | 0 | 1.8 | 2.4 | 0.6 |
| 5 | 2.7 | 6 | 28.5 | 0.9 |
| **median** | 26.4 | 2.4 | 28.5 | 0.6 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 231.6 | 115.2 | 232.8 | 75.6 |
| 2 | 229.2 | 79.8 | 223.2 | 31.8 |
| 3 | 258.6 | 130.8 | 247.2 | 34.3 |
| 4 | 177 | 94.2 | 168.6 | 1.2 |
| 5 | 223.2 | 169.8 | 212.4 | 84 |
| **median** | 229.2 | 115.2 | 223.2 | 34.3 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 183 | 147 | 189 | 16.8 |
| 2 | 125.4 | 72 | 126 | 40.8 |
| 3 | 219.6 | 151.2 | 222 | 46.2 |
| 4 | 121.2 | 22.2 | 113.4 | 11.4 |
| 5 | 222.6 | 125.4 | 210.6 | 1.2 |
| **median** | 183 | 125.4 | 189 | 16.8 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 1.2 | 13.8 | 1.2 | 2.4 |
| 2 | 0.6 | 13.2 | 0.6 | 9 |
| 3 | 0.6 | 16.2 | 1.8 | 12 |
| 4 | 0.6 | 1.8 | 0.6 | 1.8 |
| 5 | 0.6 | 1.2 | 1.2 | 6 |
| **median** | 0.6 | 13.2 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 216.6 | 166.2 | 228 | 111 |
| 2 | 180.6 | 130.2 | 181.8 | 118.8 |
| 3 | 289.8 | 214.2 | 292.2 | 144.6 |
| 4 | 161.4 | 117.6 | 164.4 | 117 |
| 5 | 247.2 | 168 | 241.2 | 92.4 |
| **median** | 216.6 | 166.2 | 228 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 36.5 | 40 | 10 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 28.9 | 29.6 | 30.2 | 35.5 |
| 4 | 19.8 | 17.3 | 10.7 | 6.6 |
| 5 | 66.5 | 0 | 64.4 | 0 |
| **median** | 28.9 | 17.3 | 10.7 | 0 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0.1 | 0 | 0 | 73.4 |
| 2 | 0 | 0 | 0 | 68.1 |
| 3 | 0 | 0 | 0 | 138.5 |
| 4 | 0.1 | 0 | 0 | 48.6 |
| 5 | 0 | 0.1 | 0 | 45.2 |
| **median** | 0 | 0 | 0 | 68.1 |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | n/a: predictive waits less (3 / -1208.4) | 33.3 (21 / 700.2) |
| 2 | n/a: predictive waits less (0.6 / -755.4) | 4.3 (61.2 / 261.6) |
| 3 | n/a: predictive waits less (9 / -1315.2) | 4.6 (139.8 / 638.9) |
| 4 | n/a: predictive waits less (10.8 / -418.2) | 4.7 (38.4 / 180.6) |
| 5 | n/a: predictive waits less (67.8 / -465) | 13.5 (37.8 / 511.2) |
| **median ratio** (seeds where defined) | – (n=0) | 4.7 (n=5) |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | 10.8 (40.8 / 440.4) | 39.9 (58.8 / 2349) |
| 2 | n/a: predictive-pinned waits less (0.6 / -34.8) | 16 (61.2 / 982.2) |
| 3 | n/a: predictive-pinned waits less (8.4 / -31.8) | 13.8 (139.2 / 1922.4) |
| 4 | n/a: predictive-pinned waits less (16.8 / -1.8) | 13.4 (44.4 / 597) |
| 5 | 13.3 (9 / 119.4) | n/a: no overlap saved (-21 / 1095.6) |
| **median ratio** (seeds where defined) | 12.05 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 14.9 (n=4) |

### E3: shifted announced recals (±60 feed min) + one on-demand recal per QPU per day (simulated; assumption)

#### Recal-overlap jobs

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 8 | 1 | 1 | 4 |
| 2 | 3 | 0 | 0 | 2 |
| 3 | 4 | 2 | 1 | 4 |
| 4 | 7 | 2 | 1 | 3 |
| 5 | 3 | 0 | 1 | 2 |
| **median** | 4 | 1 | 1 | 3 |

#### Recal overlap (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 70.2 | 42.6 | 4.8 | 66.6 |
| 2 | 59.4 | 0 | 0 | 61.2 |
| 3 | 78.6 | 34.8 | 27.6 | 167.4 |
| 4 | 52.2 | 13.8 | 6 | 51 |
| 5 | 90 | 0 | 36.6 | 37.8 |
| **median** | 70.2 | 13.8 | 6 | 61.2 |

#### Recal overlap vs the feed's true windows (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 62 | 40 | 5.3 | 76.9 |
| 2 | 55 | 0 | 0 | 68 |
| 3 | 69.8 | 37.7 | 30 | 174.9 |
| 4 | 51.5 | 19.4 | 12 | 55.8 |
| 5 | 78.5 | 0 | 40.1 | 45.4 |
| **median** | 62 | 19.4 | 12 | 68 |

#### QPU-only wait median (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 73.2 | 1.8 | 82.2 | 0 |
| 2 | 46.8 | 2.7 | 60.3 | 0 |
| 3 | 126.6 | 26.4 | 82.8 | 6.6 |
| 4 | 0.6 | 1.8 | 1.8 | 0 |
| 5 | 31.5 | 2.1 | 51.3 | 0.9 |
| **median** | 46.8 | 2.1 | 60.3 | 0 |

#### QPU-only wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 231.6 | 115.2 | 232.8 | 75 |
| 2 | 229.2 | 114.6 | 220.2 | 31.8 |
| 3 | 311.4 | 111 | 246.6 | 34.3 |
| 4 | 116.4 | 94.2 | 168.6 | 0.6 |
| 5 | 240.6 | 114 | 211.2 | 84.6 |
| **median** | 231.6 | 114 | 220.2 | 34.3 |

#### Hybrid wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 181.2 | 147 | 188.4 | 15 |
| 2 | 160.2 | 57 | 128.4 | 40.8 |
| 3 | 246 | 108.6 | 219.6 | 46.2 |
| 4 | 76.2 | 22.8 | 113.4 | 11.4 |
| 5 | 240.6 | 124.8 | 218.4 | 1.2 |
| **median** | 181.2 | 108.6 | 188.4 | 15 |

#### Classical wait p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 1.8 | 8.4 | 1.2 | 2.4 |
| 2 | 0.6 | 13.2 | 1.2 | 9 |
| 3 | 0.6 | 16.8 | 0.6 | 12 |
| 4 | 0.6 | 1.8 | 0.6 | 1.8 |
| 5 | 1.2 | 1.2 | 1.2 | 6 |
| **median** | 0.6 | 8.4 | 1.2 | 6 |

#### Completion p95 (feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 225 | 168.6 | 226.8 | 110.4 |
| 2 | 216.6 | 150.6 | 253.8 | 118.2 |
| 3 | 311.4 | 160.8 | 289.8 | 144.6 |
| 4 | 150.6 | 118.2 | 165.6 | 117 |
| 5 | 247.2 | 126.6 | 241.2 | 92.4 |
| **median** | 225 | 150.6 | 241.2 | 117 |

#### Overlap from unannounced on-demand recals (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 53.9 | 40 | 5.3 | 4.2 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 28.9 | 29.4 | 30 | 35.5 |
| 4 | 11.5 | 16.8 | 12 | 7.2 |
| 5 | 40 | 0 | 40 | 0 |
| **median** | 28.9 | 16.8 | 12 | 4.2 |

#### Overlap from announced recals that came EARLIER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 4.2 |
| 2 | 0 | 0 | 0 | 68 |
| 3 | 0 | 8.3 | 0 | 99.5 |
| 4 | 0 | 2.6 | 0 | 30 |
| 5 | 0 | 0 | 0 | 45.4 |
| **median** | 0 | 0 | 0 | 45.4 |

#### Overlap from announced recals that came LATER than published (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 8.1 | 0 | 0 | 68.5 |
| 2 | 55 | 0 | 0 | 0 |
| 3 | 41 | 0 | 0 | 40 |
| 4 | 40 | 0 | 0 | 18.6 |
| 5 | 38.5 | 0 | 0.1 | 0 |
| **median** | 40 | 0 | 0 | 18.6 |

#### Overlap from announced recals at the published time (true windows, feed min)

| Seed | reservations (26.11.0) | predictive (26.11.0) | predictive-pinned (26.11.0) | reactive (26.11.0) |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 0 | 0 | 0 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 0 | 0 | 0 | 0 |
| **median** | 0 | 0 | 0 | 0 |

#### Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | n/a: predictive waits less (27.6 / -1418.4) | 31.3 (24 / 751.8) |
| 2 | n/a: predictive waits less (59.4 / -1034.4) | 5.7 (61.2 / 350.4) |
| 3 | n/a: predictive waits less (43.8 / -1686) | 4.8 (132.6 / 642.5) |
| 4 | n/a: predictive waits less (38.4 / -465) | 5.7 (37.2 / 211.8) |
| 5 | n/a: predictive waits less (90 / -619.2) | 8.8 (37.8 / 331.8) |
| **median ratio** (seeds where defined) | – (n=0) | 5.7 (n=5) |

#### Trade vs predictive-pinned (ratio extra/saved; saved / extra in feed min)

| Seed | reservations (26.11.0) | reactive (26.11.0) |
|---|---|---|
| 1 | 2.7 (65.4 / 178.8) | 38 (61.8 / 2349) |
| 2 | n/a: predictive-pinned waits less (59.4 / -123) | 20.6 (61.2 / 1261.8) |
| 3 | n/a: predictive-pinned waits less (51 / -183.6) | 15.3 (139.8 / 2144.9) |
| 4 | n/a: predictive-pinned waits less (46.2 / -73.2) | 13.4 (45 / 603.6) |
| 5 | 6.8 (53.4 / 364.2) | 1096 (1.2 / 1315.2) |
| **median ratio** (seeds where defined) | 4.75 (n=2; excludes seeds 2 and 3 and 4, where predictive-pinned waited less) | 20.6 (n=5) |
