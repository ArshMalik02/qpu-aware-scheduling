# Week 5 baselines: static, reactive, hres, reservations, predictive (simulated)

Everything is **simulated**: QPUs are Slurm GRES counters or HRES licenses on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min) with an exact forecast. Drift, the recal schedule and job times are assumed. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, 10 s poll, and the same job manifest.

**Slurm version per column** (in the header; a 26.05.2 value is marked †): static, reactive and predictive come from the 26.11.0 reruns where they exist, else from the PR #5 sweep on 26.05.2. hres and reservations only exist on 26.11.0.

**How each requests the QPU:** static, reactive and predictive use the `qpu` GRES, so Slurm puts a job on whichever QPU is free. hres and reservations use an HRES license, which on 26.11.0 can't be requested as "either QPU", so each QPU/hybrid job names one, round-robin in manifest order. That alone can lengthen their waits and is not a property of HRES or of reservations.

- **hres:** the vendor HRES plugin (`qrmi_hres.lua`, unmodified) reading the feed through our `qrmi` shim; it disables a QPU's layer while the feed says it isn't online. No loop takes QPUs out.
- **reservations:** HRES licenses without the plugin, plus one `Flags=LICENSE_ONLY` reservation per published recal on that QPU's license (exact start and end, second precision). Classical jobs are not blocked.
- **Two overlap rows.** "Recal overlap" is the PR #5 sweep metric: windows from the loop's logged QPU_OUT/QPU_IN, i.e. poll times up to 10 s wall (6 feed min) after the feed's true start and end, the same for every policy. A policy that frees a QPU exactly at the true end (reservations) can be charged up to one poll of overlap there that didn't happen on the feed. "vs the feed's true windows" measures against the feed's own recal windows instead (job times mapped to feed time through each run's queue.log; sacct has 1 s = 0.6 feed min resolution).
- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).
- **Trade vs predictive** = (extra QPU+hybrid wait predictive adds) / (recal overlap it saves), per seed; it compares queue-wait minutes with QPU-recal minutes and isn't a cost model. It is only defined where predictive both saves overlap and adds wait; "n/a: predictive waits less" means predictive's total QPU+hybrid wait was lower than the baseline's (negative extra), so there is no trade to price. Saved overlap uses the PR #5 metric, so for reservations it is the poll-time artifact (see the true-window row).

## Recal-overlap jobs

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 6 | 3 | 3 | 3 | 0 |
| 2 | 5 | 2 | 3 | 1 | 0 |
| 3 | 6 | 2 | 2 | 2 | 0 |
| 4 | 3 | 2 | 3 | 1 | 0 |
| 5 | 7 | 2 | 2 | 2 | 0 |
| **median** | 6 | 2 | 3 | 2 | 0 |

*hres and reservations pin each QPU job to one QPU (26.11.0 rejects qpu0:1|qpu1:1); static/reactive/predictive use either QPU, so part of their wait gap may be request type, not mechanism.*

## Recal overlap (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 143.4 | 62.4 | 65.4 | 6.6 | 0 |
| 2 | 99.6 | 65.4 | 68.4 | 0.6 | 0 |
| 3 | 151.8 | 106.8 | 95.4 | 7.2 | 0 |
| 4 | 57 | 45 | 48 | 4.2 | 0 |
| 5 | 102.6 | 39 | 40.2 | 7.2 | 0 |
| **median** | 102.6 | 62.4 | 65.4 | 6.6 | 0 |

## Recal overlap vs the feed's true windows (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 144.6 | 72.9 | 65.1 | 0.3 | 0 |
| 2 | 101.8 | 80 | 67.5 | 0 | 0 |
| 3 | 145.5 | 104.3 | 104 | 0 | 0 |
| 4 | 56 | 48.6 | 48.6 | 0 | 0 |
| 5 | 110.4 | 46.4 | 46.9 | 0 | 0 |
| **median** | 110.4 | 72.9 | 65.1 | 0 | 0 |

## QPU-only wait median (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0.6 | 45 | 1.8 |
| 2 | 0 | 0 | 1.2 | 25.8 | 1.8 |
| 3 | 0 | 6 | 9 | 78.6 | 24.6 |
| 4 | 0 | 0 | 0 | 0 | 1.8 |
| 5 | 0 | 1.2 | 9.3 | 2.7 | 1.8 |
| **median** | 0 | 0 | 1.2 | 25.8 | 1.8 |

## QPU-only wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 15.6 | 75.6 | 33.6 | 231.6 | 114 |
| 2 | 31.2 | 31.8 | 60 | 229.2 | 77.4 |
| 3 | 25.8 | 38.4 | 136.2 | 258 | 135.6 |
| 4 | 0.6 | 0.6 | 33.6 | 176.4 | 31.8 |
| 5 | 30 | 84.6 | 151.8 | 223.2 | 169.8 |
| **median** | 25.8 | 38.4 | 60 | 229.2 | 114 |

## Hybrid wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 0.6 | 13.8 | 80.4 | 183.6 | 145.2 |
| 2 | 41.4 | 42 | 78.6 | 125.4 | 70.2 |
| 3 | 46.2 | 45.6 | 118.8 | 220.2 | 149.4 |
| 4 | 8.4 | 11.4 | 49.8 | 120.6 | 22.8 |
| 5 | 1.2 | 1.2 | 1.8 | 222.6 | 124.8 |
| **median** | 8.4 | 13.8 | 78.6 | 183.6 | 124.8 |

## Classical wait p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 1.2 | 1.2 | 1.2 | 1.2 | 16.8 |
| 2 | 14.4 | 14.4 | 0.6 | 0.6 | 15.6 |
| 3 | 11.4 | 12 | 1.8 | 1.8 | 16.2 |
| 4 | 1.8 | 1.8 | 0.6 | 1.8 | 1.2 |
| 5 | 1.2 | 6 | 0.6 | 1.2 | 1.8 |
| **median** | 1.8 | 6 | 0.6 | 1.2 | 15.6 |

## Completion p95 (feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) | predictive (26.11.0) |
|---|---|---|---|---|---|
| 1 | 79.2 | 111 | 108 | 216.6 | 169.8 |
| 2 | 118.2 | 118.2 | 118.2 | 179.4 | 128.4 |
| 3 | 144.6 | 144.6 | 145.8 | 290.4 | 212.4 |
| 4 | 117 | 117 | 117 | 165.6 | 118.2 |
| 5 | 82.2 | 92.4 | 121.8 | 247.8 | 172.8 |
| **median** | 117 | 117 | 118.2 | 216.6 | 169.8 |

## Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | static (26.11.0) | reactive (26.11.0) | hres (26.11.0) | reservations (26.11.0) |
|---|---|---|---|---|
| 1 | 6.4 (143.4 / 920.4) | 12.6 (62.4 / 786.6) | 11 (65.4 / 719.4) | n/a: predictive waits less (6.6 / -1204.2) |
| 2 | 2.6 (99.6 / 256.8) | 3.7 (65.4 / 238.8) | n/a: predictive waits less (68.4 / -11.4) | n/a: predictive waits less (0.6 / -772.2) |
| 3 | 4.8 (151.8 / 733.2) | 6.1 (106.8 / 651.6) | 1.5 (95.4 / 141) | n/a: predictive waits less (7.2 / -1305) |
| 4 | 2 (57 / 116.4) | 2.3 (45 / 105.6) | n/a: predictive waits less (48 / -12.6) | n/a: predictive waits less (4.2 / -517.8) |
| 5 | 7.4 (102.6 / 763.8) | 13 (39 / 508.8) | 6.5 (40.2 / 259.8) | n/a: predictive waits less (7.2 / -470.4) |
| **median ratio** (seeds where defined) | 4.8 (n=5) | 6.1 (n=5) | 6.5 (n=3; excludes seeds 2 and 4, where predictive waited less) | – (n=0) |

*hres and reservations pin each QPU job to one QPU (26.11.0 rejects qpu0:1|qpu1:1); static/reactive/predictive use either QPU, so part of their wait gap may be request type, not mechanism.*
