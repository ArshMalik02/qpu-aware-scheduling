# Week 5 baselines: static, reactive, hres, reservations, predictive (simulated)

Everything is **simulated**: QPUs are Slurm GRES counters or HRES licenses on the Docker cluster, jobs run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min) with an exact forecast. Drift, the recal schedule and job times are assumed. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, 10 s poll, and the same job manifest.

**Slurm version per column** (in the header; a 26.05.2 value is marked †): static, reactive and predictive come from the 26.11.0 reruns where they exist, else from the PR #5 sweep on 26.05.2. hres and reservations only exist on 26.11.0.

**How each requests the QPU:** static, reactive and predictive use the `qpu` GRES, so Slurm puts a job on whichever QPU is free. hres and reservations use an HRES license, which on 26.11.0 can't be requested as "either QPU", so each QPU/hybrid job names one, round-robin in manifest order. That alone can lengthen their waits and is not a property of HRES or of reservations.

- **hres:** the vendor HRES plugin (`qrmi_hres.lua`, unmodified) reading the feed through our `qrmi` shim; it disables a QPU's layer while the feed says it isn't online. No loop takes QPUs out.
- **reservations:** HRES licenses without the plugin, plus one `Flags=LICENSE_ONLY` reservation per published recal on that QPU's license (exact start and end, second precision). Classical jobs are not blocked.
- **Two overlap rows.** "Recal overlap" is the PR #5 sweep metric: windows from the loop's logged QPU_OUT/QPU_IN, i.e. poll times up to 10 s wall (6 feed min) after the feed's true start and end, the same for every policy. A policy that frees a QPU exactly at the true end (reservations) can be charged up to one poll of overlap there that didn't happen on the feed. "vs the feed's true windows" measures against the feed's own recal windows instead (job times mapped to feed time through each run's queue.log; sacct has 1 s = 0.6 feed min resolution).
- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).
- **Trade vs predictive** = (extra QPU+hybrid wait predictive adds) / (recal overlap it saves), per seed; it compares queue-wait minutes with QPU-recal minutes and isn't a cost model. – where the baseline's overlap is no larger than predictive's.

## Recal-overlap jobs

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 6† | 2† | 3 | 3 | 0† |
| 2 | 5† | 3† | 3 | 1 | 0† |
| 3 | 6† | 2† | 2 | 2 | 0† |
| 4 | 8† | 2† | 3 | 1 | 0† |
| 5 | 3† | 1† | 2 | 2 | 0† |
| **median** | 6 | 2 | 3 | 2 | 0 |

## Recal overlap (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 116.4† | 69† | 65.4 | 6.6 | 0† |
| 2 | 91.8† | 67.2† | 68.4 | 0.6 | 0† |
| 3 | 185.4† | 65.4† | 95.4 | 7.2 | 0† |
| 4 | 75† | 21† | 48 | 4.2 | 0† |
| 5 | 127.8† | 96.6† | 40.2 | 7.2 | 0† |
| **median** | 116.4 | 67.2 | 65.4 | 6.6 | 0 |

## Recal overlap vs the feed's true windows (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 122.4† | 75.5† | 65.1 | 0.3 | 0† |
| 2 | 101.8† | 69.3† | 67.5 | 0 | 0† |
| 3 | 182.2† | 71.6† | 104 | 0 | 0† |
| 4 | 60.6† | 22.4† | 48.6 | 0 | 0† |
| 5 | 131.8† | 100† | 46.9 | 0 | 0† |
| **median** | 122.4 | 71.6 | 65.1 | 0 | 0 |

## QPU-only wait median (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 0† | 0† | 0.6 | 45 | 2.4† |
| 2 | 0.3† | 0† | 1.2 | 25.8 | 1.5† |
| 3 | 0† | 10.2† | 9 | 78.6 | 30.6† |
| 4 | 0† | 0† | 0 | 0 | 1.8† |
| 5 | 0† | 0.3† | 9.3 | 2.7 | 2.7† |
| **median** | 0 | 0 | 1.2 | 25.8 | 2.4 |

## QPU-only wait p95 (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 16.2† | 81† | 33.6 | 231.6 | 121.8† |
| 2 | 32.4† | 31.2† | 60 | 229.2 | 77.4† |
| 3 | 24.6† | 44.4† | 136.2 | 258 | 141.6† |
| 4 | 1.8† | 3† | 33.6 | 176.4 | 33† |
| 5 | 30† | 30† | 151.8 | 223.2 | 175.8† |
| **median** | 24.6 | 31.2 | 60 | 229.2 | 121.8 |

## Hybrid wait p95 (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 1.2† | 6† | 80.4 | 183.6 | 156† |
| 2 | 40.8† | 41.4† | 78.6 | 125.4 | 67.2† |
| 3 | 46.2† | 46.2† | 118.8 | 220.2 | 161.4† |
| 4 | 9† | 17.4† | 49.8 | 120.6 | 23.4† |
| 5 | 1.2† | 1.2† | 1.8 | 222.6 | 130.8† |
| **median** | 9 | 17.4 | 78.6 | 183.6 | 130.8 |

## Classical wait p95 (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 1.2† | 1.2† | 1.2 | 1.2 | 13.2† |
| 2 | 8.4† | 14.4† | 0.6 | 0.6 | 10.8† |
| 3 | 12† | 12† | 1.8 | 1.8 | 10.8† |
| 4 | 1.8† | 1.8† | 0.6 | 1.8 | 1.8† |
| 5 | 0.6† | 0.6† | 0.6 | 1.2 | 1.8† |
| **median** | 1.8 | 1.8 | 0.6 | 1.2 | 10.8 |

## Completion p95 (feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) | predictive (26.05.2) |
|---|---|---|---|---|---|
| 1 | 79.2† | 111.6† | 108 | 216.6 | 172.8† |
| 2 | 118.2† | 118.8† | 118.2 | 179.4 | 118.2† |
| 3 | 144.6† | 144.6† | 145.8 | 290.4 | 223.8† |
| 4 | 117† | 117† | 117 | 165.6 | 118.8† |
| 5 | 82.2† | 82.2† | 121.8 | 247.8 | 178.8† |
| **median** | 117 | 117 | 118.2 | 216.6 | 172.8 |

## Trade vs predictive (ratio extra/saved; saved / extra in feed min)

| Seed | static (26.05.2) | reactive (26.05.2) | hres (26.11.0) | reservations (26.11.0) |
|---|---|---|---|---|
| 1 | 8.7 (116.4 / 1016.4) | 13.4 (69 / 922.1) | 12.5 (65.4 / 815.9) | -167.8 (6.6 / -1107.7) |
| 2 | 2.8 (91.8 / 259.2) | 3.9 (67.2 / 259.8) | -0.1 (68.4 / -4.8) | -1276 (0.6 / -765.6) |
| 3 | 4.4 (185.4 / 816) | 10.3 (65.4 / 672.6) | 2.4 (95.4 / 225.6) | -169.5 (7.2 / -1220.4) |
| 4 | 2 (75 / 147) | 6.1 (21 / 128.4) | 0.4 (48 / 21.6) | -115.1 (4.2 / -483.6) |
| 5 | 6.3 (127.8 / 804.6) | 8 (96.6 / 775.8) | 7.4 (40.2 / 298.8) | -59.9 (7.2 / -431.4) |
| **median ratio** | 4.4 | 8 | 2.4 | -167.8 |
