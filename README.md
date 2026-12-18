# qpu-aware-scheduling

[![CI](https://github.com/ArshMalik02/qpu-aware-scheduling/actions/workflows/ci.yml/badge.svg)](https://github.com/ArshMalik02/qpu-aware-scheduling/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**Scheduling hybrid quantum-classical jobs on HPC clusters using live QPU state (simulated).**

> A scheduler only knows what it's told.

Slurm sees a QPU as a counter: 1 or 0. It doesn't know whether a device is mid-recalibration,
drifting, or about to go down, so it can hand a hybrid job CPU/GPU nodes for a QPU the job
can't use yet. This project tells the scheduler more, in several ways, and measures what each
one buys and what it costs in queue wait.

### Everything here is simulated

- **The cluster:** Slurm in Docker, on one host. The default is **Slurm 26.05.2**; there is
  also **Slurm 26.11.0** with the vendor HRES Lua plugin.
- **The QPUs:** Slurm GRES counters and HRES licenses.
- **The quantum jobs:** they run on the **Qiskit Aer** simulator.
- **Calibration:** a seeded, simulated feed provides the calibration state, recal schedule,
  forecast errors and drift.
- **Assumptions:** every model, schedule and drift parameter is an assumption, not a measurement
  of real hardware.
- **Scale:** **234 committed runs** across 10 workload seeds. **190 unit tests**: 51 feed, 14
  workload and 125 policy.

All claims below are about scheduling systems, not physics.

## Headline findings (simulated)

Every number below is in **feed minutes**, unless it is labelled as a fraction. Each one is read
from a committed table in [`results/`](results/README.md). The feed runs at 36×, so 1 wall
second is 0.6 feed minutes. For seed N, every policy gets the same job manifest (workload seed N)
and the same feed (feed seed 100+N). p95 over at most 20 jobs is the maximum, so a p95 is one
job.

### Week 4–5: static, reactive, hres, reservations, predictive

**Source:** [`week5_combined.md`](results/week5_combined.md), Slurm 26.11.0, medians over
seeds 1–5.

| Policy | How it handles a recal | Overlap with true recal windows | QPU-only wait p95 | Hybrid wait p95 | Completion p95 |
|---|---|---|---|---|---|
| static | Slurm today: the QPU always counts as available | 110.4 | 25.8 | 8.4 | 117 |
| reactive | a loop takes a QPU out while the feed says it isn't online | 72.9 | 38.4 | 13.8 | 117 |
| hres | the vendor HRES plugin, unmodified, reading the feed | 65.1 | 60 | 78.6 | 118.2 |
| reservations | one license-only reservation per published recal | 0 | 229.2 | 183.6 | 216.6 |
| predictive | reactive, plus a gate that starts a QPU job only if its time limit ends before that QPU's next recal | 0 | 114 | 124.8 | 169.8 |

**Reacting to the status (reactive, hres) cuts overlap, but doesn't remove it.** A job that is
already running when a recal starts keeps running. **Acting on the published schedule removes
overlap, at a cost in queue wait.** In the 26.05.2 sweep
([`trade_table.md`](results/trade_table.md)), predictive's extra QPU+hybrid wait per seed was
3.9–13.4× the overlap it saved vs reactive.

These zeros hold **by construction**. Here the feed publishes the exact recal start, so they
are not evidence about real recal forecasts.

hres and reservations name one QPU license per job, round-robin, because a license on 26.11.0
can't be requested as "either QPU". That alone can lengthen their waits.

### Step 1: forecast error and pinned predictive

**Source:** [`pinned_forecast_table.md`](results/pinned_forecast_table.md), 26.11.0, seeds 1–5.

- **predictive-pinned** pins each job to one QPU, as the license policies do. It kept 0
  true-window overlap with an exact forecast. Its QPU-only wait p95 was 223.2, against 114 for
  predictive.
- **Forecast-error scenarios E0–E3** run the same workloads under different forecasts. Each
  scenario is an assumption:
  - **E0:** exact forecast.
  - **E1:** each announced recal starts up to ±60 feed min from its published time.
  - **E2:** one unannounced 40-minute on-demand recal per QPU per simulated day.
  - **E3:** both E1 and E2.

  Median overlap with true recal windows:

| Scenario | reservations | predictive | predictive-pinned | reactive |
|---|---|---|---|---|
| E0 | 0.2 | 0 | 0 | 68.2 |
| E1 | 42.1 | 0 | 0 | 68.7 |
| E2 | 28.9 | 17.3 | 10.7 | 68.1 |
| E3 | 62 | 19.4 | 12 | 68 |

In E1, all 42.1 of reservations' overlap came from recals that started **later** than
published. A reservation ends on schedule, so a late recal runs past it. The time-limit gate
absorbed the same errors.

### Step 2: reservations-hres, TIGHT time limits, announcement lead time

**Source:** [`step2_table.md`](results/step2_table.md), 26.11.0, seeds 1–5.

**Block A, reservations plus the vendor HRES plugin's live status (reservations-hres).** This
closed the late-recal gap in E1 (42.1 → 0). Under E2 and E3 it still overlapped, at 19.8 and
19.2, because no schedule can reserve around an unannounced recal.

**Block B, TIGHT time limits (E1).** Tighter limits shortened the waits, most of all for
reservations' QPU-only jobs and predictive-pinned's hybrid jobs:

| Policy | QPU-only wait p95, current → TIGHT | Hybrid wait p95, current → TIGHT |
|---|---|---|
| reservations | 241.2 → 165.6 | 181.2 → 159 |
| reservations-hres | 241.2 → 234 | 189.6 → 157.2 |
| predictive | 114.6 → 114 | 104.4 → 90 |
| predictive-pinned | 224.4 → 210 | 188.4 → 127.8 |

They left overlap as it was: reservations 42.1 → 42.3, and 0 → 0 for the three schedule-aware
policies.

**Block C, announcement lead time (E2).** If a recal is announced only L minutes ahead, overlap
with announced recals was:

- **L = 30:** 40, for reservations, reservations-hres and predictive-pinned;
- **L = 120:** 0;
- **unlimited lead:** 0.

The QPU-only wait p95 shows the cost: 110.4–117 at L = 30, 168.6–177 at L = 120, and
223.2–229.2 with unlimited lead. **How far ahead the scheduler is told matters as much as what
it is told.**

### Steps 3 and 3b: calibration drift

**Sources:** [`step3_table.md`](results/step3_table.md) and
[`step3b_table.md`](results/step3b_table.md), 26.11.0. Step 3 ran seeds 1–5; Step 3b added
seeds 6–10 for the two main arms.

**The drift model (assumed).** Each QPU's simulated error ratio grows after every recal. An
unannounced 40-minute drift recal fires when the ratio reaches a threshold. The parameters
(R = 0.07/feed h, S = 0.5, T = 0.5, R0 = 0.07/feed h, Q = 1.25) are assumptions.

**The two main arms:**

- **A1 (drift hidden):** predictive-pinned, with no drift reading published.
- **A2 (drift published):** predictive-pinned-drift. The gate also refuses a job whose
  projected ratio at its end would reach the threshold.

**Overlap with drift recals, pooled over 10 seeds:** A1 overlapped on 3 of 10 seeds, 4 jobs
in total (28.9, 8.4, 40 and 40). A2 overlapped on 0 of 10.

**The cost in queue wait.** A2 − A1, the summed QPU+hybrid wait per seed:

- higher on 7 seeds, lower on 2, equal on 1;
- median 100.2;
- range −12 to 1572.6.

The extra wait prevented overlap on only 3 of the 7 seeds where A2 waited longer.

**Seed 7: a queue cascade.** The drift rule held the two jobs that had overlapped drift recals
in A1. After the drift recal, the gap to the next scheduled recal was shorter than their time
limits, so the recal rule then kept them past that recal too. Later jobs on both QPUs queued behind
them, and A2 − A1 reached 1572.6. A2 also started more of seed 7's jobs above Q: 0.3171, vs
0.2439 for A1. The rule caps the projected ratio at a job's end, not the ratio at its start.

**Seed 6: hold flapping, and a job sacct never saw.** In A2, one job (qpu-045) was released and
re-held several times on noisy readings near the threshold. Other jobs took its slot, and it
never ran: it was still "PENDING (JobHeldUser)" after waiting at least 601.8 when the drain ended.

- A held job never becomes eligible, so `sacct -S` leaves it out, and the run's sanity checks
  passed anyway.
- The Step 3b table finds such jobs by comparing submissions with sacct and marks the affected
  values §.

**A 1 s sacct boundary artifact.** sacct records starts to the second (0.6 feed min). Four
Step 3 starts landed in the last second of a recal, which made them look like starts at the
pre-reset ratio (e.g. 1.6294 instead of 1.0).

- The tables report both raw values and values with these starts corrected.
- No start in seeds 6–10 needed correcting.
- Corrected median fraction of jobs started above Q, pooled: A1 0.2, A2 0.17.

**Bottom line:** publishing drift helped this gate avoid drift recals in this simulation. The
cost was a long-tailed queue-wait penalty, driven by a few jobs per seed. Ten seeds and one
drift parameter set are not enough to generalize. The full details are in
[DEVLOG.md](DEVLOG.md).

## The gap (Week 1 reading)

From the QRMI SPANK plugin source and the docs I read (full sources and commits:
[docs/landscape.md](docs/landscape.md)):

| System | How Slurm sees the QPU | Live QPU state that reaches the scheduler |
|---|---|---|
| [QRMI / spank-plugins](https://github.com/qiskit-community/spank-plugins) | `--qpu=` SPANK option mapped to `qrmi_config.json` | Plugin: none. The QPU is checked inside the job *after* nodes are allocated; on failure the job is cancelled |
| [QRMI license poller (reference example)](https://github.com/qrmi-community/slurm_poller_daemon_example) | Slurm dynamic license per backend (`--licenses=`) | Ready/busy only, polled every `poll_interval` s; jobs pend while busy, offline or paused |
| [QDMI (MQT Core docs)](https://mqt.readthedocs.io/projects/core/en/latest/qdmi/slurm.html) | One Slurm license per device | Up/down only, at admission (a documented license monitor) |
| [LRZ / MQSS](https://arxiv.org/abs/2608.14827) | GRES `qpu` + prolog | None in the public code; recal handled by the vendor stack |

I haven't found published work where calibration or recalibration state reaches Slurm
placement or backfill as anything more than an up/busy flag (no drift, no recal windows, no
prediction). The closest measured work, [Rocco et al., QCE25](https://arxiv.org/abs/2508.04217),
cuts classical node-seconds compared with static allocation on Slurm. It does this by releasing
nodes per job phase, not by using QPU state. If you know of more, please open an issue.

## Reproduce

### (a) Quick: no Docker, about a minute

You need Python 3.11+ and only the standard library.

```bash
make test     # 190 unit tests: feed, workload generator, policies
make verify   # regenerate all 8 result tables from the committed runs into a temp dir,
              # diff them byte for byte against results/, and check the independent
              # Step 3b recompute finds 0 mismatches (exits non-zero on any difference)
```

- `make tables` rewrites the tables in place.
- CI runs `make test` and `make verify` on every push to `main` and on every pull request.

### (b) Full: re-run the cluster experiments with Docker

You need Docker with Compose. The first cluster build compiles Slurm and takes about 10–20
minutes. Each run takes about 30–45 wall minutes.

```bash
cd cluster && docker compose up -d --build   # 2-node Slurm 26.05.2 cluster (default), each node with qpu:1
./verify_qpu.sh && cd ..                     # sinfo shows qpu:1 on c1,c2; 3-job contention test

make sweep SEEDS=1 POLICIES=predictive FORCE=1   # one Week 4 sweep run on 26.05.2
```

**Slurm 26.11.0 with the HRES plugin** (Week 5 onwards):

- Set `CLUSTER_ENV_FILE=.env.26.11`, for example
  `CLUSTER_ENV_FILE=.env.26.11 make sweep SEEDS=1 POLICIES=predictive FORCE=1`.
- To bring the cluster up by hand, use
  `docker compose --env-file .env.26.11 --profile reactive up -d --build`; see
  [cluster/README.md](cluster/README.md).
- The stage runners below export `CLUSTER_ENV_FILE=.env.26.11` themselves.

| Stage | Runner |
|---|---|
| Week 5 | `policy/run_week5.sh` |
| Step 1 | `policy/run_pinned_fe.sh` |
| Step 2 | `policy/run_step2.sh` |
| Step 3 | `policy/run_step3.sh` |
| Step 3b | `policy/run_step3b.sh` |

**How the runners behave:**

- They check each run's manifest against `results/static/seed<N>/`.
- They are resumable: a committed run whose checks pass is skipped. To redo one, delete its
  directory first.
- For the Step 2, 3 and 3b runners, `DRY_RUN=1` shows what would run, without running it.
- These runners, and `run_forecast_err.sh`, **commit and push** each finished run directory,
  so run them on a branch of your own fork. `make sweep` does neither.
- Run one cluster at a time.

Afterwards, `make verify` reports any table that no longer matches the committed one, and
`make tables` rewrites them.

## Repository layout

| Path | Contents |
|---|---|
| `cluster/` | Docker Slurm cluster with a `qpu` GRES, and the 26.11.0 + HRES setup (`.env.26.11`, `config/26.11/`) |
| `feed/` | Simulated QPU calibration feed: status, recal schedule, forecast error, drift; QRMI `ResourceStatus` shape |
| `workload/` | Seeded workload generator: QPU-only, hybrid and classical jobs with per-job time limits |
| `policy/` | Policies (static, reactive, predictive, hres, reservations, reservations-hres, predictive-pinned, predictive-pinned-drift), runners, `summarize.py`, table generators, `reproduce_tables.py`; see [policy/README.md](policy/README.md) |
| `results/` | 234 committed run directories and the 8 result tables; see [results/README.md](results/README.md) |
| `jobs/` | Qiskit Aer jobs through `--gres=qpu:1` (Bell circuit, toy VQE) |
| `docs/landscape.md` | Where QPU state does and doesn't reach the scheduler |
| `experiments/week0/` | Overcommit test, GRES patch, sbatch scripts |
| `DEVLOG.md` | What I ran, what I saw, what broke |

## Scope and limitations

- **No real QPU.** The QPU is a Slurm GRES counter or HRES license, and quantum jobs run on Aer
  on CPUs. The calibration feed is a model, and its recal schedule, forecast errors, drift
  model, reading noise and job hold times are all assumed.
- **A small cluster:** 2 nodes, 2 QPUs, 30-minute workloads.
  - Most comparisons use 5 seeds; the Step 3b drift arms use 10.
  - Each policy and seed ran once.
  - Several differences rest on a handful of jobs.
- **HRES is tested, but only in simulation.** The vendor HRES plugin runs unmodified on Slurm
  26.11.0 (`hres`, `reservations-hres`), reading a simulated feed through a local `qrmi` shim.
  The predictive gates run outside the scheduler: they hold and release jobs with `scontrol`.
- **Exact forecasts by default.** The 0-overlap results for the schedule-aware policies come
  from the feed publishing the true recal start. Steps 1–2 test a few assumed error and
  lead-time scenarios.
- **Not measured:** classical node-seconds idle, and QPU utilization.
- **Runs on one host.** The cluster image has been built and run on x86_64 Linux and on aarch64
  (Apple M1, Docker Desktop). Timing varies by host, so compare policies within a seed, not
  across machines.

## Roadmap

- [x] Week 0: Slurm internals, overcommit test, fake `qpu` GRES
- [x] Week 1: landscape: where QPU state does and doesn't enter scheduling
- [x] Week 2: cluster in this repo, plus a Qiskit Aer job through `--gres=qpu:1`
- [x] Week 3: simulated calibration/recal feed (QRMI `ResourceStatus` shape)
- [x] Week 4: static vs reactive vs predictive on Slurm 26.05.2, 5 seeds, plus forecast error
- [x] Week 5: Slurm 26.11.0 + vendor HRES plugin; hres and reservations baselines
- [x] Step 1: pinned predictive; forecast-error scenarios E0–E3
- [x] Step 2: reservations-hres, TIGHT time limits, announcement lead time
- [x] Steps 3 and 3b: calibration drift and a drift-aware gate, 10 seeds
- [x] Step 4: v1.0 code freeze, `make verify`, CI
- [ ] Write-up (arXiv link to be added when posted)
- [ ] QRMI against a simulator; classical node-seconds and QPU utilization
- [ ] A state-aware policy inside the scheduler (for example `job_submit` Lua) instead of an external gate
- [ ] Open an upstream discussion

## Citation

If you use this code or its results, please cite it using [CITATION.cff](CITATION.cff); GitHub
shows a "Cite this repository" button for it. An arXiv link will be added here when the write-up
is posted.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md). Issues and
corrections are welcome.

## License

Apache-2.0; see [LICENSE](LICENSE). Some third-party components keep their own licenses:
`cluster/` is derived from slurm-docker-cluster (MIT), and
`cluster/config/26.11/hres/qrmi_hres.lua` is the Apache-2.0 Slurm HRES plugin. See
[NOTICE](NOTICE) for details.
