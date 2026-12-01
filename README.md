# qpu-aware-scheduling

**Scheduling hybrid quantum-classical jobs on HPC clusters using live QPU state.**

> A scheduler only knows what it's told.

Today Slurm sees a QPU as a counter: 1 or 0. It doesn't know whether the device is mid-recalibration, drifting, or about to go down, so a hybrid job can be handed CPU/GPU nodes for a QPU it can't use yet. This project is an experiment, built in public, in telling the scheduler more, and measuring whether it helps.

**Everything here is simulated.** The QPUs are Slurm GRES counters, the quantum jobs run on the Qiskit Aer simulator, and QPU calibration state comes from a simulated feed. Every result is labeled simulated. It all runs in Docker on one machine: the cluster and the reactive baseline have run on an M1 Mac and on x86_64 Linux; the sweep and forecast-error runs below were on x86_64 Linux.

## Findings so far (simulated)

Three ways to schedule around QPU recalibrations on a 2-node Slurm cluster with 2 simulated QPUs, 5 seeded workloads each:

1. **Static** (Slurm today: the QPU is always "available"): QPU and hybrid jobs ran on a QPU while it was recalibrating in every seed, a median of 116.4 feed minutes per run.
2. **Reactive** (like Slurm 26.11's HRES plugin: take a QPU out while it isn't online): cut that to a median of 67.2. What's left is jobs already running when a recal starts, which reacting can't prevent.
3. **Predictive** (reactive, plus: start a QPU job only if its time limit ends before that QPU's next recal): 0 in every seed, but **by construction**, because the simulated feed publishes the exact recal start. It costs queue wait: per seed, the extra QPU+hybrid wait was 3.9–13.4× the overlap it saved vs reactive.
4. **With a wrong forecast** (published recal start off by up to ±120 feed min): overlap came back in 1 of 5 seeds (2 jobs, 37.8 feed min, vs 65.4 for reactive on that seed). The time-limit slack absorbed most errors, and in other cases no QPU job was running near the real start.

Small samples, assumed drift, recal schedule and job times: these are observations from a simulation, not claims about real QPUs. Details and caveats below and in [DEVLOG.md](DEVLOG.md).

## The gap (Week 1 reading)

From the QRMI SPANK plugin source and the docs I read (full sources and commits: [docs/landscape.md](docs/landscape.md)):

| System | How Slurm sees the QPU | Live QPU state that reaches the scheduler |
|---|---|---|
| [QRMI / spank-plugins](https://github.com/qiskit-community/spank-plugins) | `--qpu=` SPANK option mapped to `qrmi_config.json` | Plugin: none. The QPU is checked inside the job *after* nodes are allocated; on failure the job is cancelled |
| [QRMI license poller (reference example)](https://github.com/qrmi-community/slurm_poller_daemon_example) | Slurm dynamic license per backend (`--licenses=`) | Ready/busy only, polled every `poll_interval` s; jobs pend while busy, offline or paused |
| [QDMI (MQT Core docs)](https://mqt.readthedocs.io/projects/core/en/latest/qdmi/slurm.html) | One Slurm license per device | Up/down only, at admission (a documented license monitor) |
| [LRZ / MQSS](https://arxiv.org/abs/2608.14827) | GRES `qpu` + prolog | None in the public code; recal handled by the vendor stack |

I haven't found published work where calibration or recalibration state reaches Slurm placement or backfill as anything more than an up/busy flag (no drift, no recal windows, no prediction). Closest measured work: [Rocco et al., QCE25](https://arxiv.org/abs/2508.04217) cuts classical node-seconds vs static allocation on Slurm by releasing nodes per job phase, not QPU state. If you know of more, please open an issue.

## What's built

- **Week 0:** Slurm internals on a local [slurm-docker-cluster](https://github.com/giovtorres/slurm-docker-cluster) (Slurm 26.05.2) on an M1 Mac. Slurm sees 8 CPUs on a 4-CPU VM, so 8 concurrent jobs ran **2.16x** slower than one: the scheduler trusts what nodes report. A fake `qpu` GRES: with 3 jobs on 2 QPUs, the third pends on `Resources` while both nodes have idle CPUs.
- **Week 1:** where QPU state does and doesn't reach the scheduler ([docs/landscape.md](docs/landscape.md), summarized above).
- **Week 2:** the cluster in this repo ([cluster/](cluster/), one `docker compose up`), and Qiskit Aer jobs through `--gres=qpu:1` ([jobs/](jobs/)): a Bell circuit and a toy VQE loop. In the toy loop the simulated quantum calls are about two-thirds of each iteration, but the job holds its QPU for the whole run.
- **Week 3:** a seeded, simulated calibration feed ([feed/](feed/)): per-QPU status, the next recalibration, error metrics, and the QRMI `ResourceStatus` shape the HRES plugin reads.
- **Week 4:** three policies ([policy/](policy/)) and a seeded workload generator ([workload/](workload/)):
  - **reactive:** a loop that polls the feed every 10 s and sets a node's `Gres=qpu:0/1`, so CPU-only jobs keep running while its QPU is out;
  - **predictive:** the reactive loop plus a gate that holds QPU jobs and releases each one only onto a QPU it fits before (`ExcNodeList` for the rest);
  - a resumable sweep runner, and a forecast-error experiment.
  - Along the way: on Slurm 26.05.2 a pending QPU job can get stuck in `BadConstraints` when every QPU goes out, and while every QPU is out, `sbatch --hold` accepts a QPU job that a plain `sbatch` rejects. Both are written up in [policy/README.md](policy/README.md).

Every run, number and bug: [DEVLOG.md](DEVLOG.md).

## Results (simulated)

Three policies, 5 seeds each, from [results/sweep_table.md](results/sweep_table.md) and [results/sweep_summary.csv](results/sweep_summary.csv). The calibration feed runs at 36× (1 wall s = 0.6 feed min). For seed N, every policy uses workload seed N and feed seed 100+N, with a byte-identical job manifest. Values are median across seeds [min–max], in feed minutes.

**The predictive policy reads the exact recal start.** The feed's jitter is applied before `next_recal.start` is published, so the published start is when the recal really begins. Predictive's 0 overlap therefore holds by construction under an exact forecast. It is not evidence about real recal forecasts; see the forecast-error results below.

| Metric | static (seeds 1,2,3,4,5) | reactive (seeds 1,2,3,4,5) | predictive (seeds 1,2,3,4,5) |
|---|---|---|---|
| Recal-overlap jobs | 6 [3–8] | 2 [1–3] | 0 [0–0] |
| Recal overlap (feed min) | 116.4 [75–185.4] | 67.2 [21–96.6] | 0 [0–0] |
| QPU-only wait median (feed min) | 0 [0–0.3] | 0 [0–10.2] | 2.4 [1.5–30.6] |
| QPU-only wait p95 (feed min) | 24.6 [1.8–32.4] | 31.2 [3–81] | 121.8 [33–175.8] |
| Hybrid wait p95 (feed min) | 9 [1.2–46.2] | 17.4 [1.2–46.2] | 130.8 [23.4–161.4] |
| Classical wait p95 (feed min) | 1.8 [0.6–12] | 1.8 [0.6–14.4] | 10.8 [1.8–13.2] |
| Completion median (feed min) | 23.1 [15–39.6] | 24 [16.2–44.4] | 32.4 [20.4–48.6] |
| Completion p95 (feed min) | 117 [79.2–144.6] | 117 [82.2–144.6] | 172.8 [118.2–223.8] |
| Submit rejections | 0 [0–0] | 0 [0–1] | 0 [0–0] |
| Gate: jobs kept held at least once | 0 [0–0] | 0 [0–0] | 6 [2–7] |
| Gate: re-holds | 0 [0–0] | 0 [0–0] | 0 [0–1] |

All jobs completed in all 15 runs.

**Recal overlap per seed** (feed min, static → reactive → predictive): seed 1: 116.4 → 69 → 0; seed 2: 91.8 → 67.2 → 0; seed 3: 185.4 → 65.4 → 0; seed 4: 75 → 21 → 0; seed 5: 127.8 → 96.6 → 0.

- **p95 is one job here.** p95 is the value at index int(0.95·n), so for n ≤ 20 it equals the maximum. QPU-only n = 12–19 and hybrid n = 5–13 per seed.
- **The cost of predictive vs reactive varies a lot by seed.** QPU-only wait p95 is 1.5–11× reactive's, hybrid 1.3–109× (the 109× is seed 5, where hybrid n = 5). One multiplier would hide that spread.
- **Submit rejections aren't comparable across policies:** held submits are accepted while every QPU is out.
- **Trade:** per seed, the extra QPU+hybrid queue wait predictive adds is 3.9–13.4× the recal overlap it saves vs reactive, and 2–8.7× vs static. That compares QPU-recal minutes with queue-wait minutes; it isn't a cost model. Per-seed numbers: [results/trade_table.md](results/trade_table.md).

![Recal overlap and QPU-only wait p95 per seed and policy (simulated)](results/sweep.png)

### When the forecast is wrong (simulated)

The feed can publish `next_recal.start` = true start + a seeded offset uniform in [−N, +N] feed minutes, while the recal itself still happens at the true start. Predictive only, same workloads and feed seeds as above ([results/forecast_err/table.md](results/forecast_err/table.md)):

| Seed | Predictive at N = 120: overlap jobs / feed min | Reactive (exact feed): feed min |
|---|---|---|
| 1 | 0 / 0 | 69 |
| 2 | 0 / 0 | 67.2 |
| 3 | 2 / 37.8 | 65.4 |
| 4 | 0 / 0 | 21 |
| 5 | 0 / 0 | 96.6 |

- **Seed 1 at N = 15, 30 and 60 had no overlap either,** but its in-run offsets happened to be small (largest early offset 18.4 feed min at N = 60).
- **All overlap came from recals that started earlier than published.** Recals that started later than published only made jobs wait longer.
- **The gate's slack comes from the time limits** (`1.5 × hold + 30 s`, rounded up to whole minutes). 11 recals came early by more than that slack, and 2 of them caught a running job. In the others, no QPU job was running close enough to the real start; the closest calls missed by 3.6–9.3 feed min.
- One N, five seeds, 4–6 recals per run: observations, not results.

How it's measured, and the limits: [policy/README.md](policy/README.md) and [DEVLOG.md](DEVLOG.md).

## Run it yourself

You need Docker (with Compose) and Python 3.9+. The first cluster build compiles Slurm and takes about 10–20 minutes.

```bash
make test                                   # unit tests: feed, workload generator, policies (no Docker needed)

cd cluster && docker compose up -d --build  # 2-node Slurm 26.05.2 cluster, each node with qpu:1
./verify_qpu.sh && cd ..                    # sinfo shows qpu:1 on c1,c2; 3-job contention test

make sweep SEEDS=1 POLICIES=predictive FORCE=1   # one sweep run (~36 min): same settings as the table above
make sweep SEEDS="1 2 3 4 5" FORCE=1             # every policy x seed (~9 h); prints its wall-time estimate first
```

Each run writes to `results/<policy>/seed<N>/`, overwriting the committed run. Without `FORCE=1` the sweep skips any run that already passed with the same settings, which on a fresh clone is all of them; that's what makes it resumable after an interruption. More: [cluster/README.md](cluster/README.md), [jobs/README.md](jobs/README.md), [feed/README.md](feed/README.md), [policy/README.md](policy/README.md).

## Limits

- **No real QPU.** The QPU is a Slurm GRES counter, quantum jobs run on Aer on CPUs, and the calibration feed is a model: its recal schedule, drift and job hold times are assumed.
- **A small cluster:** 2 nodes, 2 QPUs, 30-minute workloads with 4–6 recals each, 5 seeds.
- **The predictive gate runs outside the scheduler.** It holds and releases jobs with `scontrol`, about once a second. Slurm 26.11's HRES plugin would make this decision inside the scheduler; this repo runs on 26.05.2 and doesn't test HRES itself.
- **Exact forecasts by default.** The 0-overlap result for predictive comes from the feed publishing the true recal start; the forecast-error runs test one error size on five seeds.

## Roadmap

- [x] Week 0: Slurm internals, overcommit test, fake `qpu` GRES
- [x] Week 1: Landscape: where QPU state does and doesn't enter scheduling
- [x] Week 2: Cluster in this repo (`docker compose up`) + a Qiskit Aer job through `--gres=qpu:1`
- [x] Week 3: A simulated calibration/recal feed (QRMI `ResourceStatus` shape)
- [ ] Week 3: QRMI against a simulator (not done yet)
- [x] Week 4: Static vs reactive vs predictive baseline: recal overlap, queue wait, completion (5 seeded runs each), plus a forecast-error experiment
- [ ] Week 4: Classical node-seconds idle and QPU utilization (not measured yet)
- [ ] Week 5: State-aware policy inside Slurm (`job_submit` Lua, or the HRES plugin on 26.11), with the external loop as fallback
- [ ] Week 6: One chart, one table, limits written down; open an upstream discussion

## Repo layout

- `cluster/`: the Docker Slurm cluster with a `qpu` GRES
- `feed/`: the simulated QPU calibration feed
- `jobs/`: simulated Aer jobs through `--gres=qpu:1` (Bell circuit, toy VQE)
- `workload/`: the seeded workload generator (QPU-only, hybrid and classical jobs with per-job time limits)
- `policy/`: the static, reactive and predictive policies, the run scripts, the sweep runner and the result tables
- `results/`: per-run outputs (`results/<policy>/seed<N>/`), the sweep table, chart and trade table, and the forecast-error runs (`results/forecast_err/`)
- `docs/landscape.md`: where QPU state does and doesn't reach the scheduler
- `experiments/week0/`: overcommit test, GRES patch, sbatch scripts
- `DEVLOG.md`: what I ran, what I saw, what broke

## Reproduce Week 0

See [experiments/week0/README.md](experiments/week0/README.md). You need Docker and a clone of slurm-docker-cluster; apply `gres-qpu.patch` for the `qpu` GRES.

## Follow along

Weekly build logs on X: [@arshmalik02](https://x.com/arshmalik02). Issues and corrections welcome.

## License

See [LICENSE](LICENSE).
