#!/usr/bin/env python3
"""Seeded mixed workload for the simulated cluster. SIMULATED jobs only.

Poisson arrivals of three job types:
  qpu       QPU-only: Aer Bell circuit (jobs/aer_bell.py), --gres=qpu:1 -c1
  hybrid    toy VQE loop (jobs/vqe_toy.py) holding 2 CPUs and the QPU, --gres=qpu:1 -c2
  classical CPU-only filler, -c1, no GRES
Each job then holds its resources for a seeded "hold" time (sleep), standing in for
device/compute time. Hold times and the mix are ASSUMED parameters, not measured.

Time limits: each job gets limit_s = ceil(hold_s * F) + P, passed as --time=MM:SS, with
F = 1.5 and P = 30 s by default (--limit-factor, --limit-pad-s; the rule is an
ASSUMPTION). Slurm rounds a time limit up to whole minutes (--time=01:45 becomes
00:02:00 on 26.05.2; --time=00:12 becomes 00:01:00 on 26.11.0, so 60 s is the shortest
effective limit), so the manifest also records slurm_limit_s, the limit Slurm enforces.
hold_s < limit_s <= slurm_limit_s holds for F >= 1 and P > 0 (tested). With the default
F and P the manifest is byte-identical to before; other values only change limit_s,
slurm_limit_s and the manifest's limit_rule string.

--hold-qpu submits QPU and hybrid jobs held (sbatch --hold), for the predictive policy,
which releases each job only once it fits before the next recal. A held submit is
accepted even while every QPU is out, where a plain one is rejected (see submit()).

  gen.py --seed N --manifest m.json            write the manifest only
  gen.py --seed N --manifest m.json --submit   write it, then sbatch each job at its arrival time

The same seed (and parameters) gives a byte-identical manifest. Runs inside slurmctld
for --submit. Stdlib only.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import subprocess
import sys
import time
from pathlib import Path

MIX = {"qpu": 0.4, "hybrid": 0.2, "classical": 0.4}           # assumed
MEAN_HOLD_S = {"qpu": 45.0, "hybrid": 90.0, "classical": 60.0}  # assumed, wall seconds
CPUS = {"qpu": 1, "hybrid": 2, "classical": 1}
MAX_HOLD_S = 240.0


LIMIT_FACTOR, LIMIT_PAD_S = 1.5, 30  # default time-limit rule (assumed)


def limit_for(hold_s: float, factor: float = LIMIT_FACTOR, pad_s: int = LIMIT_PAD_S) -> tuple[int, int]:
    """(limit_s, slurm_limit_s): limit_s = ceil(hold_s * factor) + pad_s, and Slurm's
    whole-minute round-up of it. The product is rounded to 6 decimals before the ceil, so
    float error can't add a second (10.0 * 1.1 = 11.000000000000002 -> 11, not 12)."""
    limit_s = math.ceil(round(hold_s * factor, 6)) + pad_s
    return limit_s, math.ceil(limit_s / 60) * 60


def limit_rule(factor: float = LIMIT_FACTOR, pad_s: int = LIMIT_PAD_S) -> str:
    """The manifest's limit_rule string (the default one is unchanged from before)."""
    return f"limit_s = ceil(hold_s * {factor:g}) + {pad_s:g}; Slurm rounds up to whole minutes"


def time_arg(limit_s: int) -> str:
    return f"--time={limit_s // 60:02d}:{limit_s % 60:02d}"


def make_manifest(seed: int, duration_min: float, rate_per_min: float,
                  limit_factor: float = LIMIT_FACTOR, limit_pad_s: int = LIMIT_PAD_S) -> dict:
    r = random.Random(seed)
    jobs, t, horizon = [], 0.0, duration_min * 60
    while True:
        t += r.expovariate(rate_per_min / 60.0)
        if t >= horizon:
            break
        kind = r.choices(list(MIX), weights=list(MIX.values()))[0]
        hold = min(MAX_HOLD_S, r.expovariate(1.0 / MEAN_HOLD_S[kind]))
        hold = round(hold, 1)
        limit_s, slurm_limit_s = limit_for(hold, limit_factor, limit_pad_s)
        jobs.append({"idx": len(jobs), "type": kind, "arrival_s": round(t, 2),
                     "hold_s": hold, "limit_s": limit_s, "slurm_limit_s": slurm_limit_s,
                     "cpus": CPUS[kind], "qpu": kind != "classical"})
    return {"seed": seed, "duration_min": duration_min, "rate_per_min": rate_per_min,
            "mix": MIX, "mean_hold_s": MEAN_HOLD_S, "max_hold_s": MAX_HOLD_S,
            "limit_rule": limit_rule(limit_factor, limit_pad_s),
            "assumed": True, "simulated": True, "jobs": jobs}


QPU_LICENSES = ("qpu0", "qpu1")


def license_for(manifest: dict) -> dict[int, str]:
    """Slurm 26.11 HRES license per QPU/hybrid job: round-robin in manifest order (pure).

    HRES licenses can't be requested as "either QPU" on 26.11.0 (`-L "qpu0:1|qpu1:1"`
    is rejected with "Invalid license specification"), so each job names one QPU.
    Round-robin over the QPU/hybrid jobs in manifest order keeps it deterministic and
    balanced, and leaves the manifest itself unchanged.
    """
    qjobs = [j for j in manifest["jobs"] if j["qpu"]]
    return {j["idx"]: QPU_LICENSES[k % len(QPU_LICENSES)] for k, j in enumerate(qjobs)}


def sbatch_args(job: dict, out_dir: str, hold_qpu: bool = False, license: str | None = None,
                gres_too: bool = False) -> list[str]:
    name = f"{job['type']}-{job['idx']:03d}"
    args = ["sbatch", "--parsable", "-J", name, f"-c{job['cpus']}", "--mem=500M",
            time_arg(job["limit_s"]), "-o", f"{out_dir}/{name}_%j.out",
            f"--export=ALL,JOBS_OUT_DIR={out_dir}"]
    if job["qpu"] and license and gres_too:
        # predictive-pinned: the GRES keeps the GRES-out loop and held submit working;
        # the HRES license pins the job to that QPU's node.
        args += ["--gres=qpu:1", f"--licenses={license}:1"]
        if hold_qpu:
            args.append("--hold")
    elif job["qpu"] and license:
        args.append(f"--licenses={license}:1")   # Slurm 26.11 HRES license (layer on that QPU's node)
    elif job["qpu"]:
        args.append("--gres=qpu:1")
        if hold_qpu:
            args.append("--hold")
    body = {"qpu": "python3 /data/jobs/aer_bell.py >/dev/null",
            "hybrid": "python3 /data/jobs/vqe_toy.py >/dev/null",
            "classical": "true"}[job["type"]]
    args += ["--wrap", f"{body} && sleep {job['hold_s']}"]
    return args


NO_QPU_CONFIGURED = "Requested node configuration is not available"
RETRY_S = 5.0


def submit(manifest: dict, out_dir: str, log_path: Path, hold_qpu: bool = False,
           qpu_request: str = "gres") -> None:
    """sbatch each job at its arrival time.

    On 26.05.2, while every node's QPU is out (Gres=qpu:0 everywhere), sbatch rejects a
    --gres=qpu job outright with NO_QPU_CONFIGURED instead of queueing it (HRES would
    queue it with reason HRESDisabled). Those jobs are deferred and retried every RETRY_S
    seconds, without delaying other jobs; the delay is logged as submit_delay_s.
    """
    Path(out_dir).mkdir(parents=True, exist_ok=True)
    licenses = license_for(manifest) if qpu_request in ("license", "gres+license") else {}
    gres_too = qpu_request == "gres+license"
    t0 = time.monotonic()
    pending = list(manifest["jobs"])   # not yet due or not yet accepted, in arrival order
    attempts: dict[int, int] = {}
    with open(log_path, "a", buffering=1) as log:
        while pending:
            now = time.monotonic() - t0
            due = [j for j in pending if j["arrival_s"] <= now]
            for job in due:
                res = subprocess.run(sbatch_args(job, out_dir, hold_qpu, licenses.get(job["idx"]), gres_too),
                                     capture_output=True, text=True)
                attempts[job["idx"]] = attempts.get(job["idx"], 0) + 1
                if res.returncode == 0:
                    jid = res.stdout.strip()
                    after = round(time.monotonic() - t0, 2)
                    rec = {"idx": job["idx"], "type": job["type"], "job_id": jid,
                           "arrival_s": job["arrival_s"], "submitted_after_s": after,
                           "submit_delay_s": round(after - job["arrival_s"], 2),
                           "rejected_attempts": attempts[job["idx"]] - 1}
                    if job["idx"] in licenses:
                        rec["qpu_license"] = licenses[job["idx"]]
                    log.write(json.dumps(rec) + "\n")
                    extra = f" (after {rec['rejected_attempts']} rejections)" if rec["rejected_attempts"] else ""
                    print(f"submitted {job['type']:9s} idx={job['idx']:3d} job={jid}{extra}", flush=True)
                    pending.remove(job)
                elif NO_QPU_CONFIGURED in res.stderr and job["qpu"]:
                    if attempts[job["idx"]] == 1:
                        print(f"deferred  {job['type']:9s} idx={job['idx']:3d}: no node has a QPU "
                              f"configured right now (all out); retrying every {RETRY_S:.0f} s", flush=True)
                else:
                    raise RuntimeError(f"sbatch failed for idx {job['idx']}: {res.stderr.strip()}")
            if not pending:
                break
            waiting = [j for j in pending if j["arrival_s"] <= time.monotonic() - t0]
            next_arrival = min(j["arrival_s"] for j in pending) - (time.monotonic() - t0)
            time.sleep(RETRY_S if waiting else max(0.0, min(next_arrival, RETRY_S)))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Seeded mixed workload (simulated).")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--duration-min", type=float, default=20.0, help="arrival window (minutes)")
    p.add_argument("--rate-per-min", type=float, default=1.5, help="mean arrivals per minute")
    p.add_argument("--manifest", required=True, help="path to write the manifest JSON")
    p.add_argument("--submit", action="store_true", help="sbatch each job at its arrival time")
    p.add_argument("--out-dir", default="/data/results/reactive/jobs")
    p.add_argument("--submit-log", default="/data/results/reactive/submitted.log")
    p.add_argument("--hold-qpu", action="store_true",
                   help="submit QPU/hybrid jobs held (predictive policy releases them)")
    p.add_argument("--qpu-request", choices=("gres", "license", "gres+license"), default="gres",
                   help="gres: --gres=qpu:1 (any QPU; default). license: --licenses=qpu<k>:1, the "
                        "Slurm 26.11 HRES license, one QPU per job round-robin (hres, reservations). "
                        "gres+license: both, so the job is pinned like license but still a GRES job "
                        "(predictive-pinned)")
    p.add_argument("--limit-factor", type=float, default=LIMIT_FACTOR,
                   help="time limit = ceil(hold_s * F) + P (default F = 1.5; an assumption)")
    p.add_argument("--limit-pad-s", type=int, default=LIMIT_PAD_S,
                   help="time limit pad P in seconds (default 30; an assumption)")
    a = p.parse_args(argv)
    if a.limit_factor < 1 or a.limit_pad_s <= 0:
        p.error("--limit-factor must be >= 1 and --limit-pad-s > 0 (a limit must exceed the hold time)")
    m = make_manifest(a.seed, a.duration_min, a.rate_per_min, a.limit_factor, a.limit_pad_s)
    Path(a.manifest).parent.mkdir(parents=True, exist_ok=True)
    Path(a.manifest).write_text(json.dumps(m, indent=2, sort_keys=True) + "\n")
    counts = {k: sum(j["type"] == k for j in m["jobs"]) for k in MIX}
    print(f"manifest: {len(m['jobs'])} jobs {counts} (seed {a.seed}, simulated)", flush=True)
    if a.submit:
        submit(m, a.out_dir, Path(a.submit_log), a.hold_qpu, a.qpu_request)


if __name__ == "__main__":
    sys.exit(main())
