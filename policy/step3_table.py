#!/usr/bin/env python3
"""Step 3 table (Slurm 26.11.0): calibration drift. SIMULATED.

Writes results/step3_table.md (and .csv), per seed and median across seeds, with the
metrics of results/step2_table.md plus drift rows:

  columns  E0 predictive-pinned (reference, results/pinned_predictive/, not re-run)
           A1-pp-hidden     predictive-pinned, drift on, drift reading hidden, drift recals unannounced
           A2-pp-drift      predictive-pinned-drift, drift reading published (gate reads it)
           B1-pp-announced  predictive-pinned, drift recals announced (bracket)
           E0 reservations-hres (reference, results/forecast_err_26.11/E0/reservations-hres/, not re-run)
           A3-rh-hidden     reservations-hres, drift reading hidden, drift recals unannounced
  rows     week5 metrics; drift recals in the run (unannounced / announced) and announced
           quick/full ones; overlap from drift recals and from announced quick/full recals (true
           windows); paused fraction; summarize.py's drift_quality (ground-truth error ratio);
           gate counts and the jobs held by the drift rule alone (recomputed from the gate log).

Every run's manifest must match results/static/seed<N>/manifest.json byte for byte. Doesn't
touch any other results table. Stdlib only.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "feed"))
import step2_table as s2  # noqa: E402
import week5_table as w5  # noqa: E402
from forecast_table import Run, ts  # noqa: E402

SEEDS = w5.SEEDS
REF_PP, REF_RH = "E0 predictive-pinned", "E0 reservations-hres"
ARMS = ("A1-pp-hidden", "A2-pp-drift", "B1-pp-announced", "A3-rh-hidden")
KEYS = (REF_PP, "A1-pp-hidden", "A2-pp-drift", "B1-pp-announced", REF_RH, "A3-rh-hidden")


def run_dir(res: Path, key: str, s: int) -> Path | None:
    if key == REF_PP:
        d = res / "pinned_predictive" / f"seed{s}"
    elif key == REF_RH:
        d = res / "forecast_err_26.11" / "E0" / "reservations-hres" / f"seed{s}"
    else:
        d = res / "step3" / key / f"seed{s}"
    return d if (d / "summary.json").exists() else None


def _is_drift(r: dict) -> bool:
    return r.get("kind") == "drift"


def started_in_run(d: Path, pred) -> int:
    return sum(bool(pred(r)) for r in s2.recals_in_run(d))


def overlap_by_source(d: Path) -> dict[str, float]:
    """QPU/hybrid overlap with the feed's TRUE recal windows (feed min): drift recals vs
    the announced quick/full schedule (the two sum to week5's true overlap)."""
    r = Run("", d)
    node_qpu = s2._node_qpu(r)
    feed, rec = r.to_feed(), r.recals()
    out = {"drift": 0.0, "schedule": 0.0}
    for j in r.qpu_jobs():
        st, en = feed(ts(j["start"])), feed(ts(j["end"]))
        for w in rec:
            if w["qpu"] != node_qpu.get(j["node"]):
                continue
            ov = (min(en, ts(w["true_end"])) - max(st, ts(w["true_start"]))).total_seconds()
            if ov > 0:
                out["drift" if _is_drift(w) else "schedule"] += ov
    return {k: round(v / 60, 1) for k, v in out.items()}


def paused_frac(d: Path) -> float:
    """Fraction of QPU feed time in the run's span that some recal (any kind) paused."""
    f0, f1 = s2.feed_span(d)
    rec = Run("", d).recals()
    qpus = sorted({r["qpu"] for r in rec}) or ["qpu0", "qpu1"]
    p = sum(max(0.0, (min(ts(r["true_end"]), f1) - max(ts(r["true_start"]), f0)).total_seconds()) for r in rec)
    return round(p / ((f1 - f0).total_seconds() * len(qpus)), 3)


def drift_alone_holds(d: Path) -> int | None:
    """Jobs the gate held at least once where the job's pinned QPU passed the recal rule
    (online, next recal >= limit + poll away or none) but the drift rule failed
    (error_ratio + R0 * (limit + poll) >= 1 + T). Recomputed from the gate log, whose
    values are rounded (to_next_recal to 0.1 feed min), so it is approximate. None
    without the drift gate."""
    cfg = json.loads((d / "run_config.json").read_text())
    if not cfg.get("drift_gate"):
        return None
    r0, trig = float(cfg["drift_rate_nominal"]), 1 + float(cfg["drift_threshold"])
    poll = float(cfg.get("poll_interval_s", 10)) * float(cfg["feed_speed"]) / 60
    lic = {}
    for l in (d / "submitted.log").read_text().splitlines():
        if l.strip():
            x = json.loads(l)
            if x.get("qpu_license"):
                lic[x["job_id"]] = x["qpu_license"]
    held = set()
    for l in (d / "transitions.log").read_text().splitlines():
        if not l.strip():
            continue
        e = json.loads(l)
        if e.get("event") not in ("gate_hold", "gate_rehold") or e.get("job") not in lic:
            continue
        q = (e.get("qpus") or {}).get(lic[e["job"]]) or {}
        need = e["limit_feed_min"] + poll
        recal_ok = q.get("status") == "online" and (q.get("to_next_recal_feed_min") is None
                                                    or q["to_next_recal_feed_min"] >= need)
        er = q.get("error_ratio")
        if recal_ok and er is not None and er + r0 * need / 60 >= trig:
            held.add(e["job"])
    return len(held)


def dq(*path):
    def f(s):
        x = s.get("drift_quality")
        for k in path:
            x = x.get(k) if isinstance(x, dict) else None
        return x
    return f


DRIFT_METRICS = [
    ("Unannounced drift recals that started during the run (both QPUs)",
     ("DIR", lambda d: started_in_run(d, lambda r: _is_drift(r) and r.get("announced") is False))),
    ("Announced drift recals that started during the run (B1 only)",
     ("DIR", lambda d: started_in_run(d, lambda r: _is_drift(r) and r.get("announced") is not False))),
    ("Announced quick/full recals that started during the run",
     ("DIR", lambda d: started_in_run(d, lambda r: not _is_drift(r) and r.get("announced") is not False))),
    ("QPU time paused by a recal, any kind (fraction of the run's feed time)", ("DIR", paused_frac)),
    ("Overlap from drift recals (true windows, feed min)", ("DIR", lambda d: overlap_by_source(d)["drift"])),
    ("Overlap from announced quick/full recals (true windows, feed min)",
     ("DIR", lambda d: overlap_by_source(d)["schedule"])),
    ("Error ratio at job start, median over QPU/hybrid jobs (ground truth)", dq("start_ratio", "median")),
    ("Error ratio at job start, p95 (ground truth)", dq("start_ratio", "p95")),
    ("Mean error ratio over a job's run, mean over jobs (ground truth, sampled each feed min)",
     dq("run_mean_ratio", "mean")),
    ("Fraction of QPU/hybrid jobs started above Q = 1 + T/2 (ground truth)", dq("frac_started_above_q")),
    ("Jobs the gate kept held at least once", lambda s: w5.g(s, "gate", "jobs_kept_held")),
    ("Gate releases", lambda s: w5.g(s, "gate", "releases")),
    ("Gate re-holds", lambda s: w5.g(s, "gate", "reholds")),
    ("Jobs held by the drift rule alone (recomputed from the gate log; approximate)", ("DIR", drift_alone_holds)),
]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args(argv)
    res = Path(a.results)
    rows: list[dict] = []
    b = s2.Block(res, KEYS, lambda k, s: run_dir(res, k, s), "step3_drift")
    cfgs = [json.loads((b.dirs[k, s] / "run_config.json").read_text()) for k in ARMS for s in SEEDS if b.dirs[k, s]]
    par = sorted({(c.get("drift_rate_per_h"), c.get("drift_sigma"), c.get("drift_threshold")) for c in cfgs})
    r0 = sorted({c.get("drift_rate_nominal") for c in cfgs if c.get("drift_gate")})
    par_txt = ("; ".join(f"R = {r}/feed h, S = {s_}, T = {t}" for r, s_, t in par) or "no drift runs yet")
    out = ["# Step 3: calibration drift (simulated)", "",
           "Everything is **simulated**: QPUs are HRES licenses (and GRES counters) on the Docker cluster, jobs run "
           "on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). The drift model, its "
           "rate, spread and trigger, the reading noise, the drift recal duration and the recal schedule are "
           "**assumptions**. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, rate "
           "1.5/min, DRAIN_MIN 15, 10 s poll, default time limits (ceil(hold·1.5)+30 s)" + (
               ", and the same job manifest as results/static/seed<N>/ (byte-identical)." if not b.bad
               else f"; MANIFEST MISMATCH: {b.bad}."), "",
           f"**Drift base D** (assumptions): {par_txt}; FORECAST_ERR_MIN 0, no on-demand recals, every quick/full "
           "recal published as soon as it is the next one. Each QPU's simulated error ratio grows from 1.0 after "
           "every recal at a rate R·exp(S·z) per feed hour (z drawn per segment) and a 40 min drift recal pauses "
           "the QPU when it reaches 1 + T, if that recal fits before the next announced one and misses "
           "maintenance. The drift is time-driven, not load-driven. The published reading carries ~2% relative "
           "noise (an assumption).", "",
           "- **A1-pp-hidden**: predictive-pinned, drift reading not published, drift recals unannounced.",
           "- **A2-pp-drift**: predictive-pinned-drift, drift reading published; the gate also requires "
           "error_ratio + R0·(limit + poll, feed h) < 1 + T" + (f", R0 = {', '.join(map(str, r0))}/feed h"
                                                               if r0 else "") + " (an assumption).",
           "- **B1-pp-announced**: predictive-pinned with drift recals announced like the schedule "
           "(a bracket, not a realistic feed).",
           "- **A3-rh-hidden**: reservations-hres, drift reading not published, drift recals unannounced.",
           f"- **{REF_PP}** and **{REF_RH}**: no drift, exact schedule; earlier runs read from "
           "results/pinned_predictive/ and results/forecast_err_26.11/E0/reservations-hres/, **not re-run**.", "",
           "**Slurm 26.11.0** for every step 3 run (`CLUSTER_ENV_FILE=.env.26.11`); each column header lists the "
           "version(s) of its runs. A run that failed one of summarize.py's sanity checks is marked ‡ and listed "
           "below the tables.", "",
           "- Overlap rows as in step2_table.md: the PR #5 metric (poll-time windows) and the overlap with the "
           "feed's true windows (job times mapped to feed time through queue.log; 1 s sacct resolution = 0.6 feed "
           "min), here split into drift recals and announced quick/full recals.",
           "- Error-ratio rows use the feed's noise-free error_ratio() at each job's feed time (summarize.py "
           "drift_quality), never the noisy reading; E0 runs have no drift, so they show –.",
           "- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).",
           "- **Trade vs X** = (extra QPU+hybrid wait X adds) / (recal overlap it saves, PR #5 metric), per seed; "
           "only defined where X both saves overlap and adds wait. It isn't a cost model.",
           "- n = 5 seeds and each run sees only a few drift recals, so many differences are within noise.", ""]
    out += b.metric_tables(w5.METRICS + DRIFT_METRICS, "##", rows, {"block": "step3", "scenario": "D"})
    out += b.trade_table("A2-pp-drift", ["A1-pp-hidden"], "##", rows, {"block": "step3", "scenario": "D"})
    out += b.trade_table("B1-pp-announced", ["A1-pp-hidden"], "##", rows, {"block": "step3", "scenario": "D"})
    out += [*b.failed_notes("step 3"), ""] if b.failed else []
    marked = [f"{k}/seed{s}" for k in KEYS for s in SEEDS if b.dirs[k, s] and (b.dirs[k, s] / "KEPT_FAILED_CHECK3").exists()]
    if marked:
        out += [f"Kept with only check 3 failed on both attempts (marker file KEPT_FAILED_CHECK3): {', '.join(marked)}.", ""]
    if b.missing():
        out += [f"Not run yet: {', '.join(b.missing())}.", ""]
    (res / "step3_table.md").write_text("\n".join(out))
    with open(res / "step3_table.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=["table", "block", "scenario", "metric", "policy", "seed", "value",
                                           "slurm_version", "simulated"])
        wr.writeheader()
        wr.writerows(rows)
    print(f"wrote {res / 'step3_table.md'} and .csv ({len(b.S)} run cells; missing {len(b.missing())}; simulated)")
    return 1 if b.bad else 0


if __name__ == "__main__":
    sys.exit(main())
