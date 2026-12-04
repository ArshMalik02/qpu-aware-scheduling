#!/usr/bin/env python3
"""Week 5 combined table: static, reactive, hres, reservations, predictive. SIMULATED.

Writes results/week5_combined.md (and .csv): per seed and median across seeds, for the
metrics in results/sweep_table.md plus the trade vs predictive.

Sources (each run's Slurm version is read from its run_config.json, or 26.05.2 for the
PR #5 sweep runs, which predate that field, and is shown next to every value):
  static, reactive, predictive: results/slurm-26.11/<policy>/seed<N>/ (Slurm 26.11.0) if
      present, else the PR #5 sweep run results/<policy>/seed<N>/ (Slurm 26.05.2)
  hres:         results/hres/seed<N>/          (Slurm 26.11.0, vendor HRES plugin)
  reservations: results/reservations/seed<N>/  (Slurm 26.11.0, license-only reservations)
Every run must have the same job manifest as results/static/seed<N>/. Stdlib only.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from trade_table import trade  # noqa: E402
from forecast_table import Run, ts  # noqa: E402


def true_overlap_feed_min(d: Path) -> float:
    """QPU/hybrid overlap with the feed's TRUE recal windows (feed min).

    The sweep metric (recal_overlap) uses the loop's logged QPU_OUT/QPU_IN, i.e. poll times,
    up to 10 s wall (6 feed min) after the true start and end. A policy that releases a QPU
    exactly at the true end (reservations) can then be charged overlap that didn't happen on
    the feed. This measures against the feed's own windows instead, with job times mapped to
    feed time through the run's queue.log.
    """
    r = Run("", d)
    node_qpu = {n: q for q, n in (kv.split("=") for kv in r.cfg.get("map", "qpu0=c1,qpu1=c2").split(","))}
    feed, rec = r.to_feed(), r.recals()
    total = 0.0
    for j in r.qpu_jobs():
        st, en = feed(ts(j["start"])), feed(ts(j["end"]))
        for w in rec:
            if w["qpu"] != node_qpu.get(j["node"]):
                continue
            ov = (min(en, ts(w["true_end"])) - max(st, ts(w["true_start"]))).total_seconds()
            if ov > 0:
                total += ov
    return round(total / 60, 1)

POLICIES = ("static", "reactive", "hres", "reservations", "predictive")
PIN_NOTE = ("*hres and reservations pin each QPU job to one QPU (26.11.0 rejects qpu0:1|qpu1:1); "
            "static/reactive/predictive use either QPU, so part of their wait gap may be request type, "
            "not mechanism.*")
SEEDS = (1, 2, 3, 4, 5)


def run_dir(res: Path, policy: str, seed: int) -> Path | None:
    cands = ([res / "slurm-26.11" / policy / f"seed{seed}", res / policy / f"seed{seed}"]
             if policy in ("static", "reactive", "predictive") else [res / policy / f"seed{seed}"])
    for d in cands:
        if (d / "summary.json").exists():
            return d
    return None


def version(d: Path) -> str:
    return json.loads((d / "run_config.json").read_text()).get("slurm_version", "26.05.2")


def g(s, *path):
    for k in path:
        s = s.get(k) if isinstance(s, dict) else None
    return s


METRICS = [  # (label, fn(summary))
    ("Recal-overlap jobs", lambda s: g(s, "recal_overlap", "count")),
    ("Recal overlap (feed min)", lambda s: g(s, "recal_overlap", "total_overlap_feed_min")),
    ("Recal overlap vs the feed's true windows (feed min)", "TRUE"),
    ("QPU-only wait median (feed min)", lambda s: g(s, "qpu_wait", "qpu", "feed_min", "median")),
    ("QPU-only wait p95 (feed min)", lambda s: g(s, "qpu_wait", "qpu", "feed_min", "p95")),
    ("Hybrid wait p95 (feed min)", lambda s: g(s, "qpu_wait", "hybrid", "feed_min", "p95")),
    ("Classical wait p95 (feed min)", lambda s: g(s, "classical_queue_wait", "feed_min", "p95")),
    ("Completion p95 (feed min)", lambda s: g(s, "completion_all", "feed_min", "p95")),
]


def fmt(x) -> str:
    return "–" if x is None else (f"{x:g}" if isinstance(x, (int, float)) else str(x))


def med(xs):
    xs = [x for x in xs if isinstance(x, (int, float))]
    return round(statistics.median(xs), 2) if xs else None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args(argv)
    res = Path(a.results)
    dirs = {(p, s): run_dir(res, p, s) for p in POLICIES for s in SEEDS}
    S = {k: json.loads((d / "summary.json").read_text()) for k, d in dirs.items() if d}
    bad = [str(d) for (p, s), d in dirs.items() if d and
           (d / "manifest.json").read_bytes() != (res / "static" / f"seed{s}" / "manifest.json").read_bytes()]
    vers = {p: sorted({version(dirs[p, s]) for s in SEEDS if dirs[p, s]}) for p in POLICIES}
    head = [f"{p} ({', '.join(vers[p]) or 'no runs'})" for p in POLICIES]

    out = ["# Week 5 baselines: static, reactive, hres, reservations, predictive (simulated)", "",
           "Everything is **simulated**: QPUs are Slurm GRES counters or HRES licenses on the Docker cluster, jobs "
           "run on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min) with an exact "
           "forecast. Drift, the recal schedule and job times are assumed. For seed N every run uses workload seed "
           "N and feed seed 100+N, RUN_MIN 30, 10 s poll" + (", and the same job manifest." if not bad else
                                                             f"; MANIFEST MISMATCH: {bad}."), "",
           "**Slurm version per column** (in the header; a 26.05.2 value is marked †): static, reactive and predictive "
           "come from the 26.11.0 reruns where they exist, else from the PR #5 sweep on 26.05.2. hres and "
           "reservations only exist on 26.11.0.", "",
           "**How each requests the QPU:** static, reactive and predictive use the `qpu` GRES, so Slurm puts a job on "
           "whichever QPU is free. hres and reservations use an HRES license, which on 26.11.0 can't be requested as "
           "\"either QPU\", so each QPU/hybrid job names one, round-robin in manifest order. That alone can lengthen "
           "their waits and is not a property of HRES or of reservations.", "",
           "- **hres:** the vendor HRES plugin (`qrmi_hres.lua`, unmodified) reading the feed through our `qrmi` shim; "
           "it disables a QPU's layer while the feed says it isn't online. No loop takes QPUs out.",
           "- **reservations:** HRES licenses without the plugin, plus one `Flags=LICENSE_ONLY` reservation per "
           "published recal on that QPU's license (exact start and end, second precision). Classical jobs are not "
           "blocked.",
           "- **Two overlap rows.** \"Recal overlap\" is the PR #5 sweep metric: windows from the loop's logged "
           "QPU_OUT/QPU_IN, i.e. poll times up to 10 s wall (6 feed min) after the feed's true start and end, the "
           "same for every policy. A policy that frees a QPU exactly at the true end (reservations) can be charged up "
           "to one poll of overlap there that didn't happen on the feed. \"vs the feed's true windows\" measures "
           "against the feed's own recal windows instead (job times mapped to feed time through each run's queue.log; "
           "sacct has 1 s = 0.6 feed min resolution).",
           "- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).",
           "- **Trade vs predictive** = (extra QPU+hybrid wait predictive adds) / (recal overlap it saves), per seed; "
           "it compares queue-wait minutes with QPU-recal minutes and isn't a cost model. It is only defined where "
           "predictive both saves overlap and adds wait; \"n/a: predictive waits less\" means predictive's total "
           "QPU+hybrid wait was lower than the baseline's (negative extra), so there is no trade to price. Saved "
           "overlap uses the PR #5 metric, so for reservations it is the poll-time artifact (see the true-window "
           "row).", ""]

    def val(p, s, fn):
        return true_overlap_feed_min(dirs[p, s]) if fn == "TRUE" else fn(S[p, s])

    def cell(p, s, fn):
        if (p, s) not in S:
            return "–"
        v = fmt(val(p, s, fn))
        return v + ("†" if version(dirs[p, s]) == "26.05.2" else "")

    rows_csv = []
    first = True
    for label, fn in METRICS:
        out += [f"## {label}", "", "| Seed | " + " | ".join(head) + " |", "|---|" + "---|" * len(POLICIES)]
        for s in SEEDS:
            out.append(f"| {s} | " + " | ".join(cell(p, s, fn) for p in POLICIES) + " |")
            for p in POLICIES:
                if (p, s) in S:
                    rows_csv.append({"metric": label, "policy": p, "seed": s, "value": val(p, s, fn),
                                     "slurm_version": version(dirs[p, s]), "simulated": True})
        out.append("| **median** | " + " | ".join(fmt(med([val(p, s, fn) for s in SEEDS if (p, s) in S]))
                                                    for p in POLICIES) + " |")
        if first:  # directly under the first results table
            out.append("")
            out.append(PIN_NOTE)
            first = False
        out.append("")

    out += ["## Trade vs predictive (ratio extra/saved; saved / extra in feed min)", "",
            "| Seed | " + " | ".join(head[:4]) + " |", "|---|" + "---|" * 4]
    ratios = {p: [] for p in POLICIES[:4]}
    waits_less = {p: [] for p in POLICIES[:4]}
    for s in SEEDS:
        cells = []
        for p in POLICIES[:4]:
            if (p, s) in S and ("predictive", s) in S:
                t = trade(dirs["predictive", s], dirs[p, s])
                ok = t["saved"] > 0 and t["extra"] > 0
                if ok:
                    cells.append(f"{fmt(t['ratio'])} ({fmt(t['saved'])} / {fmt(t['extra'])})")
                    ratios[p].append(t["ratio"])
                elif t["extra"] <= 0:
                    waits_less[p].append(s)
                    cells.append(f"n/a: predictive waits less ({fmt(t['saved'])} / {fmt(t['extra'])})")
                else:
                    cells.append(f"n/a: no overlap saved ({fmt(t['saved'])} / {fmt(t['extra'])})")
                rows_csv.append({"metric": "trade_ratio_vs_predictive", "policy": p, "seed": s,
                                 "value": t["ratio"] if ok else None,
                                 "slurm_version": f"{version(dirs[p, s])} vs {version(dirs['predictive', s])}",
                                 "simulated": True})
            else:
                cells.append("–")
        out.append(f"| {s} | " + " | ".join(cells) + " |")
    def med_cell(p):
        if not ratios[p]:
            return "– (n=0)"
        ex = waits_less[p]
        why = (f"; excludes seed{'s' if len(ex) > 1 else ''} {' and '.join(map(str, ex))}, where predictive waited less"
               if ex else "")
        return f"{fmt(med(ratios[p]))} (n={len(ratios[p])}{why})"
    out.append("| **median ratio** (seeds where defined) | " + " | ".join(med_cell(p) for p in POLICIES[:4]) + " |")
    out.append("")
    out.append(PIN_NOTE)
    out.append("")
    missing = [f"{p}/seed{s}" for p in POLICIES for s in SEEDS if (p, s) not in S]
    if missing:
        out += [f"Not run yet: {', '.join(missing)}.", ""]
    (res / "week5_combined.md").write_text("\n".join(out))
    with open(res / "week5_combined.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["metric", "policy", "seed", "value", "slurm_version", "simulated"])
        w.writeheader()
        w.writerows(rows_csv)
    print(f"wrote {res / 'week5_combined.md'} and .csv ({len(S)} runs; missing {len(missing)}; simulated)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
