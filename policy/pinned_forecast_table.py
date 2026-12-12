#!/usr/bin/env python3
"""Pinned predictive and forecast-error tables (Slurm 26.11.0). SIMULATED.

Writes results/pinned_forecast_table.md (and .csv), with the metrics and layout of
results/week5_combined.md (per seed and median across seeds):

  Table 1, exact forecast: the week-5 columns (static, reactive, hres, reservations,
      predictive, from the same run directories as week5_table.py) plus predictive-pinned
      (results/pinned_predictive/seed<N>/).
  Table 2, forecast error: one block per scenario E0-E3 with reservations, predictive,
      predictive-pinned and reactive (results/forecast_err_26.11/<E>/<policy>/seed<N>/;
      E0's predictive-pinned is the Table 1 run), plus the overlap with the feed's true
      windows split into on-demand recals and announced recals that came earlier or later
      than published.

Every run must have the same job manifest as results/static/seed<N>/. Stdlib only. Does
not touch results/week5_combined.md, results/sweep_table.md or results/forecast_err/table.md.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from trade_table import trade  # noqa: E402
from forecast_table import Run, ts  # noqa: E402
import week5_table as w5  # noqa: E402

SEEDS = w5.SEEDS
T1_POLICIES = ("static", "reactive", "hres", "reservations", "predictive", "predictive-pinned")
T2_POLICIES = ("reservations", "predictive", "predictive-pinned", "reactive")
SCENARIOS = {  # name: (FORECAST_ERR_MIN, ONDEMAND_PER_DAY, label) -- ASSUMED parameters
    "E0": (0, 0, "exact forecast (control)"),
    "E1": (60, 0, "announced recals shifted, published start = true start + U(-60, +60) feed min"),
    "E2": (0, 1, "one unannounced 40 min on-demand recal per QPU per simulated day, exact announced schedule"),
    "E3": (60, 1, "shifted announced recals (±60 feed min) + one on-demand recal per QPU per day"),
}
PIN_NOTE = ("*Pinning: hres, reservations and predictive-pinned pin each QPU/hybrid job to one QPU "
            "(round-robin in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). static, reactive and predictive "
            "use either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not "
            "mechanism. predictive vs predictive-pinned isolates that effect for the same gate.*")
SPLIT = [  # (label, key) for the true-window split rows
    ("Overlap from unannounced on-demand recals (true windows, feed min)", "ondemand"),
    ("Overlap from announced recals that came EARLIER than published (true windows, feed min)", "early"),
    ("Overlap from announced recals that came LATER than published (true windows, feed min)", "late"),
    ("Overlap from announced recals at the published time (true windows, feed min)", "exact"),
]


def t1_dir(res: Path, p: str, s: int) -> Path | None:
    d = res / "pinned_predictive" / f"seed{s}" if p == "predictive-pinned" else w5.run_dir(res, p, s)
    return d if d and (d / "summary.json").exists() else None


def t2_dir(res: Path, e: str, p: str, s: int) -> Path | None:
    d = (res / "pinned_predictive" / f"seed{s}" if (e, p) == ("E0", "predictive-pinned")
         else res / "forecast_err_26.11" / e / p / f"seed{s}")
    return d if (d / "summary.json").exists() else None


def true_overlap_split(d: Path) -> dict[str, float]:
    """QPU/hybrid overlap with the feed's TRUE recal windows (feed min), by recal type.

    ondemand: unannounced on-demand recals ("announced": false); early / late / exact:
    announced recals whose true start was before / after / at the published start
    (offset_s > 0 / < 0 / == 0). Job times map to feed time through the run's queue.log,
    as in week5_table.true_overlap_feed_min (whose total equals the sum of these four).
    """
    r = Run("", d)
    node_qpu = {n: q for q, n in (kv.split("=") for kv in r.cfg.get("map", "qpu0=c1,qpu1=c2").split(","))}
    feed, rec = r.to_feed(), r.recals()
    out = {"ondemand": 0.0, "early": 0.0, "late": 0.0, "exact": 0.0}
    for j in r.qpu_jobs():
        st, en = feed(ts(j["start"])), feed(ts(j["end"]))
        for w in rec:
            if w["qpu"] != node_qpu.get(j["node"]):
                continue
            ov = (min(en, ts(w["true_end"])) - max(st, ts(w["true_start"]))).total_seconds()
            if ov <= 0:
                continue
            if w.get("announced") is False:
                k = "ondemand"
            else:
                off = w.get("offset_s") or 0
                k = "early" if off > 0 else ("late" if off < 0 else "exact")
            out[k] += ov
    return {k: round(v / 60, 1) for k, v in out.items()}


class Block:
    """One per-seed x policy table set (a metric per sub-table), like week5_combined.md."""

    def __init__(self, res: Path, policies, dirfn, table: str):
        self.res, self.policies, self.table = res, policies, table
        self.dirs = {(p, s): dirfn(p, s) for p in policies for s in SEEDS}
        self.S = {k: json.loads((d / "summary.json").read_text()) for k, d in self.dirs.items() if d}
        self.bad = [str(d) for (p, s), d in self.dirs.items() if d and (d / "manifest.json").read_bytes()
                    != (res / "static" / f"seed{s}" / "manifest.json").read_bytes()]
        self.failed = {k: sorted(c for c, ok in S.get("checks", {}).items() if not ok)
                       for k, S in self.S.items() if not all(S.get("checks", {}).values())}
        self._split: dict = {}

    def version(self, p, s):
        return w5.version(self.dirs[p, s])

    def head(self):
        vers = {p: sorted({self.version(p, s) for s in SEEDS if self.dirs[p, s]}) for p in self.policies}
        return [f"{p} ({', '.join(vers[p]) or 'no runs'})" for p in self.policies]

    def val(self, p, s, fn):
        d = self.dirs[p, s]
        if fn == "TRUE":
            return w5.true_overlap_feed_min(d)
        if isinstance(fn, tuple):  # ("SPLIT", key)
            if d not in self._split:
                self._split[d] = true_overlap_split(d)
            return self._split[d][fn[1]]
        return fn(self.S[p, s])

    def cell(self, p, s, fn):
        if (p, s) not in self.S:
            return "–"
        return (w5.fmt(self.val(p, s, fn)) + ("†" if self.version(p, s) == "26.05.2" else "")
                + ("‡" if (p, s) in self.failed else ""))

    def metric_tables(self, metrics, level, rows_csv, extra_csv, note_after_first=None):
        out, head = [], self.head()
        for i, (label, fn) in enumerate(metrics):
            out += [f"{level} {label}", "", "| Seed | " + " | ".join(head) + " |",
                    "|---|" + "---|" * len(self.policies)]
            for s in SEEDS:
                out.append(f"| {s} | " + " | ".join(self.cell(p, s, fn) for p in self.policies) + " |")
                for p in self.policies:
                    if (p, s) in self.S:
                        rows_csv.append({"table": self.table, **extra_csv, "metric": label, "policy": p, "seed": s,
                                         "value": self.val(p, s, fn), "slurm_version": self.version(p, s),
                                         "simulated": True})
            out.append("| **median** | " + " | ".join(
                w5.fmt(w5.med([self.val(p, s, fn) for s in SEEDS if (p, s) in self.S])) for p in self.policies) + " |")
            if i == 0 and note_after_first:
                out += ["", note_after_first]
            out.append("")
        return out

    def trade_table(self, pred, bases, level, rows_csv, extra_csv):
        head = {p: h for p, h in zip(self.policies, self.head())}
        out = [f"{level} Trade vs {pred} (ratio extra/saved; saved / extra in feed min)", "",
               "| Seed | " + " | ".join(head[b] for b in bases) + " |", "|---|" + "---|" * len(bases)]
        ratios, waits_less = {b: [] for b in bases}, {b: [] for b in bases}
        for s in SEEDS:
            cells = []
            for b in bases:
                if (b, s) in self.S and (pred, s) in self.S:
                    t = trade(self.dirs[pred, s], self.dirs[b, s])
                    ok = t["saved"] > 0 and t["extra"] > 0
                    if ok:
                        cells.append(f"{w5.fmt(t['ratio'])} ({w5.fmt(t['saved'])} / {w5.fmt(t['extra'])})")
                        ratios[b].append(t["ratio"])
                    elif t["extra"] <= 0:
                        waits_less[b].append(s)
                        cells.append(f"n/a: {pred} waits less ({w5.fmt(t['saved'])} / {w5.fmt(t['extra'])})")
                    else:
                        cells.append(f"n/a: no overlap saved ({w5.fmt(t['saved'])} / {w5.fmt(t['extra'])})")
                    rows_csv.append({"table": self.table, **extra_csv, "metric": f"trade_ratio_vs_{pred}",
                                     "policy": b, "seed": s, "value": t["ratio"] if ok else None,
                                     "slurm_version": f"{self.version(b, s)} vs {self.version(pred, s)}",
                                     "simulated": True})
                else:
                    cells.append("–")
            out.append(f"| {s} | " + " | ".join(cells) + " |")

        def med_cell(b):
            if not ratios[b]:
                return "– (n=0)"
            ex = waits_less[b]
            why = (f"; excludes seed{'s' if len(ex) > 1 else ''} {' and '.join(map(str, ex))}, where {pred} waited less"
                   if ex else "")
            return f"{w5.fmt(w5.med(ratios[b]))} (n={len(ratios[b])}{why})"
        out += ["| **median ratio** (seeds where defined) | " + " | ".join(med_cell(b) for b in bases) + " |", ""]
        return out

    def failed_notes(self, label):
        return [f"‡ {label} {p} seed {s}: failed check{'s' if len(c) > 1 else ''} {', '.join(c)} "
                "(its values are kept; see DEVLOG)." for (p, s), c in sorted(self.failed.items())]

    def missing(self):
        return [f"{p}/seed{s}" for p in self.policies for s in SEEDS if (p, s) not in self.S]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args(argv)
    res = Path(a.results)
    rows: list[dict] = []

    b1 = Block(res, T1_POLICIES, lambda p, s: t1_dir(res, p, s), "1_exact")
    b2 = {e: Block(res, T2_POLICIES, lambda p, s, e=e: t2_dir(res, e, p, s), f"2_{e}") for e in SCENARIOS}
    bad = b1.bad + [x for b in b2.values() for x in b.bad]

    out = ["# Pinned predictive and forecast error (simulated)", "",
           "Everything is **simulated**: QPUs are Slurm GRES counters or HRES licenses on the Docker cluster, jobs run "
           "on Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). Drift, the recal schedule, "
           "job times and the forecast-error parameters are **assumptions**. For seed N every run uses workload seed N "
           "and feed seed 100+N, RUN_MIN 30, 10 s poll" + (", and the same job manifest as results/static/seed<N>/."
                                                           if not bad else f"; MANIFEST MISMATCH: {bad}."), "",
           "**Slurm version** is in each column header (a 26.05.2 value is marked †; a run that failed one of "
           "summarize.py's sanity checks is marked ‡ and listed under its table). Everything new here ran on "
           "Slurm 26.11.0 (`CLUSTER_ENV_FILE=.env.26.11`); Table 1's static, reactive and predictive columns are "
           "the week-5 runs (26.11.0 reruns where they exist, else the PR #5 sweep on 26.05.2).", "",
           "**predictive-pinned** is predictive with the same per-job single-QPU pinning as hres and reservations: "
           "each QPU/hybrid job requests `--gres=qpu:1 --licenses=qpu<k>:1` (same round-robin as hres/reservations, "
           "logged as `qpu_license`), submitted held. HRES licenses run without the plugin "
           "(resources.noplugin.yaml), so the license only pins; the GRES lets the loop take a QPU out during a "
           "recal and the gate release a job only onto its own QPU's node. predictive's rules are unchanged.", "",
           "- **Two overlap rows**, as in week5_combined.md: \"Recal overlap\" is the PR #5 metric (windows from the "
           "loop's logged QPU_OUT/QPU_IN, i.e. poll times up to 10 s wall = 6 feed min after the true start and end); "
           "\"vs the feed's true windows\" uses the feed's own recal windows (job times mapped to feed time through "
           "each run's queue.log; 1 s sacct resolution = 0.6 feed min).",
           "- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).",
           "- **Trade vs predictive** = (extra QPU+hybrid wait predictive adds) / (recal overlap it saves, PR #5 "
           "metric), per seed; only defined where predictive both saves overlap and adds wait (\"n/a: … waits less\" "
           "= negative extra). It compares queue-wait minutes with QPU-recal minutes and isn't a cost model.", "",
           "## Table 1: exact forecast (simulated)", ""]
    out += b1.metric_tables(w5.METRICS, "###", rows, {"scenario": "exact"}, PIN_NOTE)
    out += b1.trade_table("predictive", ["static", "reactive", "hres", "reservations"], "###", rows,
                          {"scenario": "exact"})
    out += b1.trade_table("predictive-pinned", ["static", "reactive", "hres", "reservations"], "###", rows,
                          {"scenario": "exact"})
    out += [PIN_NOTE, ""]
    out += [*b1.failed_notes("Table 1"), ""] if b1.failed else []
    if b1.missing():
        out += [f"Table 1 not run yet: {', '.join(b1.missing())}.", ""]

    out += ["## Table 2: forecast error (simulated; parameters are assumptions)", "",
            "Scenarios (**assumed** parameters; same seeds, workloads and announced recal schedule in each):", ""]
    out += [f"- **{e}** (FORECAST_ERR_MIN={n}, ONDEMAND_PER_DAY={od}): {lab}" for e, (n, od, lab) in SCENARIOS.items()]
    out += ["",
            "Shifted recals (`--forecast-err-min N`): the feed publishes next_recal.start = true start + U(-N, +N) feed "
            "min; the recal itself happens at the true start. On-demand recals (`--ondemand-per-day K`): K "
            "unannounced recals per QPU per simulated day, 40 feed min (quick_recal_min) long, at a seeded time "
            "between announced recals (never overlapping them). While one runs the feed reports the QPU `paused`, "
            "so reactive and predictive's loop take it out, but next_recal never shows it and make_reservations.py "
            "never reserves it.", "",
            "The split rows use the feed's true windows: on-demand recals; announced recals whose true start was "
            "EARLIER than published (a job the gate or a reservation let start can run into it); LATER than "
            "published (these can only make the gate or a reservation hold jobs longer, plus overlap if the "
            "recal outlasts the published window); and at the published time. They add up to the true-window row.",
            "", PIN_NOTE, ""]
    split_metrics = [(lab, ("SPLIT", k)) for lab, k in SPLIT]
    for e, (n, od, lab) in SCENARIOS.items():
        b = b2[e]
        out += [f"### {e}: {lab} (simulated; assumption)", ""]
        out += b.metric_tables(w5.METRICS + split_metrics, "####", rows, {"scenario": e})
        out += b.trade_table("predictive", ["reservations", "reactive"], "####", rows, {"scenario": e})
        out += b.trade_table("predictive-pinned", ["reservations", "reactive"], "####", rows, {"scenario": e})
        out += [*b.failed_notes(e), ""] if b.failed else []
        if b.missing():
            out += [f"{e} not run yet: {', '.join(b.missing())}.", ""]

    (res / "pinned_forecast_table.md").write_text("\n".join(out))
    with open(res / "pinned_forecast_table.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=["table", "scenario", "metric", "policy", "seed", "value",
                                           "slurm_version", "simulated"])
        wr.writeheader()
        wr.writerows(rows)
    n = len(b1.S) + sum(len(b.S) for b in b2.values())
    miss = len(b1.missing()) + sum(len(b.missing()) for b in b2.values())
    print(f"wrote {res / 'pinned_forecast_table.md'} and .csv ({n} runs; missing {miss}; simulated)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
