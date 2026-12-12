#!/usr/bin/env python3
"""Step 2 tables (Slurm 26.11.0): reservations + live status, tighter time limits and
announcement lead times. SIMULATED.

Writes results/step2_table.md (and .csv), with the metrics and layout of
results/pinned_forecast_table.md (per seed and median across seeds):

  Block A, reservations + live status: E0-E3 x reservations, reservations-hres (new;
      results/forecast_err_26.11/<E>/reservations-hres/), predictive, predictive-pinned and
      reactive (PR #10's runs; E0 predictive-pinned is results/pinned_predictive/).
  Block B, time limits under E1: each of reservations, reservations-hres, predictive,
      predictive-pinned and reactive at the current rule (PR #10 / Block A runs) and at TIGHT
      (results/step2/timelimit/tight/E1/<policy>/), plus the margin between a job's end and
      the next published recal start.
  Block C, announcement lead time on the E2 base: L = 30 and 120 feed min
      (results/step2/lead/L<L>/<policy>/) and L = infinity (the E2 runs) for reservations,
      reservations-hres and predictive-pinned, plus the recals each policy knew in advance.

Manifests: Blocks A and C must match results/static/seed<N>/manifest.json byte for byte;
TIGHT runs must differ from it only in the time limits (step2_checks.manifest_problem) and
match each other. Doesn't touch any other results table. Stdlib only.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from datetime import timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "feed"))
import pinned_forecast_table as pft  # noqa: E402
import week5_table as w5  # noqa: E402
from forecast_table import Run, ts  # noqa: E402
from step2_checks import manifest_problem  # noqa: E402
from summarize import published_margins  # noqa: E402

SEEDS = w5.SEEDS
A_POLICIES = ("reservations", "reservations-hres", "predictive", "predictive-pinned", "reactive")
B_POLICIES = ("reservations", "reservations-hres", "predictive", "predictive-pinned", "reactive")
C_POLICIES = ("reservations", "reservations-hres", "predictive-pinned")
LEADS = (30, 120, None)   # None = infinity: the E2 runs (every recal published as soon as it is next)
TIGHT = (1.1, 10)         # ASSUMED time-limit rule: limit_s = ceil(hold_s * 1.1) + 10
SCENARIOS = pft.SCENARIOS
SPLIT_METRICS = [(lab, ("SPLIT", k)) for lab, k in pft.SPLIT]
PIN_NOTE = ("*Pinning: reservations, reservations-hres and predictive-pinned pin each QPU/hybrid job to one QPU "
            "(round-robin license in manifest order; 26.11.0 rejects qpu0:1|qpu1:1). reactive and predictive use "
            "either QPU (GRES), so part of their wait gap to the pinned policies may be request type, not "
            "mechanism.*")


def lead_label(lead) -> str:
    return "L=∞ (E2)" if lead is None else f"L={lead}"


def a_dir(res: Path, e: str, p: str, s: int) -> Path | None:
    if p == "reservations-hres":
        d = res / "forecast_err_26.11" / e / p / f"seed{s}"
        return d if (d / "summary.json").exists() else None
    return pft.t2_dir(res, e, p, s)


def b_dir(res: Path, key: str, s: int) -> Path | None:
    p, level = key.rsplit("@", 1)
    if level == "current":
        return a_dir(res, "E1", p, s)
    d = res / "step2" / "timelimit" / "tight" / "E1" / p / f"seed{s}"
    return d if (d / "summary.json").exists() else None


def c_dir(res: Path, key: str, s: int) -> Path | None:
    p, lead = key.rsplit("@", 1)
    if lead == "Linf":
        return a_dir(res, "E2", p, s)
    d = res / "step2" / "lead" / lead / p / f"seed{s}"
    return d if (d / "summary.json").exists() else None


def _node_qpu(r: Run) -> dict:
    return {n: q for q, n in (kv.split("=") for kv in r.cfg.get("map", "qpu0=c1,qpu1=c2").split(","))}


def run_margins(d: Path) -> list[float]:
    """Published next-recal start - job end (feed min) per QPU/hybrid job that ended before
    its next recal (summarize.published_margins on the run directory)."""
    r = Run("", d)
    feed = r.to_feed()
    jf = [(j["node"], feed(ts(j["start"])), feed(ts(j["end"]))) for j in r.qpu_jobs()]
    return published_margins(jf, r.recals(), _node_qpu(r))


def feed_span(d: Path):
    q = [json.loads(l) for l in (d / "queue.log").read_text().splitlines() if l.strip()]
    t = [ts(x["feed_time"]) for x in q if x.get("feed_time")]
    return min(t), max(t)


def recals_in_run(d: Path) -> list[dict]:
    """Recals (announced or on-demand) whose true start falls within the run's feed span."""
    f0, f1 = feed_span(d)
    return [r for r in Run("", d).recals() if f0 <= ts(r["true_start"]) <= f1]


def known_in_advance(d: Path) -> int:
    """Recals that started during the run and that the policy knew before they started:
    with reservations (reservations.log), those reserved before their start; otherwise
    (the predictive loop reads next_recal every poll) every announced one."""
    rec = [r for r in recals_in_run(d) if r.get("announced") is not False]
    log = d / "reservations.log"
    if not log.exists():
        return len(rec)
    made = {(e["qpu"], e["published_start"]) for e in
            (json.loads(l) for l in log.read_text().splitlines() if l.strip())
            if e.get("event") == "create" and e.get("rc") == 0}
    return sum((r["qpu"], r["published_start"]) in made for r in rec)


def failed_creates(d: Path):
    s = json.loads((d / "summary.json").read_text())
    return (s.get("reservations") or {}).get("failed") if (d / "reservations.log").exists() else None


def cadence(d: Path) -> dict:
    """Recals per QPU in the run's feed span and the fraction of QPU time paused by them."""
    f0, f1 = feed_span(d)
    rec = Run("", d).recals()
    qpus = sorted({r["qpu"] for r in rec})
    paused = sum(max(0.0, (min(ts(r["true_end"]), f1) - max(ts(r["true_start"]), f0)).total_seconds()) for r in rec)
    started = [r for r in rec if f0 <= ts(r["true_start"]) <= f1]
    return {"span_h": round((f1 - f0).total_seconds() / 3600, 1),
            "recals_per_qpu": round(len(started) / len(qpus), 1),
            "ondemand_per_qpu": round(sum(r.get("announced") is False for r in started) / len(qpus), 1),
            "paused_frac": round(paused / ((f1 - f0).total_seconds() * len(qpus)), 3)}


def _m(fn):
    def f(d):
        m = run_margins(d)
        return fn(sorted(m)) if m else None
    return f


MARGIN_METRICS = [
    ("Margin to the next published recal start, median over QPU/hybrid jobs that ended before it (feed min)",
     ("DIR", _m(lambda v: round(statistics.median(v), 1)))),
    ("Margin to the next published recal start, p5 (feed min)", ("DIR", _m(lambda v: v[int(0.05 * len(v))]))),
    ("Margin to the next published recal start, min (feed min)", ("DIR", _m(lambda v: v[0]))),
    ("Jobs that ended within 10 feed min of the next published recal start", ("DIR", _m(lambda v: sum(x < 10 for x in v)))),
]
LEAD_METRICS = [
    ("Overlap from announced recals (true windows, feed min; = early + late + exact)",
     ("DIR", lambda d: round(sum(pft.true_overlap_split(d)[k] for k in ("early", "late", "exact")), 1))),
    ("Overlap from unannounced on-demand recals (true windows, feed min)", ("SPLIT", "ondemand")),
    ("Announced recals that started during the run", ("DIR", lambda d: sum(r.get("announced") is not False
                                                                         for r in recals_in_run(d)))),
    ("…of which known in advance (reserved before the start / announced to the loop)", ("DIR", known_in_advance)),
    ("Failed reservation creates", ("DIR", failed_creates)),
]


class Block(pft.Block):
    """pft.Block with column keys that need not be policy names, a per-part manifest rule
    and ("DIR", fn(run_dir)) metrics."""

    def __init__(self, res, keys, dirfn, table, part="A"):
        self.res, self.policies, self.table = res, keys, table
        self.dirs = {(p, s): dirfn(p, s) for p in keys for s in SEEDS}
        self.S = {k: json.loads((d / "summary.json").read_text()) for k, d in self.dirs.items() if d}
        self.bad = []
        for (p, s), d in self.dirs.items():
            if not d:
                continue
            raw, ref = (d / "manifest.json").read_bytes(), (res / "static" / f"seed{s}" / "manifest.json")
            tight = "/timelimit/tight/" in str(d)
            if not tight and raw != ref.read_bytes():
                self.bad.append(str(d))
            elif tight:
                others = [(str(o.parent), o.read_bytes()) for o in
                          (res / "step2" / "timelimit" / "tight").glob(f"*/*/seed{s}/manifest.json")
                          if o.parent != d]
                if manifest_problem("B", json.loads(raw), json.loads(ref.read_text()), others, raw):
                    self.bad.append(str(d))
        self.failed = {k: sorted(c for c, ok in S.get("checks", {}).items() if not ok)
                       for k, S in self.S.items() if not all(S.get("checks", {}).values())}
        self._split, self._dir = {}, {}

    def val(self, p, s, fn):
        if isinstance(fn, tuple) and fn[0] == "DIR":
            d = self.dirs[p, s]
            key = (d, id(fn[1]))
            if key not in self._dir:
                self._dir[key] = fn[1](d)
            return self._dir[key]
        return super().val(p, s, fn)

    def head(self):
        vers = {p: sorted({self.version(p, s) for s in SEEDS if self.dirs[p, s]}) for p in self.policies}
        return [f"{self.label(p)} ({', '.join(vers[p]) or 'no runs'})" for p in self.policies]

    @staticmethod
    def label(key):
        if "@" not in key:
            return key
        p, tag = key.rsplit("@", 1)
        return f"{p}, " + {"current": "current", "tight": "TIGHT", "Linf": "L=∞ (E2)"}.get(tag, tag.replace("L", "L="))

    def trade_table(self, pred, bases, level, rows_csv, extra_csv):
        out = super().trade_table(pred, bases, level, rows_csv, extra_csv)
        out[0] = out[0].replace(f"Trade vs {pred}", f"Trade vs {self.label(pred)}")
        return out

    def failed_notes(self, label):
        return [f"‡ {label} {self.label(p)} seed {s}: failed check{'s' if len(c) > 1 else ''} {', '.join(c)} "
                "(its values are kept; see DEVLOG)." for (p, s), c in sorted(self.failed.items())]

    def missing(self):
        return [f"{self.label(p)}/seed{s}" for p in self.policies for s in SEEDS if (p, s) not in self.S]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args(argv)
    res = Path(a.results)
    rows: list[dict] = []

    bA = {e: Block(res, A_POLICIES, lambda p, s, e=e: a_dir(res, e, p, s), f"A_{e}") for e in SCENARIOS}
    b_keys = tuple(f"{p}@{lv}" for p in B_POLICIES for lv in ("current", "tight"))
    bB = Block(res, b_keys, lambda k, s: b_dir(res, k, s), "B_E1", part="B")
    c_keys = tuple(f"{p}@{'Linf' if l is None else f'L{l}'}" for p in C_POLICIES for l in LEADS)
    bC = Block(res, c_keys, lambda k, s: c_dir(res, k, s), "C_E2", part="C")
    blocks = [*bA.values(), bB, bC]
    bad = [x for b in blocks for x in b.bad]

    cad = [cadence(d) for d in (c_dir(res, f"predictive-pinned@{t}", s) for t in ("L30", "L120", "Linf")
                                 for s in SEEDS) if d]
    cad_line = ("" if not cad else
                f"Over the E2-base runs ({len(cad)} runs), each run spans {min(c['span_h'] for c in cad)}–"
                f"{max(c['span_h'] for c in cad)} simulated hours and has a median of "
                f"{statistics.median(c['recals_per_qpu'] for c in cad):g} recals per QPU (of which "
                f"{statistics.median(c['ondemand_per_qpu'] for c in cad):g} on-demand), with a QPU paused by a recal "
                f"for a median {100 * statistics.median(c['paused_frac'] for c in cad):.1f}% of the time. ")

    out = ["# Step 2: reservations + live status, tighter time limits, announcement lead time (simulated)", "",
           "Everything is **simulated**: QPUs are HRES licenses (and GRES counters) on the Docker cluster, jobs run on "
           "Aer, and the calibration feed is simulated at 36× (1 wall s = 0.6 feed min). Drift, the recal schedule and "
           "cadence, job times, the forecast-error parameters, the time-limit rules and the announcement lead times "
           "are **assumptions**. For seed N every run uses workload seed N and feed seed 100+N, RUN_MIN 30, rate "
           "1.5/min, DRAIN_MIN 15, 10 s poll" + (
               ", and the same job manifest as results/static/seed<N>/ (TIGHT runs: the same jobs, only the time "
               "limits differ)." if not bad else f"; MANIFEST MISMATCH: {bad}."), "",
           "**Slurm 26.11.0** for every run here (`CLUSTER_ENV_FILE=.env.26.11`); the version is in each column "
           "header. A run that failed one of summarize.py's sanity checks is marked ‡ and listed under its table. "
           "Columns from PR #10 (reservations, predictive, predictive-pinned, reactive at the current limits and "
           "full announcement) are read from its run directories, not re-run.", "",
           "**reservations-hres** = reservations + live status: the same per-job license requests and license-only "
           "reservations from the published schedule as reservations, with the vendor HRES plugin ON "
           "(resources.yaml), so a QPU the feed reports paused also blocks new license jobs (HRESDisabled). The "
           "plugin notices a status change on its 10 s maintenance cycle (11–14 s wall, about 7–8 feed min, in the "
           "2026-12-03 check). reservations runs the same licenses without the plugin.", "",
           "- **Overlap rows** as in pinned_forecast_table.md: the PR #5 metric (poll-time windows) and the overlap "
           "with the feed's true windows (job times mapped to feed time through queue.log; 1 s sacct resolution = "
           "0.6 feed min), split by recal type.",
           "- p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum (one job).",
           "- **Trade vs X** = (extra QPU+hybrid wait X adds) / (recal overlap it saves, PR #5 metric), per seed; "
           "only defined where X both saves overlap and adds wait. It isn't a cost model.",
           "- n = 5 seeds, and each E2/E3 run has only 2 on-demand recals (one per QPU), so many differences are "
           "within noise.", "",
           "## Block A: reservations + live status, scenarios E0–E3 (simulated; parameters are assumptions)", ""]
    out += [f"- **{e}** (FORECAST_ERR_MIN={n}, ONDEMAND_PER_DAY={od}): {lab}" for e, (n, od, lab) in SCENARIOS.items()]
    out += ["", PIN_NOTE, ""]
    for e, (n, od, lab) in SCENARIOS.items():
        b = bA[e]
        out += [f"### A {e}: {lab} (simulated; assumption)", ""]
        out += b.metric_tables(w5.METRICS + SPLIT_METRICS, "####", rows, {"block": "A", "scenario": e})
        out += b.trade_table("predictive-pinned", ["reservations", "reservations-hres", "reactive"], "####", rows,
                             {"block": "A", "scenario": e})
        out += b.trade_table("predictive", ["reservations", "reservations-hres", "reactive"], "####", rows,
                             {"block": "A", "scenario": e})
        out += [*b.failed_notes(f"A {e}"), ""] if b.failed else []
        if b.missing():
            out += [f"A {e} not run yet: {', '.join(b.missing())}.", ""]

    out += ["## Block B: time limits, current vs TIGHT, under E1 (simulated; the limit rules are assumptions)", "",
            "- **current**: limit_s = ceil(hold_s · 1.5) + 30 (PR #10 runs; reservations-hres from Block A).",
            f"- **TIGHT**: limit_s = ceil(hold_s · {TIGHT[0]}) + {TIGHT[1]}. Slurm 26.11.0 rounds every limit up to "
            "whole minutes, so 60 s is the shortest effective limit (results/step2/timelimit/step0_26.11.0.log).",
            "- E1: announced recals shifted, published start = true start + U(-60, +60) feed min (an assumption).",
            "- **Margin** = published start of the job's next recal − the job's end, over QPU/hybrid jobs that ended "
            "before that recal's true start (feed min; negative = ended after the published start, before a recal "
            "that came late).", "", PIN_NOTE, ""]
    out += bB.metric_tables(w5.METRICS + SPLIT_METRICS + MARGIN_METRICS, "###", rows, {"block": "B", "scenario": "E1"})
    for lv in ("current", "tight"):
        out += bB.trade_table(f"predictive-pinned@{lv}", [f"{p}@{lv}" for p in ("reservations", "reservations-hres",
                                                                                 "reactive")], "###", rows,
                              {"block": "B", "scenario": f"E1 {lv}"})
    out += [*bB.failed_notes("B E1"), ""] if bB.failed else []
    if bB.missing():
        out += [f"B not run yet: {', '.join(bB.missing())}.", ""]

    out += ["## Block C: announcement lead time on the E2 base (simulated; lead times are assumptions)", "",
            "- E2 base: exact announced schedule (FORECAST_ERR_MIN=0) and one unannounced 40 min on-demand recal per "
            "QPU per simulated day.",
            "- **L** (`--announce-lead-min`): a recal is visible as next_recal only from its true start − L feed min; "
            "before that next_recal is null. reservations and reservations-hres then reserve each recal as it is "
            "announced (make_reservations.py watch, every 5 wall s); predictive-pinned's gate sees it at its next "
            "poll. **L=∞** is the E2 runs (every recal published as soon as it is the next one; reservations made "
            "up front).",
            "- **Cadence (assumption, unchanged):** the feed's model has a daily full recal and quick recals about "
            "every 6 h. " + cad_line + "That is denser than the real centers' full-recal cadence (about twice a week "
            "on one system), so overlap per run is not a prediction for real systems.", "", PIN_NOTE, ""]
    out += bC.metric_tables(w5.METRICS + LEAD_METRICS, "###", rows, {"block": "C", "scenario": "E2"})
    for t in ("L30", "L120", "Linf"):
        out += bC.trade_table(f"predictive-pinned@{t}", [f"{p}@{t}" for p in ("reservations", "reservations-hres")],
                              "###", rows, {"block": "C", "scenario": f"E2 {t}"})
    out += [*bC.failed_notes("C E2"), ""] if bC.failed else []
    if bC.missing():
        out += [f"C not run yet: {', '.join(bC.missing())}.", ""]

    (res / "step2_table.md").write_text("\n".join(out))
    with open(res / "step2_table.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=["table", "block", "scenario", "metric", "policy", "seed", "value",
                                           "slurm_version", "simulated"])
        wr.writeheader()
        wr.writerows(rows)
    n = sum(len(b.S) for b in blocks)
    miss = sum(len(b.missing()) for b in blocks)
    print(f"wrote {res / 'step2_table.md'} and .csv ({n} run cells; missing {miss}; simulated)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
