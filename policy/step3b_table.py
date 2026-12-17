#!/usr/bin/env python3
"""Step 3b table (Slurm 26.11.0): the Step 3 drift arms A1/A2 on seeds 6-10, pooled with
seeds 1-5. SIMULATED.

Writes results/step3b_table.md (and .csv). Columns A1-pp-hidden and A2-pp-drift (no E0
reference); three blocks: seeds 1-5 (the Step 3 runs, read only), seeds 6-10 and seeds 1-10
pooled, each with per-seed values and the block median. The metric functions are imported
from step3_table.py (overlap_by_source, paused_frac, drift_alone_holds, started_in_run,
start_quality / correct_starts) and week5_table.py; step3_table.* is not regenerated.

Below the tables: every start moved by correct_starts() in seeds 6-10, the jobs that
overlapped a drift recal (true windows) per seed and arm, and the summed QPU+hybrid wait
difference A2 - A1 per seed. Every run's manifest must match
results/static/seed<N>/manifest.json byte for byte. Stdlib only.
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
import step3_table as s3  # noqa: E402
import week5_table as w5  # noqa: E402
from forecast_table import Run, ts  # noqa: E402

ARMS = ("A1-pp-hidden", "A2-pp-drift")
OLD, NEW = (1, 2, 3, 4, 5), (6, 7, 8, 9, 10)
BLOCKS = (("Seeds 1-5 (Step 3 runs)", OLD), ("Seeds 6-10 (Step 3b runs)", NEW), ("Seeds 1-10 pooled", OLD + NEW))


def run_dir(res: Path, arm: str, s: int) -> Path | None:
    return s3.run_dir(res, arm, s)


def drift_overlap_jobs(d: Path) -> list[dict]:
    """QPU/hybrid jobs that overlapped a drift recal's TRUE window of their QPU (same
    mapping as step3_table.overlap_by_source), with the overlap in feed min."""
    r = Run("", d)
    node_qpu = s2._node_qpu(r)
    feed, rec = r.to_feed(), [w for w in r.recals() if s3._is_drift(w)]
    out = []
    for j in r.qpu_jobs():
        st, en = feed(ts(j["start"])), feed(ts(j["end"]))
        for w in rec:
            if w["qpu"] != node_qpu.get(j["node"]):
                continue
            ov = (min(en, ts(w["true_end"])) - max(st, ts(w["true_start"]))).total_seconds()
            if ov > 0:
                out.append({"job": j["job_id"], "name": j["name"], "qpu": w["qpu"],
                            "recal": f"{w['true_start'][11:16]}–{w['true_end'][11:16]}",
                            "overlap_feed_min": round(ov / 60, 1)})
    return out


def queue_state(entry: str) -> str:
    """'STATE (Reason)' from a queue.log entry 'id|name|STATE|Reason|...', without '|' so it can sit
    in a markdown table cell."""
    f = entry.split("|")
    st, why = (f[2] if len(f) > 2 else ""), (f[3] if len(f) > 3 else "")
    return f"{st} ({why})" if why else st


def not_run(d: Path) -> list[dict]:
    """Jobs in submitted.log that sacct.txt doesn't list. A job the gate still held when the
    drain ended is cancelled by run_baseline.sh and, never eligible, is left out by sacct -S;
    summarize.py's checks look at sacct rows only, so they don't flag it. waited_feed_min is a
    lower bound: from its first to its last queue.log poll (10 s resolution)."""
    sub = [json.loads(l) for l in (d / "submitted.log").read_text().splitlines() if l.strip()]
    seen = {r["JobID"] for r in csv.DictReader((d / "sacct.txt").read_text().splitlines(), delimiter="|")}
    speed = float(json.loads((d / "run_config.json").read_text())["feed_speed"])
    polls = [json.loads(l) for l in (d / "queue.log").read_text().splitlines() if l.strip()]
    out = []
    for x in sub:
        if x["job_id"] in seen:
            continue
        w = [ts(p["wall"]) for p in polls if any(e.split("|")[0] == x["job_id"] for e in p.get("queue", []))]
        last = next((e for p in polls for e in p.get("queue", []) if e.split("|")[0] == x["job_id"]), "")
        out.append({"job": x["job_id"], "name": f"{x['type']}-{x['idx']:03d}", "type": x["type"],
                    "last_state": queue_state(last) if last else None,
                    "waited_feed_min": round((w[-1] - w[0]).total_seconds() * speed / 60, 1) if w else None})
    return out


def wait_sum_diff(a2: Path, a1: Path) -> float:
    """Summed QPU+hybrid qpu_wait_s, A2 minus A1, in feed min (trade_table.trade's 'extra'),
    over the QPU/hybrid jobs that ran in both runs (see not_run())."""
    if (a2 / "manifest.json").read_bytes() != (a1 / "manifest.json").read_bytes():
        raise SystemExit(f"manifest differs: {a2} vs {a1}")
    speed = float(json.loads((a2 / "run_config.json").read_text())["feed_speed"])
    jobs = lambda d: {j["name"]: j for j in csv.DictReader((d / "jobs.csv").read_text().splitlines())}
    j2, j1 = jobs(a2), jobs(a1)
    s = sum(float(j["qpu_wait_s"]) - float(j1[n]["qpu_wait_s"]) for n, j in j2.items()
            if j["type"] != "classical" and n in j1)
    return round(s * speed / 60, 1)


def _S(d):
    return json.loads((d / "summary.json").read_text())


METRICS = [  # (label, fn(run_dir))
    ("Unannounced drift recals that started during the run (both QPUs)",
     lambda d: s3.started_in_run(d, lambda r: s3._is_drift(r) and r.get("announced") is False)),
    ("Overlap from drift recals (true windows, feed min)", lambda d: s3.overlap_by_source(d)["drift"]),
    ("Jobs that overlapped a drift recal (true windows)", lambda d: len({x["job"] for x in drift_overlap_jobs(d)})),
    ("Overlap from announced quick/full recals (true windows, feed min)",
     lambda d: s3.overlap_by_source(d)["schedule"]),
    ("Total recal overlap vs the feed's true windows (feed min)", w5.true_overlap_feed_min),
    ("Total recal overlap, PR #5 metric (poll-time windows, feed min)",
     lambda d: w5.g(_S(d), "recal_overlap", "total_overlap_feed_min")),
    ("QPU-only wait median (feed min)", lambda d: w5.g(_S(d), "qpu_wait", "qpu", "feed_min", "median")),
    ("QPU-only wait p95 (feed min)", lambda d: w5.g(_S(d), "qpu_wait", "qpu", "feed_min", "p95")),
    ("Hybrid wait median (feed min)", lambda d: w5.g(_S(d), "qpu_wait", "hybrid", "feed_min", "median")),
    ("Hybrid wait p95 (feed min)", lambda d: w5.g(_S(d), "qpu_wait", "hybrid", "feed_min", "p95")),
    ("QPU time paused by a recal, any kind (fraction of the run's feed time)", s3.paused_frac),
    ("Error ratio at job start, median (ground truth, raw)", s3.sq("raw", "start_ratio", "median")),
    ("Error ratio at job start, median, starts corrected for 1 s sacct resolution",
     s3.sq("corrected", "start_ratio", "median")),
    ("Error ratio at job start, p95 (ground truth, raw)", s3.sq("raw", "start_ratio", "p95")),
    ("Error ratio at job start, p95, starts corrected", s3.sq("corrected", "start_ratio", "p95")),
    ("Fraction of QPU/hybrid jobs started above Q = 1.25 (raw)", s3.sq("raw", "frac_started_above_q")),
    ("Fraction started above Q, starts corrected", s3.sq("corrected", "frac_started_above_q")),
    ("Jobs held by the drift rule alone (recomputed from the gate log; approximate)", s3.drift_alone_holds),
]


# Rows computed from the feed over the run's feed span only, with no per-job data: they don't
# leave out a job that never ran, so their cells aren't marked § (§ = computed without that job).
# The span itself can be longer when a held job keeps the drain going.
FEED_ONLY = {"Unannounced drift recals that started during the run (both QPUs)",
             "QPU time paused by a recal, any kind (fraction of the run's feed time)"}


class Runs:
    def __init__(self, res: Path):
        self.res = res
        self.dirs = {(a, s): run_dir(res, a, s) for a in ARMS for s in OLD + NEW}
        self.bad = [str(d) for (a, s), d in self.dirs.items() if d and (d / "manifest.json").read_bytes()
                    != (res / "static" / f"seed{s}" / "manifest.json").read_bytes()]
        self.notrun = {k: x for k, d in self.dirs.items() if d and (x := not_run(d))}
        self.failed = {k: sorted(c for c, ok in _S(d).get("checks", {}).items() if not ok)
                       for k, d in self.dirs.items() if d and not all(_S(d).get("checks", {}).values())}
        self._v = {}

    def val(self, a, s, i):
        d = self.dirs[a, s]
        if d is None:
            return None
        if (a, s, i) not in self._v:
            self._v[a, s, i] = METRICS[i][1](d)
        return self._v[a, s, i]

    def cell(self, a, s, i):
        v = self.val(a, s, i)
        return (("–" if self.dirs[a, s] is None else w5.fmt(v)) + ("‡" if (a, s) in self.failed else "")
                + ("§" if (a, s) in self.notrun and METRICS[i][0] not in FEED_ONLY else ""))

    def version(self, a, seeds):
        return sorted({json.loads((self.dirs[a, s] / "run_config.json").read_text()).get("slurm_version", "?")
                       for s in seeds if self.dirs[a, s]})

    def missing(self, seeds):
        return [f"{a}/seed{s}" for a in ARMS for s in seeds if self.dirs[a, s] is None]


def block_table(R: Runs, title: str, seeds, rows_csv: list[dict], block: str) -> list[str]:
    out = [f"## {title}", ""]
    head = " | ".join(f"{a} seed {s}" for a in ARMS for s in seeds)
    vers = "; ".join(f"{a}: {', '.join(R.version(a, seeds)) or 'no runs'}" for a in ARMS)
    out += [f"Slurm: {vers}.", ""]
    out += [f"| Metric | {' | '.join(f'{a} median' for a in ARMS)} | {head} |",
            "|---|" + "---|" * (len(ARMS) * (len(seeds) + 1))]
    for i, (label, _) in enumerate(METRICS):
        meds = [w5.med([R.val(a, s, i) for s in seeds]) for a in ARMS]
        cells = [R.cell(a, s, i) for a in ARMS for s in seeds]
        out.append(f"| {label} | {' | '.join(w5.fmt(m) for m in meds)} | {' | '.join(cells)} |")
        for a, m in zip(ARMS, meds):
            for s in seeds:
                if R.dirs[a, s]:
                    rows_csv.append({"block": block, "metric": label, "arm": a, "seed": s,
                                     "value": R.val(a, s, i), "slurm_version": R.version(a, [s])[0],
                                     "simulated": True})
            rows_csv.append({"block": block, "metric": label, "arm": a, "seed": "median", "value": m,
                             "slurm_version": "", "simulated": True})
    return out + [""]


def corrected_notes(R: Runs, seeds) -> list[str]:
    rows = [(a, s, r) for a in ARMS for s in seeds if R.dirs[a, s] and s3.start_quality(R.dirs[a, s])
            for r in s3.start_quality(R.dirs[a, s])["affected"]]
    out = [f"## Job starts corrected for 1 s sacct resolution, seeds {seeds[0]}-{seeds[-1]}", "",
           "Same rule as results/step3_table.md (step3_table.correct_starts): a QPU/hybrid start that falls inside "
           "a true recal window of its QPU with at most 36 feed s (one wall second) left is evaluated at the "
           "recal's end + 1 s. Gate release and QPU_IN are wall times from transitions.log, where present.", ""]
    if not rows:
        return out + ["No job start was moved.", ""]
    out += ["| Run | Job | QPU | sacct start (wall) | Mapped start (feed) | Recal true end (feed) | Feed s before end "
            "| QPU_IN (wall) | Gate release (wall) | Ratio raw → corrected |", "|---|---|---|---|---|---|---|---|---|---|"]
    hm = lambda t: t.strftime("%H:%M:%S") if t else "–"
    wt = lambda w: w[11:19] if w else "–"
    for a, s, r in rows:
        out.append(f"| {a}/seed{s} | {r['name']} ({r['job']}) | {r['qpu']} | {r['start_wall'][11:19]} "
                   f"| {hm(r['start_feed'])} | {hm(r['recal_end'])} ({r['kind']}) | {r['before_end_s']} "
                   f"| {wt(r['qpu_in_wall'])} | {wt(r['gate_release_wall'])} | {r['ratio_raw']} → {r['ratio_corrected']} |")
    return out + [""]


def overlap_notes(R: Runs) -> list[str]:
    out = ["## Jobs that overlapped a drift recal (true windows)", "",
           "Per seed and arm, every QPU/hybrid job whose run overlapped a drift recal of its QPU (job times mapped "
           "to feed time through queue.log; 1 s sacct resolution = 0.6 feed min).", "",
           "| Run | Job | QPU | Drift recal (feed, true) | Overlap (feed min) |", "|---|---|---|---|---|"]
    count = {}
    for a in ARMS:
        for s in OLD + NEW:
            d = R.dirs[a, s]
            for x in (drift_overlap_jobs(d) if d else []):
                out.append(f"| {a}/seed{s} | {x['name']} ({x['job']}) | {x['qpu']} | {x['recal']} "
                           f"| {x['overlap_feed_min']:g} |")
                count.setdefault((a, s), set()).add(x["name"])
    if not count:
        out = out[:4] + ["No job overlapped a drift recal."]
    out.append("")
    for a in ARMS:
        for title, seeds in BLOCKS:
            ss = [s for s in seeds if (a, s) in count]
            nj = sum(len(count[a, s]) for s in ss)
            have = sum(1 for s in seeds if R.dirs[a, s])
            out.append(f"- {a}, {title.split(' (')[0].lower()}: {len(ss)} of {have} seeds with a drift-recal "
                       f"overlap, {nj} job{'s' if nj != 1 else ''} in total"
                       + (f" ({', '.join(f'seed {s}: ' + ', '.join(sorted(count[a, s])) for s in ss)})" if ss else "")
                       + ".")
    return out + [""]


def wait_notes(R: Runs, rows_csv: list[dict]) -> list[str]:
    out = ["## Summed QPU+hybrid wait, A2 − A1 per seed", "",
           "Sum over QPU/hybrid jobs of (qpu_wait_s in A2-pp-drift − qpu_wait_s in A1-pp-hidden), feed min "
           "(same manifest in both runs). Positive = A2 waited longer in total.", "",
           "| Block | " + " | ".join(f"seed {s}" for s in range(1, 11)) + " | median |",
           "|---|" + "---|" * 11]
    vals = {s: (wait_sum_diff(R.dirs["A2-pp-drift", s], R.dirs["A1-pp-hidden", s])
                if R.dirs["A2-pp-drift", s] and R.dirs["A1-pp-hidden", s] else None) for s in OLD + NEW}
    for s, v in vals.items():
        rows_csv.append({"block": "wait_diff", "metric": "Summed QPU+hybrid wait A2 - A1 (feed min)",
                         "arm": "A2-A1", "seed": s, "value": v, "slurm_version": "", "simulated": True})
    for title, seeds in BLOCKS:
        cells = [w5.fmt(vals[s]) + ("§" if any((x, s) in R.notrun for x in ARMS) else "") if s in seeds else ""
                 for s in range(1, 11)]
        out.append(f"| {title} | {' | '.join(cells)} | {w5.fmt(w5.med([vals[s] for s in seeds]))} |")
    out.append("")
    for s in OLD + NEW:
        for a in ARMS:
            for x in R.notrun.get((a, s), []):
                other = R.dirs[ARMS[1 - ARMS.index(a)], s]
                oj = {j["name"]: j for j in csv.DictReader((other / "jobs.csv").read_text().splitlines())}.get(x["name"])
                ow = float(oj["qpu_wait_feed_min"]) if oj and oj.get("qpu_wait_feed_min") else None
                line = (f"§ Seed {s}: {x['name']} ({x['job']}) never ran in {a} and is left out of that seed's sum; "
                        f"it waited at least {w5.fmt(x['waited_feed_min'])} feed min there before it was cancelled at "
                        f"the drain end (its wait in the other arm: {w5.fmt(ow)} feed min).")
                if a == ARMS[1] and None not in (ow, x["waited_feed_min"], vals[s]):
                    line += (f" Counting it at that lower bound, the seed's A2 − A1 would be at least "
                             f"{w5.fmt(round(vals[s] + x['waited_feed_min'] - ow, 1))} feed min.")
                out.append(line)
    pos = [s for s, v in vals.items() if isinstance(v, (int, float)) and v > 0]
    neg = [s for s, v in vals.items() if isinstance(v, (int, float)) and v < 0]
    out += ["", f"A2 − A1 > 0 on {len(pos)} seeds ({', '.join(map(str, pos)) or 'none'}), < 0 on {len(neg)} "
            f"({', '.join(map(str, neg)) or 'none'}), = 0 on the rest that have both runs.", ""]
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args(argv)
    res = Path(a.results)
    R = Runs(res)
    rows: list[dict] = []
    cfgs = [json.loads((d / "run_config.json").read_text()) for d in R.dirs.values() if d]
    par = sorted({(c.get("drift_rate_per_h"), c.get("drift_sigma"), c.get("drift_threshold")) for c in cfgs})
    r0 = sorted({c.get("drift_rate_nominal") for c in cfgs if c.get("drift_gate")})
    par_txt = "; ".join(f"R = {r}/feed h, S = {s_}, T = {t}" for r, s_, t in par) or "no drift runs yet"
    out = ["# Step 3b: Step 3 drift arms on seeds 6-10, pooled with seeds 1-5 (simulated)", "",
           "Everything is **simulated**: QPUs are HRES licenses on the Docker cluster, jobs run on Aer, and the "
           "calibration feed is simulated at 36× (1 wall s = 0.6 feed min). The drift model and every drift "
           "parameter are **assumptions**. For seed N each run uses workload seed N and feed seed 100+N, RUN_MIN "
           "30, rate 1.5/min, DRAIN_MIN 15, 10 s poll, default time limits (ceil(hold·1.5)+30 s)" + (
               ", and the same job manifest as results/static/seed<N>/ (byte-identical)." if not R.bad
               else f"; MANIFEST MISMATCH: {R.bad}."), "",
           f"**Drift parameters** (assumptions, identical for seeds 1-10): {par_txt}"
           + (f"; R0 = {', '.join(map(str, r0))}/feed h (A2 only)" if r0 else "")
           + "; FORECAST_ERR_MIN 0, no on-demand recals.", "",
           "- **A1-pp-hidden**: predictive-pinned, drift reading not published, drift recals unannounced.",
           "- **A2-pp-drift**: predictive-pinned-drift, drift reading published; the gate also requires "
           "error_ratio + R0·(limit + poll, feed h) < 1 + T.", "",
           "Seeds 1-5 are the Step 3 runs in results/step3/ (read, not re-run; results/step3_table.md is unchanged). "
           "Seeds 6-10 are new. Metric definitions are those of results/step3_table.md (the functions are imported "
           "from policy/step3_table.py). p95 is the value at index int(0.95·n), so for n ≤ 20 it is the maximum. "
           "A run that failed one of summarize.py's sanity checks is marked ‡.", ""]
    for title, seeds in BLOCKS:
        out += block_table(R, title, seeds, rows, title.split(" (")[0].lower().replace(" ", "_"))
    out += overlap_notes(R)
    out += wait_notes(R, rows)
    out += corrected_notes(R, NEW)
    if R.notrun:
        out += ["## Jobs that never ran (§)", "",
                "Submitted jobs missing from sacct.txt. run_baseline.sh cancels whatever is still queued when the "
                "15 min drain ends; a job the gate still held was never eligible, so `sacct -S` leaves it out, and "
                "summarize.py's checks (which read sacct rows only) pass. The run's wait, start-ratio, overlap and "
                "gate values (marked §) are computed without it; the feed-only rows (drift recals started, paused "
                "fraction) use no per-job data and aren't marked, although a held job can lengthen the run's feed "
                "span they cover. Its wait below is a lower bound (first to last queue.log "
                "poll).", "",
                "| Run | Job | Last queue state | Waited at least (feed min) |", "|---|---|---|---|"]
        out += [f"| {a}/seed{s} | {x['name']} ({x['job']}) | {x['last_state']} | {w5.fmt(x['waited_feed_min'])} |"
                for (a, s), xs in sorted(R.notrun.items()) for x in xs] + [""]
    if R.failed:
        out += [f"‡ {a} seed {s}: failed check{'s' if len(c) > 1 else ''} {', '.join(c)} (values kept; see DEVLOG)."
                for (a, s), c in sorted(R.failed.items())] + [""]
    marked = [f"{a}/seed{s}" for (a, s), d in R.dirs.items() if d and (d / "KEPT_FAILED_CHECK3").exists()]
    if marked:
        out += [f"Kept with only check 3 failed on both attempts (marker file KEPT_FAILED_CHECK3): "
                f"{', '.join(marked)}.", ""]
    miss = R.missing(OLD + NEW)
    if miss:
        out += [f"Not run yet: {', '.join(miss)}.", ""]
    (res / "step3b_table.md").write_text("\n".join(out))
    with open(res / "step3b_table.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=["block", "metric", "arm", "seed", "value", "slurm_version", "simulated"])
        wr.writeheader()
        wr.writerows(rows)
    print(f"wrote {res / 'step3b_table.md'} and .csv ({sum(1 for d in R.dirs.values() if d)} runs; "
          f"missing {len(miss)}; simulated)")
    return 1 if R.bad else 0


if __name__ == "__main__":
    sys.exit(main())
