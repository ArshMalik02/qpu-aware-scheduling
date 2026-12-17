"""Step 3b check: recompute the headline numbers from RAW logs only (sacct.txt, submitted.log,
queue.log, forecast.log, transitions.log, run_config.json), without summary.json or jobs.csv and
without the table code, and compare with results/step3b_table.csv. SIMULATED.
Usage: python3 policy/step3b_recompute.py <repo>"""
import csv, json, statistics, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

repo = Path(sys.argv[1])
sys.path.insert(0, str(repo / "feed"))
import calibration_feed as f


def t(s):
    if not s or s in ("Unknown", "None"):
        return None
    return datetime.fromisoformat(s.replace("Z", "")).replace(tzinfo=timezone.utc)


def jl(p):
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()] if p.exists() else []


def p95(xs):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(0.95 * len(xs)))] if xs else None


def run(d):
    cfg = json.loads((d / "run_config.json").read_text())
    sp = float(cfg["feed_speed"])
    sub = {r["job_id"]: r for r in jl(d / "submitted.log")}
    rows = [r for r in csv.DictReader((d / "sacct.txt").read_text().splitlines(), delimiter="|") if r["JobID"] in sub]
    q = [x for x in jl(d / "queue.log") if x.get("feed_time")]
    aw, af = t(q[0]["wall"]), t(q[0]["feed_time"])
    feed = lambda w: af + (w - aw) * sp
    f0, f1 = min(t(x["feed_time"]) for x in q), max(t(x["feed_time"]) for x in q)
    fc = jl(d / "forecast.log")
    nq = {n: qq for qq, n in (kv.split("=") for kv in cfg.get("map", "qpu0=c1,qpu1=c2").split(","))}
    fcfg = f.FeedConfig(seed=int(cfg["feed_seed"]), speed=sp, drift_rate_per_h=float(cfg["drift_rate_per_h"]),
                        drift_sigma=float(cfg["drift_sigma"]), drift_threshold=float(cfg["drift_threshold"]),
                        drift_publish=bool(int(cfg["drift_publish"])), drift_announce=bool(int(cfg["drift_announce"])))
    ov = {"drift": 0.0, "sched": 0.0}
    djobs = set()
    wait = {"qpu": [], "hybrid": []}
    raw, cor, names = [], [], {}
    for r in rows:
        s = sub[r["JobID"]]
        typ = s["type"]
        st, en, sb = t(r["Start"]), t(r["End"]), t(r["Submit"])
        names[r["JobID"]] = r["JobName"]
        if typ == "classical":
            continue
        wait[typ].append(((st - sb).total_seconds() + s.get("submit_delay_s", 0)) * sp / 60)
        fs, fe, qpu = feed(st), feed(en), nq[r["NodeList"]]
        for w in fc:
            if w["qpu"] != qpu:
                continue
            o = (min(fe, t(w["true_end"])) - max(fs, t(w["true_start"]))).total_seconds()
            if o > 0:
                ov["drift" if w["kind"] == "drift" else "sched"] += o / 60
                if w["kind"] == "drift":
                    djobs.add(r["JobName"])
        raw.append(f.error_ratio(fcfg, qpu, fs))
        # 1 s sacct correction: start inside a true window with <= one wall second (sp feed s) left
        fx = fs
        for w in fc:
            if w["qpu"] == qpu and t(w["true_start"]) <= fs < t(w["true_end"]) \
                    and (t(w["true_end"]) - fs).total_seconds() <= sp:
                fx = t(w["true_end"]) + timedelta(seconds=1)
                break
        cor.append(f.error_ratio(fcfg, qpu, fx))
    Q = 1 + float(cfg["drift_threshold"]) / 2
    qpus = sorted({w["qpu"] for w in fc}) or ["qpu0", "qpu1"]
    paused = sum(max(0.0, (min(t(w["true_end"]), f1) - max(t(w["true_start"]), f0)).total_seconds()) for w in fc)
    # drift-rule-alone holds
    held = None
    if cfg.get("drift_gate"):
        r0, trig = float(cfg["drift_rate_nominal"]), 1 + float(cfg["drift_threshold"])
        poll = float(cfg.get("poll_interval_s", 10)) * sp / 60
        lic = {k: v["qpu_license"] for k, v in sub.items() if v.get("qpu_license")}
        hs = set()
        for e in jl(d / "transitions.log"):
            if e.get("event") not in ("gate_hold", "gate_rehold") or e.get("job") not in lic:
                continue
            g = (e.get("qpus") or {}).get(lic[e["job"]]) or {}
            need = e["limit_feed_min"] + poll
            ok = g.get("status") == "online" and (g.get("to_next_recal_feed_min") is None or g["to_next_recal_feed_min"] >= need)
            if ok and g.get("error_ratio") is not None and g["error_ratio"] + r0 * need / 60 >= trig:
                hs.add(e["job"])
        held = len(hs)
    md = lambda xs: statistics.median(xs) if xs else None
    return {
        "drift_recals": sum(1 for w in fc if w["kind"] == "drift" and w.get("announced") is False
                            and f0 <= t(w["true_start"]) <= f1),
        "ov_drift": round(ov["drift"], 1), "drift_jobs": sorted(djobs), "ov_true": round(ov["drift"] + ov["sched"], 1),
        "qpu_med": round(md(wait["qpu"]), 1), "qpu_p95": round(p95(wait["qpu"]), 1),
        "hyb_med": round(md(wait["hybrid"]), 1) if wait["hybrid"] else None,
        "hyb_p95": round(p95(wait["hybrid"]), 1) if wait["hybrid"] else None,
        "paused": round(paused / ((f1 - f0).total_seconds() * len(qpus)), 3),
        "sr_med": round(md(raw), 4), "sr_p95": round(p95(raw), 4), "above_q": round(sum(x > Q for x in raw) / len(raw), 4),
        "sr_med_c": round(md(cor), 4), "sr_p95_c": round(p95(cor), 4), "above_q_c": round(sum(x > Q for x in cor) / len(cor), 4),
        "held_alone": held, "waits": {r["JobName"]: (t(r["Start"]) - t(r["Submit"])).total_seconds()
                                       + sub[r["JobID"]].get("submit_delay_s", 0)
                                       for r in rows if sub[r["JobID"]]["type"] != "classical"},
        "not_run": sorted(f"{v['type']}-{v['idx']:03d}" for k, v in sub.items() if k not in {r["JobID"] for r in rows}),
        "speed": sp, "states": sorted({r["State"] for r in rows}), "n": len(rows)}


res = repo / "results"
LAB = {"drift_recals": "Unannounced drift recals that started during the run (both QPUs)",
       "ov_drift": "Overlap from drift recals (true windows, feed min)",
       "n_drift_jobs": "Jobs that overlapped a drift recal (true windows)",
       "ov_true": "Total recal overlap vs the feed's true windows (feed min)",
       "qpu_med": "QPU-only wait median (feed min)", "qpu_p95": "QPU-only wait p95 (feed min)",
       "hyb_med": "Hybrid wait median (feed min)", "hyb_p95": "Hybrid wait p95 (feed min)",
       "paused": "QPU time paused by a recal, any kind (fraction of the run's feed time)",
       "sr_med": "Error ratio at job start, median (ground truth, raw)",
       "sr_med_c": "Error ratio at job start, median, starts corrected for 1 s sacct resolution",
       "sr_p95": "Error ratio at job start, p95 (ground truth, raw)",
       "sr_p95_c": "Error ratio at job start, p95, starts corrected",
       "above_q": "Fraction of QPU/hybrid jobs started above Q = 1.25 (raw)",
       "above_q_c": "Fraction started above Q, starts corrected",
       "held_alone": "Jobs held by the drift rule alone (recomputed from the gate log; approximate)"}
tab = {}
for r in csv.DictReader((res / "step3b_table.csv").open()):
    if r["seed"] not in ("median",):
        tab[r["block"], r["metric"], r["arm"], r["seed"]] = r["value"]
mism, n = [], 0
R = {}
for arm in ("A1-pp-hidden", "A2-pp-drift"):
    for s in range(1, 11):
        d = res / "step3" / arm / f"seed{s}"
        if not (d / "sacct.txt").exists():
            continue
        x = run(d)
        x["n_drift_jobs"] = len(x["drift_jobs"])
        R[arm, s] = x
        print(arm, s, json.dumps({k: v for k, v in x.items() if k not in ("waits", "speed")}))
        blk = "seeds_1-5" if s <= 5 else "seeds_6-10"
        for k, lab in LAB.items():
            tv = tab.get((blk, lab, arm, str(s)))
            mine = x[k]
            ok = (tv in ("", None) and mine is None) or (tv not in ("", None) and mine is not None
                                                          and abs(float(tv) - float(mine)) < 1e-9)
            n += 1
            if not ok:
                mism.append((arm, s, k, tv, mine))
for s in range(1, 11):
    if ("A1-pp-hidden", s) in R and ("A2-pp-drift", s) in R:
        a1, a2 = R["A1-pp-hidden", s], R["A2-pp-drift", s]
        common = set(a1["waits"]) & set(a2["waits"])
        v = round(sum(a2["waits"][n] - a1["waits"][n] for n in common) * a2["speed"] / 60, 1)
        tv = tab.get(("wait_diff", "Summed QPU+hybrid wait A2 - A1 (feed min)", "A2-A1", str(s)))
        n += 1
        print("waitdiff", s, v, "table", tv)
        if tv in ("", None) or abs(float(tv) - v) > 1e-9:
            mism.append(("A2-A1", s, "waitdiff", tv, v))
print(f"compared {n} values; mismatches {len(mism)}")
for m in mism:
    print("MISMATCH", m)
print("not run:", {f"{a}/seed{s}": x["not_run"] for (a, s), x in R.items() if x["not_run"]})
