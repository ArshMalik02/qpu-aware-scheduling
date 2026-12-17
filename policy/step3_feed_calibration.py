#!/usr/bin/env python3
"""Feed-only calibration of the drift model (step 3, step 0b). SIMULATED; no cluster.

For feed seeds 101-105 and both QPUs, with drift rate R (default 0.07/feed h), S = 0.5 and
T = 0.5 (assumptions), from the feed's own functions:
  - drift recals per QPU-day over --days simulated days (target about 1);
  - the fraction of QPU time paused by any recal (drift or announced) over those days, and
    by announced recals alone;
  - drift recals in a run's first --run-h feed hours (feed time starts at the epoch in
    every run), and the paused fraction over that span;
  - the ground-truth error ratio at the epoch (each run starts there).

  python3 policy/step3_feed_calibration.py [--rate 0.07] [--days 100] [--run-h 20]
"""

from __future__ import annotations

import argparse
import statistics
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "feed"))
import calibration_feed as f  # noqa: E402

SEEDS = range(101, 106)


def paused(windows, t0, t1) -> float:
    return sum(max(0.0, (min(w.end, t1) - max(w.start, t0)).total_seconds()) for w in windows)


def qpu_row(cfg, q: str, days: int, run_h: float) -> dict:
    t0 = cfg.epoch
    t1, r1 = t0 + timedelta(days=days), t0 + timedelta(hours=run_h)
    drift = f.drift_windows(cfg, q, t0 - timedelta(days=1), t1 + timedelta(days=1))
    ann = [w for d in range(-1, days + 1) for w in f._day_windows(cfg, q, d) if w.kind in f.ANNOUNCED_KINDS]
    return {"seed": cfg.seed, "qpu": q,
            "drift_per_day": sum(t0 <= w.start < t1 for w in drift) / days,
            "paused": paused(drift + ann, t0, t1) / (days * 86400),
            "paused_announced": paused(ann, t0, t1) / (days * 86400),
            "drift_in_run": sum(t0 <= w.start < r1 for w in drift),
            "paused_in_run": paused(drift + ann, t0, r1) / (run_h * 3600),
            "ratio_at_epoch": f.error_ratio(cfg, q, t0)}


def rows(rate: float, days: int, run_h: float, sigma=0.5, threshold=0.5) -> list[dict]:
    out = []
    for s in SEEDS:
        cfg = f.FeedConfig(seed=s, drift_rate_per_h=rate, drift_sigma=sigma, drift_threshold=threshold)
        out += [qpu_row(cfg, q, days, run_h) for q in f.qpu_ids(cfg)]
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=0.07)
    ap.add_argument("--days", type=int, default=100)
    ap.add_argument("--run-h", type=float, default=20.0)
    a = ap.parse_args(argv)
    rs = rows(a.rate, a.days, a.run_h)
    print(f"# Feed-only drift calibration (simulated; R = {a.rate}/feed h, S = 0.5, T = 0.5 are assumptions)")
    print(f"# {a.days} simulated days and the first {a.run_h:g} feed h of a run, feed seeds 101-105, 2 QPUs")
    print("seed qpu  drift/day  paused  paused(announced only)  drift_in_run  paused_in_run  ratio_at_epoch")
    for r in rs:
        print(f"{r['seed']} {r['qpu']}  {r['drift_per_day']:.2f}  {r['paused']:.3f}  {r['paused_announced']:.3f}"
              f"  {r['drift_in_run']}  {r['paused_in_run']:.3f}  {r['ratio_at_epoch']:.3f}")
    for s in SEEDS:
        print(f"seed {s}: drift recals in the first {a.run_h:g} feed h (both QPUs): "
              f"{sum(r['drift_in_run'] for r in rs if r['seed'] == s)}")
    print(f"mean drift recals per QPU-day: {statistics.mean(r['drift_per_day'] for r in rs):.3f} "
          f"(per QPU {min(r['drift_per_day'] for r in rs):.2f}-{max(r['drift_per_day'] for r in rs):.2f})")
    print(f"median paused fraction over {a.days} days: {statistics.median(r['paused'] for r in rs):.3f} "
          f"(announced recals only: {statistics.median(r['paused_announced'] for r in rs):.3f})")
    print(f"median paused fraction over the first {a.run_h:g} feed h: "
          f"{statistics.median(r['paused_in_run'] for r in rs):.3f}")
    print(f"drift recals in the first {a.run_h:g} feed h, all 10 QPU-runs: {sum(r['drift_in_run'] for r in rs)}")
    print(f"ratio at the epoch: median {statistics.median(r['ratio_at_epoch'] for r in rs):.3f}, "
          f"max {max(r['ratio_at_epoch'] for r in rs):.3f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
