#!/usr/bin/env python3
"""Feed-only drift calibration for step 3b (feed seeds 101-110). SIMULATED; no cluster.

Reuses policy/step3_feed_calibration.py's qpu_row() (drift recals per QPU-day, paused
fractions, drift recals in a run's first --run-h feed hours, ratio at the epoch) for any
feed seeds, at the step 3 drift parameters R = 0.07/feed h, S = 0.5, T = 0.5
(assumptions; unchanged). Adds, per QPU, every drift recal that starts in [epoch - 1 h,
epoch + --list-h feed h), in feed hours from the epoch, so a recal that started before
the epoch but overlaps the run start shows up, and so do recals just after --run-h. Step 0c:
the gate margin of the longest job right after a reset, noise-free and at the highest
published reading sampled at true ratio 1.0 (gate_margin()).

  python3 policy/step3b_feed_calibration.py [--seeds 101-110] [--days 100] [--run-h 20] [--list-h 24]
"""

from __future__ import annotations

import argparse
import statistics
import sys
from datetime import timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import step3_feed_calibration as cal  # noqa: E402
from step3_feed_calibration import f  # noqa: E402  (calibration_feed)

R, S, T = 0.07, 0.5, 0.5


def parse_seeds(s: str) -> list[int]:
    out = []
    for part in s.split(","):
        a, _, b = part.partition("-")
        out += list(range(int(a), int(b or a) + 1))
    return out


def cfg_for(seed: int, rate: float = R) -> "f.FeedConfig":
    return f.FeedConfig(seed=seed, drift_rate_per_h=rate, drift_sigma=S, drift_threshold=T)


def drift_list(cfg, q: str, list_h: float) -> list[tuple[float, float]]:
    """(start, end) feed hours from the epoch of each drift recal on q that starts in
    [epoch - 1 h, epoch + list_h)."""
    t0 = cfg.epoch
    ws = f.drift_windows(cfg, q, t0 - timedelta(days=1), t0 + timedelta(hours=list_h + 1))
    h = lambda t: (t - t0).total_seconds() / 3600
    return [(round(h(w.start), 2), round(h(w.end), 2)) for w in ws if -1 <= h(w.start) < list_h]


def rows(seeds, days: int, run_h: float, list_h: float, rate: float = R) -> list[dict]:
    out = []
    for s in seeds:
        cfg = cfg_for(s, rate)
        for q in f.qpu_ids(cfg):
            out.append({**cal.qpu_row(cfg, q, days, run_h), "drift_list": drift_list(cfg, q, list_h)})
    return out


def report(rs: list[dict], seeds, days: int, run_h: float, list_h: float, rate: float = R) -> list[str]:
    out = [f"# Feed-only drift calibration, step 3b (simulated; R = {rate}/feed h, S = {S}, T = {T} are assumptions,"
           " the same as step 3)",
           f"# {days} simulated days and the first {run_h:g} feed h of a run, feed seeds {seeds[0]}-{seeds[-1]}, 2 QPUs",
           "seed qpu  drift/day  paused  paused(announced only)  drift_in_run  paused_in_run  ratio_at_epoch"]
    for r in rs:
        out.append(f"{r['seed']} {r['qpu']}  {r['drift_per_day']:.2f}  {r['paused']:.3f}  {r['paused_announced']:.3f}"
                   f"  {r['drift_in_run']}  {r['paused_in_run']:.3f}  {r['ratio_at_epoch']:.3f}")
    out.append(f"# drift recals starting in [-1, {list_h:g}) feed h from the epoch, (start, end) in feed h:")
    for r in rs:
        out.append(f"{r['seed']} {r['qpu']}  " + (", ".join(f"({a:.2f}, {b:.2f})" for a, b in r["drift_list"]) or "none"))
    per_seed = {s: sum(r["drift_in_run"] for r in rs if r["seed"] == s) for s in seeds}
    for s in seeds:
        out.append(f"seed {s}: drift recals in the first {run_h:g} feed h (both QPUs): {per_seed[s]}")
    out += [f"seeds with a drift recal in the first {run_h:g} feed h: {sum(v > 0 for v in per_seed.values())} of "
            f"{len(seeds)}; {sum(per_seed.values())} in total",
            f"mean drift recals per QPU-day: {statistics.mean(r['drift_per_day'] for r in rs):.3f} "
            f"(per QPU {min(r['drift_per_day'] for r in rs):.2f}-{max(r['drift_per_day'] for r in rs):.2f})",
            f"median paused fraction over {days} days: {statistics.median(r['paused'] for r in rs):.3f} "
            f"(announced recals only: {statistics.median(r['paused_announced'] for r in rs):.3f})",
            f"median paused fraction over the first {run_h:g} feed h: "
            f"{statistics.median(r['paused_in_run'] for r in rs):.3f}",
            f"ratio at the epoch: median {statistics.median(r['ratio_at_epoch'] for r in rs):.3f}, "
            f"max {max(r['ratio_at_epoch'] for r in rs):.3f}"]
    return out


LONGEST_LIMIT_WALL_S = 420   # longest QPU/hybrid Slurm limit in results/static/seed1-10 (seeds 2-7)
POLL_WALL_S = 10


def gate_margin(seeds, days: int, r0: float = R, speed: float = 36.0,
                limit_wall_s: float = LONGEST_LIMIT_WALL_S, poll_wall_s: float = POLL_WALL_S) -> dict:
    """Step 0c (feed-only): does the longest job fit right after a reset?

    Noise-free: 1.0 + R0 * (limit + poll, feed h) < 1 + T, through predictive.drift_fits.
    With the reading noise: the published reading (feed drift_reading) one feed second after
    every recal end (any kind) on both QPUs over `days` days, where the true ratio is 1.0;
    the highest reading must still fit. Returns the numbers."""
    import predictive
    lim, poll = limit_wall_s * speed, poll_wall_s * speed      # feed seconds
    trig = 1 + T
    need = r0 * (lim + poll) / 3600
    readings = []
    for s in seeds:
        cfg = f.FeedConfig(seed=s, speed=speed, drift_rate_per_h=R, drift_sigma=S, drift_threshold=T)
        t0, t1 = cfg.epoch, cfg.epoch + timedelta(days=days)
        for q in f.qpu_ids(cfg):
            ends = [w.end for w in f.drift_windows(cfg, q, t0, t1)]
            ends += [w.end for d in range(days) for w in f._day_windows(cfg, q, d) if w.kind in f.ANNOUNCED_KINDS]
            for e in ends:
                t = e + timedelta(seconds=1)
                readings.append((f.drift_reading(cfg, q, t)["error_ratio"], f.error_ratio(cfg, q, t)))
    top = max(r for r, _ in readings)
    return {"limit_feed_h": lim / 3600, "poll_feed_h": poll / 3600, "projection": round(need, 4),
            "fits_at_1": predictive.drift_fits({"error_ratio": 1.0, "trigger_ratio": trig}, lim, poll, r0),
            "margin_at_1": round(trig - 1.0 - need, 4), "n_readings": len(readings),
            "max_truth": round(max(t for _, t in readings), 6), "max_reading": top,
            "fits_at_max_reading": predictive.drift_fits({"error_ratio": top, "trigger_ratio": trig}, lim, poll, r0),
            "margin_at_max_reading": round(trig - top - need, 4),
            "reading_limit": round(trig - need, 4), "noise_sd": f.DRIFT_READ_NOISE}


def gate_margin_report(g: dict, seeds, days: int) -> list[str]:
    return [f"# step 0c: gate margin for the longest job (Slurm limit {LONGEST_LIMIT_WALL_S} s wall = "
            f"{g['limit_feed_h']:.1f} feed h, plus the {g['poll_feed_h']:.1f} feed h poll), R0 = {R} (assumption)",
            f"noise-free at ratio 1.0: 1.0 + {R} x {g['limit_feed_h'] + g['poll_feed_h']:.1f} = "
            f"{1 + g['projection']:.3f} < {1 + T}: fits = {g['fits_at_1']}, margin {g['margin_at_1']:.3f}",
            f"with the reading noise (sd {g['noise_sd']}): {g['n_readings']} published readings 1 feed s after every "
            f"recal end, feed seeds {seeds[0]}-{seeds[-1]}, {days} days, both QPUs (true ratio at most "
            f"{g['max_truth']:.6f}); highest reading {g['max_reading']:.4f}: fits = {g['fits_at_max_reading']}, "
            f"margin {g['margin_at_max_reading']:.3f}",
            f"the drift rule would hold this job only for a reading of {g['reading_limit']:.3f} or more "
            f"(about {(g['reading_limit'] - 1) / g['noise_sd']:.1f} noise sd above a true 1.0)"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", default="101-110")
    ap.add_argument("--days", type=int, default=100)
    ap.add_argument("--run-h", type=float, default=20.0)
    ap.add_argument("--list-h", type=float, default=24.0)
    ap.add_argument("--out", help="also write the report to this file")
    a = ap.parse_args(argv)
    seeds = parse_seeds(a.seeds)
    lines = report(rows(seeds, a.days, a.run_h, a.list_h), seeds, a.days, a.run_h, a.list_h)
    lines += gate_margin_report(gate_margin(seeds, a.days), seeds, a.days)
    text = "\n".join(lines) + "\n"
    print(text, end="")
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
