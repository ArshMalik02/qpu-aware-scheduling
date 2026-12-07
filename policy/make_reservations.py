#!/usr/bin/env python3
"""Turn the feed's published recal schedule into Slurm license-only reservations. SIMULATED.

The "reservations" baseline on Slurm 26.11: before the workload starts, each recal that
the feed publishes for the run's horizon becomes a reservation on that QPU's HRES
license only (Licenses=qpu0:1 or qpu1:1, Flags=LICENSE_ONLY, no nodes), so classical
jobs on c1/c2 are never blocked. Slurm then won't start a license job whose time limit
would run into a reservation (checked on 26.11.0: such a job pends with reason
"ReqNodeNotAvail, May be reserved for other job").

Only published recals get a reservation: the feed's unannounced on-demand recals
(--ondemand-per-day) are never published, so they are skipped here.

The schedule is the feed's published one: forecast_log() is the function the feed uses
to publish next_recal.start (with --forecast-err-min 0 that is the exact start). The
feed itself only publishes the next recal per QPU, so the whole horizon is read from the
same function here. Feed time maps to wall time through the feed's clock:
    wall = now_wall + (feed_time - feed_now) / speed
Reservations use StartTime and EndTime (second precision; Duration= rounds up to
whole minutes on 26.11.0).

Usage (inside slurmctld; the feed module is staged in /data/feed):
  make_reservations.py create --seed 101 --speed 36 --horizon-min 50 --log RUN/reservations.log
  make_reservations.py delete --log RUN/reservations.log
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

PREFIX = "recal_"
LICENSE = {"qpu0": "qpu0", "qpu1": "qpu1"}  # feed QPU id -> HRES license name


def wall_iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def plan(recals: list[dict], feed_now: datetime, now_wall: float, speed: float,
         min_lead_s: float = 5.0) -> list[dict]:
    """Reservation windows (wall clock) for published recals (pure).

    Each recal is {"qpu", "kind", "published_start", "true_start", "true_end"}; the
    window is [published_start, published_start + duration] in feed time, mapped to wall
    seconds. Windows already over are dropped; one already running starts min_lead_s from
    now (a reservation can't start in the past). Unannounced on-demand recals
    ("announced": false, no published start) are skipped: nothing was published for them.
    """
    out = []
    for r in recals:
        if r.get("announced") is False or r.get("published_start") is None:
            continue
        pub = datetime.fromisoformat(r["published_start"].replace("Z", "+00:00"))
        dur = (datetime.fromisoformat(r["true_end"].replace("Z", "+00:00"))
               - datetime.fromisoformat(r["true_start"].replace("Z", "+00:00"))).total_seconds()
        start = now_wall + (pub - feed_now).total_seconds() / speed
        end = start + dur / speed
        if end <= now_wall + min_lead_s:
            continue
        start = max(start, now_wall + min_lead_s)
        out.append({"qpu": r["qpu"], "license": LICENSE[r["qpu"]], "kind": r["kind"],
                    "published_start": r["published_start"],
                    "name": f"{PREFIX}{r['qpu']}_{pub.strftime('%d%H%M%S')}",
                    "start_wall": wall_iso(start), "end_wall": wall_iso(end),
                    "duration_wall_s": round(end - start, 1)})
    return out


def scontrol(*args: str) -> tuple[int, str]:
    r = subprocess.run(["scontrol", *args], capture_output=True, text=True)
    return r.returncode, (r.stdout + r.stderr).strip()


def create(a: argparse.Namespace) -> int:
    sys.path.insert(0, a.feed_dir)
    import calibration_feed as f
    with urllib.request.urlopen(a.feed.rstrip("/") + "/qpus", timeout=5) as r:
        now_wall = time.time()
        body = json.load(r)
    feed_now = datetime.fromisoformat(body["qpus"][0]["updated_at"].replace("Z", "+00:00"))
    cfg = f.FeedConfig(seed=a.seed, speed=a.speed, forecast_err_min=a.forecast_err_min,
                       ondemand_per_day=a.ondemand_per_day)
    horizon = timedelta(minutes=a.horizon_min * a.speed)
    recals = f.forecast_log(cfg, feed_now - timedelta(hours=3), feed_now + horizon, mark_announced=True)
    windows = plan(recals, feed_now, now_wall, a.speed)
    ok = True
    with open(a.log, "a") as log:
        log.write(json.dumps({"event": "plan", "feed_now": f._iso(feed_now), "wall_now": wall_iso(now_wall),
                              "seed": a.seed, "speed": a.speed, "horizon_min": a.horizon_min,
                              "forecast_err_min": a.forecast_err_min, "ondemand_per_day": a.ondemand_per_day,
                              "skipped_unannounced": sum(r.get("announced") is False for r in recals),
                              "reservations": len(windows), "simulated": True}) + "\n")
        for w in windows:
            cmd = ["create", "reservation", f"ReservationName={w['name']}", f"StartTime={w['start_wall']}",
                   f"EndTime={w['end_wall']}", f"Licenses={w['license']}:1", "Users=root", "Flags=LICENSE_ONLY"]
            rc, out = scontrol(*cmd)
            ok = ok and rc == 0
            log.write(json.dumps({"event": "create", **w, "cmd": "scontrol " + " ".join(cmd),
                                  "rc": rc, "output": out, "simulated": True}) + "\n")
            print(f"{w['name']}: {w['start_wall']} -> {w['end_wall']} ({w['duration_wall_s']} s) "
                  f"Licenses={w['license']}:1 rc={rc} {out}", flush=True)
        rc, out = scontrol("show", "reservation")
        log.write(json.dumps({"event": "show", "output": out, "simulated": True}) + "\n")
    return 0 if ok else 1


def delete(a: argparse.Namespace) -> int:
    rc, out = scontrol("show", "reservation", "--oneliner")
    names = [tok.split("=", 1)[1] for line in out.splitlines() for tok in line.split()
             if tok.startswith("ReservationName=") and tok.split("=", 1)[1].startswith(PREFIX)]
    with open(a.log, "a") as log:
        for n in names:
            rc, o = scontrol("delete", f"reservation={n}")
            log.write(json.dumps({"event": "delete", "name": n, "rc": rc, "output": o, "simulated": True}) + "\n")
    print(f"deleted {len(names)} {PREFIX}* reservation(s)", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Feed recal schedule -> license-only reservations (simulated).")
    ap.add_argument("action", choices=("create", "delete"))
    ap.add_argument("--feed", default="http://feed:8787")
    ap.add_argument("--feed-dir", default="/data/feed")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--speed", type=float, default=36.0)
    ap.add_argument("--forecast-err-min", type=float, default=0.0)
    ap.add_argument("--ondemand-per-day", type=int, default=0,
                    help="the feed's on-demand recals (never published, so never reserved)")
    ap.add_argument("--horizon-min", type=float, default=50.0, help="wall minutes ahead to cover")
    ap.add_argument("--log", required=True)
    a = ap.parse_args(argv)
    return create(a) if a.action == "create" else delete(a)


if __name__ == "__main__":
    sys.exit(main())
