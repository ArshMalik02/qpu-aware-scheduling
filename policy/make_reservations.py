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

With an announcement lead time (feed --announce-lead-min L, an assumption) the schedule
isn't known in advance, so `watch` replaces `create`: every 5 wall s it reads the feed's
/qpus and reserves each QPU's next_recal that is announced, not yet reserved and not yet
started, as soon as it appears (L feed min ahead at most). Each create (and failure) is
logged; a failed create is not retried. The feed shows one next_recal per QPU, so a second
recal announced while an earlier one is still ahead would only be seen once the first has
started (not expected with L <= 120 feed min and recals hours apart).

Usage (inside slurmctld; the feed module is staged in /data/feed):
  make_reservations.py create --seed 101 --speed 36 --horizon-min 50 --log RUN/reservations.log
  make_reservations.py watch --speed 36 --log RUN/reservations.log      (until SIGTERM)
  make_reservations.py delete --log RUN/reservations.log
"""

from __future__ import annotations

import argparse
import json
import signal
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


def _t(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def announced_recals(body: dict) -> list[dict]:
    """Each QPU's announced next recal from a feed /qpus response, as plan() input (pure).

    next_recal is null while nothing is announced for the QPU (feed --announce-lead-min).
    The published start is the start (the lead time needs forecast error 0), and the
    window lasts next_recal.duration_min."""
    out = []
    for q in body.get("qpus", []):
        nr = q.get("next_recal")
        if not nr or not nr.get("start") or q.get("id") not in LICENSE:
            continue
        end = _t(nr["start"]) + timedelta(minutes=float(nr["duration_min"]))
        out.append({"qpu": q["id"], "kind": nr.get("kind"), "published_start": nr["start"],
                    "true_start": nr["start"], "true_end": end.strftime("%Y-%m-%dT%H:%M:%SZ")})
    return out


def watch_tick(body: dict, now_wall: float, speed: float, done: set[str],
               min_lead_s: float = 5.0) -> list[dict]:
    """Reservation windows to create at this tick (pure): announced recals whose published
    start is still ahead of the feed's clock and whose reservation name isn't in `done`."""
    feed_now = _t(body["qpus"][0]["updated_at"])
    ahead = [r for r in announced_recals(body) if _t(r["published_start"]) > feed_now]
    return [w for w in plan(ahead, feed_now, now_wall, speed, min_lead_s) if w["name"] not in done]


def scontrol(*args: str) -> tuple[int, str]:
    r = subprocess.run(["scontrol", *args], capture_output=True, text=True)
    return r.returncode, (r.stdout + r.stderr).strip()


def feed_config(f, a: argparse.Namespace):
    """The FeedConfig the running feed serves, from create's flags (drift only if set)."""
    kw = {}
    if getattr(a, "drift_rate_per_h", None) is not None:
        kw = dict(drift_rate_per_h=a.drift_rate_per_h, drift_sigma=a.drift_sigma,
                  drift_threshold=a.drift_threshold, drift_announce=bool(a.drift_announce))
    return f.FeedConfig(seed=a.seed, speed=a.speed, forecast_err_min=a.forecast_err_min,
                        ondemand_per_day=a.ondemand_per_day, **kw)


def drift_fields(a: argparse.Namespace) -> dict:
    """Drift settings for the plan record; empty with drift off, so the log is as before."""
    if getattr(a, "drift_rate_per_h", None) is None:
        return {}
    return {"drift_rate_per_h": a.drift_rate_per_h, "drift_sigma": a.drift_sigma,
            "drift_threshold": a.drift_threshold, "drift_announce": a.drift_announce}


def _opt_float(v: str) -> float | None:
    return None if v.strip().lower() in ("", "none", "null") else float(v)


def create(a: argparse.Namespace) -> int:
    sys.path.insert(0, a.feed_dir)
    import calibration_feed as f
    with urllib.request.urlopen(a.feed.rstrip("/") + "/qpus", timeout=5) as r:
        now_wall = time.time()
        body = json.load(r)
    feed_now = datetime.fromisoformat(body["qpus"][0]["updated_at"].replace("Z", "+00:00"))
    cfg = feed_config(f, a)
    horizon = timedelta(minutes=a.horizon_min * a.speed)
    recals = f.forecast_log(cfg, feed_now - timedelta(hours=3), feed_now + horizon, mark_announced=True)
    windows = plan(recals, feed_now, now_wall, a.speed)
    ok = True
    with open(a.log, "a") as log:
        log.write(json.dumps({"event": "plan", "feed_now": f._iso(feed_now), "wall_now": wall_iso(now_wall),
                              "seed": a.seed, "speed": a.speed, "horizon_min": a.horizon_min,
                              "forecast_err_min": a.forecast_err_min, "ondemand_per_day": a.ondemand_per_day,
                              **drift_fields(a),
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


def create_one(w: dict) -> tuple[int, str, list[str]]:
    cmd = ["create", "reservation", f"ReservationName={w['name']}", f"StartTime={w['start_wall']}",
           f"EndTime={w['end_wall']}", f"Licenses={w['license']}:1", "Users=root", "Flags=LICENSE_ONLY"]
    rc, out = scontrol(*cmd)
    return rc, out, cmd


def watch(a: argparse.Namespace) -> int:
    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(now=True))
    done: set[str] = set()
    ticks = errors = 0
    with open(a.log, "a") as log:
        log.write(json.dumps({"event": "watch_start", "wall_now": wall_iso(time.time()), "speed": a.speed,
                              "interval_s": a.interval, "min_lead_s": a.min_lead_s, "simulated": True}) + "\n")
        log.flush()
        while not stop["now"]:
            try:
                with urllib.request.urlopen(a.feed.rstrip("/") + "/qpus", timeout=5) as r:
                    now_wall = time.time()
                    body = json.load(r)
            except Exception as e:  # feed briefly unreachable: log it and try the next tick
                errors += 1
                log.write(json.dumps({"event": "feed_error", "wall_now": wall_iso(time.time()),
                                      "error": str(e), "simulated": True}) + "\n")
                log.flush()
                time.sleep(a.interval)
                continue
            ticks += 1
            for w in watch_tick(body, now_wall, a.speed, done, a.min_lead_s):
                done.add(w["name"])   # one attempt per recal: a failure is logged, not retried
                rc, out, cmd = create_one(w)
                lead_s = round(datetime.fromisoformat(w["start_wall"]).replace(tzinfo=timezone.utc).timestamp()
                               - now_wall, 1)
                log.write(json.dumps({"event": "create", **w, "feed_now": body["qpus"][0]["updated_at"],
                                      "wall_now": wall_iso(now_wall), "lead_wall_s": lead_s,
                                      "cmd": "scontrol " + " ".join(cmd), "rc": rc, "output": out,
                                      "simulated": True}) + "\n")
                log.flush()
                print(f"{wall_iso(now_wall)} {w['name']}: {w['start_wall']} -> {w['end_wall']} "
                      f"(lead {lead_s} s) rc={rc} {out}", flush=True)
            for _ in range(int(a.interval * 10)):
                if stop["now"]:
                    break
                time.sleep(0.1)
        log.write(json.dumps({"event": "watch_stop", "wall_now": wall_iso(time.time()), "ticks": ticks,
                              "feed_errors": errors, "attempted": len(done), "simulated": True}) + "\n")
    return 0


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
    ap.add_argument("action", choices=("create", "watch", "delete"))
    ap.add_argument("--feed", default="http://feed:8787")
    ap.add_argument("--feed-dir", default="/data/feed")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--speed", type=float, default=36.0)
    ap.add_argument("--forecast-err-min", type=float, default=0.0)
    ap.add_argument("--ondemand-per-day", type=int, default=0,
                    help="the feed's on-demand recals (never published, so never reserved)")
    ap.add_argument("--drift-rate-per-h", type=_opt_float, default=None,
                    help="the feed's drift model (default none = off); drift recals are reserved only "
                         "with --drift-announce 1, since unannounced ones are never published")
    ap.add_argument("--drift-sigma", type=float, default=0.5)
    ap.add_argument("--drift-threshold", type=float, default=0.5)
    ap.add_argument("--drift-announce", type=int, choices=(0, 1), default=0)
    ap.add_argument("--horizon-min", type=float, default=50.0, help="wall minutes ahead to cover")
    ap.add_argument("--interval", type=float, default=5.0, help="watch: wall seconds between feed reads")
    ap.add_argument("--min-lead-s", type=float, default=5.0,
                    help="a reservation starts at least this many wall s from now (as in plan())")
    ap.add_argument("--log", required=True)
    a = ap.parse_args(argv)
    return {"create": create, "watch": watch, "delete": delete}[a.action](a)


if __name__ == "__main__":
    sys.exit(main())
