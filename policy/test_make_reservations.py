"""Tests for the reservation planner (pure). Run: python3 -m unittest -v (from policy/)."""

import unittest
from datetime import datetime, timezone

import make_reservations as mr

T0 = datetime(2026, 11, 1, 4, 0, tzinfo=timezone.utc)   # feed "now"
W0 = 1_800_000_000.0                                      # wall "now" (epoch s)


def recal(qpu, start, end, pub=None):
    return {"qpu": qpu, "kind": "quick", "true_start": start, "true_end": end, "published_start": pub or start}


class PlanTests(unittest.TestCase):
    def test_maps_feed_time_to_wall_at_speed(self):
        # recal at feed 06:00 (+120 feed min = +200 wall s at 36x), 40 feed min long (66.7 wall s)
        w = mr.plan([recal("qpu0", "2026-11-01T06:00:00Z", "2026-11-01T06:40:00Z")], T0, W0, 36)
        self.assertEqual(len(w), 1)
        self.assertEqual(w[0]["start_wall"], mr.wall_iso(W0 + 200))
        self.assertEqual(w[0]["end_wall"], mr.wall_iso(W0 + 200 + 2400 / 36))
        self.assertEqual(w[0]["license"], "qpu0")
        self.assertTrue(w[0]["name"].startswith("recal_qpu0_"))

    def test_uses_published_start(self):
        # published 10 feed min later than the true start: the window follows the published start
        w = mr.plan([recal("qpu1", "2026-11-01T06:00:00Z", "2026-11-01T06:40:00Z", "2026-11-01T06:10:00Z")], T0, W0, 36)
        self.assertEqual(w[0]["start_wall"], mr.wall_iso(W0 + 7200 / 36 + 600 / 36))

    def test_drops_past_and_clips_running(self):
        past = recal("qpu0", "2026-11-01T02:00:00Z", "2026-11-01T02:40:00Z")       # over
        running = recal("qpu1", "2026-11-01T03:50:00Z", "2026-11-01T04:30:00Z")    # in progress
        w = mr.plan([past, running], T0, W0, 36)
        self.assertEqual([x["qpu"] for x in w], ["qpu1"])
        self.assertEqual(w[0]["start_wall"], mr.wall_iso(W0 + 5))
        self.assertEqual(w[0]["end_wall"], mr.wall_iso(W0 + 1800 / 36))

    def test_skips_unannounced_ondemand(self):
        od = {"qpu": "qpu0", "kind": "ondemand", "true_start": "2026-11-01T05:00:00Z",
              "true_end": "2026-11-01T05:40:00Z", "published_start": None, "offset_s": None, "announced": False}
        ann = dict(recal("qpu1", "2026-11-01T06:00:00Z", "2026-11-01T06:40:00Z"), announced=True)
        w = mr.plan([od, ann], T0, W0, 36)
        self.assertEqual([(x["qpu"], x["kind"]) for x in w], [("qpu1", "quick")])

    def test_feed_log_with_ondemand_reserves_only_published(self):
        import sys
        from datetime import timedelta
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "feed"))
        import calibration_feed as f
        cfg = f.FeedConfig(seed=101, ondemand_per_day=1)
        log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=2), mark_announced=True)
        self.assertTrue(any(r["kind"] == "ondemand" for r in log))
        w = mr.plan(log, cfg.epoch, W0, 36)
        self.assertEqual(len(w), sum(r["announced"] for r in log))
        self.assertNotIn("ondemand", {x["kind"] for x in w})


def body(*qpus, now="2026-11-01T04:00:00Z"):
    """A feed /qpus response: (id, next_recal or None) per QPU."""
    return {"qpus": [{"id": q, "updated_at": now, "next_recal": nr} for q, nr in qpus]}


def nr(start, minutes=40, kind="quick"):
    return {"start": start, "kind": kind, "duration_min": minutes}


class WatchTests(unittest.TestCase):
    """make_reservations.py watch (feed --announce-lead-min): reserve each announced next_recal once."""

    def test_announced_recals_skips_null(self):
        r = mr.announced_recals(body(("qpu0", None), ("qpu1", nr("2026-11-01T04:30:00Z", 100, "full"))))
        self.assertEqual(r, [{"qpu": "qpu1", "kind": "full", "published_start": "2026-11-01T04:30:00Z",
                              "true_start": "2026-11-01T04:30:00Z", "true_end": "2026-11-01T06:10:00Z"}])
        self.assertEqual(mr.announced_recals(body(("qpu0", None), ("qpu1", None))), [])
        self.assertEqual(mr.announced_recals(body(("qpu9", nr("2026-11-01T04:30:00Z")))), [])  # not a known QPU

    def test_tick_reserves_once_at_the_published_window(self):
        b = body(("qpu0", nr("2026-11-01T04:30:00Z")), ("qpu1", None))
        w = mr.watch_tick(b, W0, 36, set())
        self.assertEqual(len(w), 1)
        self.assertEqual(w[0]["start_wall"], mr.wall_iso(W0 + 1800 / 36))   # 30 feed min ahead = 50 wall s
        self.assertEqual(w[0]["end_wall"], mr.wall_iso(W0 + 1800 / 36 + 2400 / 36))
        self.assertEqual(mr.watch_tick(b, W0 + 5, 36, {w[0]["name"]}), [])   # already reserved (or attempted)

    def test_tick_ignores_started_recals(self):
        # the recal started 1 feed min ago (still next_recal is never shown then, but be safe)
        b = body(("qpu0", nr("2026-11-01T03:59:00Z")))
        self.assertEqual(mr.watch_tick(b, W0, 36, set()), [])

    def test_tick_nothing_announced(self):
        self.assertEqual(mr.watch_tick(body(("qpu0", None), ("qpu1", None)), W0, 36, set()), [])

    def test_feed_end_to_end(self):
        """Against the real feed model: with L = 30, each announced recal is reserved exactly once,
        between 30 feed min and one tick before its start."""
        import sys
        from datetime import timedelta
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "feed"))
        import calibration_feed as f
        cfg = f.FeedConfig(seed=101, ondemand_per_day=1, announce_lead_min=30)
        done, made = set(), []
        t = cfg.epoch
        while t < cfg.epoch + timedelta(hours=18):        # one 30-min run at 36x
            b = {"qpus": [f.qpu_state(cfg, q, t) for q in f.qpu_ids(cfg)]}
            wall = W0 + (t - cfg.epoch).total_seconds() / 36
            for w in mr.watch_tick(b, wall, 36, done):
                done.add(w["name"])
                made.append((w, t))
            t += timedelta(seconds=5 * 36)                 # a 5 wall s tick
        log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(hours=19))
        # every recal announced (true start - 30 min) before the end, and starting more than
        # one tick after the epoch
        want = [r for r in log if r["announced"] and f.parse_time(r["true_start"]) > cfg.epoch + timedelta(minutes=3)
                and f.parse_time(r["announce_time"]) < cfg.epoch + timedelta(hours=18)]
        self.assertEqual(sorted(w["published_start"] for w, _ in made), sorted(r["published_start"] for r in want))
        for w, seen in made:
            lead = (f.parse_time(w["published_start"]) - seen).total_seconds() / 60
            self.assertTrue(27 <= lead <= 30, lead)      # first seen within one 3-feed-min tick of L
        self.assertFalse(any(r["kind"] == "ondemand" for r in (w for w, _ in made)))


class DriftCreateTests(unittest.TestCase):
    """create's FeedConfig with the feed's drift model (simulated)."""

    def setUp(self):
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "feed"))
        import calibration_feed as f
        self.f = f

    def _parse(self, extra):
        from unittest import mock
        seen = {}
        with mock.patch.object(mr, "create", side_effect=lambda a: seen.setdefault("a", a) and 0):
            mr.main(["create", "--seed", "101", "--log", "/dev/null"] + extra)
        return seen["a"]

    def plan_for(self, a):
        from datetime import timedelta
        cfg = mr.feed_config(self.f, a)
        log = self.f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=3), mark_announced=True)
        return mr.plan(log, cfg.epoch, W0, 36), log

    def test_off_is_the_old_config(self):
        a = self._parse([])
        self.assertEqual(mr.feed_config(self.f, a), self.f.FeedConfig(seed=101, speed=36.0))
        self.assertEqual(mr.drift_fields(a), {})
        self.assertIsNone(self._parse(["--drift-rate-per-h", "none"]).drift_rate_per_h)

    def test_unannounced_drift_reserves_the_same_windows(self):
        off, _ = self.plan_for(self._parse([]))
        on, log = self.plan_for(self._parse(["--drift-rate-per-h", "0.07"]))
        self.assertTrue(any(r["kind"] == "drift" for r in log))
        self.assertEqual(on, off)

    def test_announced_drift_is_reserved(self):
        off, _ = self.plan_for(self._parse([]))
        a = self._parse(["--drift-rate-per-h", "0.07", "--drift-announce", "1"])
        on, log = self.plan_for(a)
        n_drift = sum(r["kind"] == "drift" for r in log)
        self.assertGreater(n_drift, 0)
        self.assertEqual(len(on), len(off) + n_drift)
        self.assertEqual(mr.drift_fields(a)["drift_announce"], 1)


if __name__ == "__main__":
    unittest.main()
