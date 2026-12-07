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


if __name__ == "__main__":
    unittest.main()
