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


if __name__ == "__main__":
    unittest.main()
