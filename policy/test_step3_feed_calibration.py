"""Tests for step3_feed_calibration.py (feed-only; simulated)."""

import unittest
from datetime import datetime, timedelta, timezone

import step3_feed_calibration as cal


class W:
    def __init__(self, s, e):
        self.start, self.end = s, e


class CalibrationTests(unittest.TestCase):
    def test_paused_clips_to_span(self):
        t0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
        ws = [W(t0 - timedelta(minutes=10), t0 + timedelta(minutes=30)), W(t0 + timedelta(hours=2), t0 + timedelta(hours=3))]
        self.assertEqual(cal.paused(ws, t0, t0 + timedelta(hours=1)), 30 * 60)

    def test_rows_are_sane(self):
        rs = cal.rows(0.07, 5, 20)
        self.assertEqual(len(rs), 10)
        for r in rs:
            self.assertGreaterEqual(r["paused"], r["paused_announced"])
            self.assertTrue(0 < r["paused"] < 1 and 0 < r["paused_in_run"] < 1)
            self.assertGreaterEqual(r["ratio_at_epoch"], 1.0)
        # a faster drift rate gives more drift recals
        fast = cal.rows(0.3, 5, 20)
        self.assertGreater(sum(r["drift_per_day"] for r in fast), sum(r["drift_per_day"] for r in rs))


if __name__ == "__main__":
    unittest.main()
