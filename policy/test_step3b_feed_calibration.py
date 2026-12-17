"""Tests for step3b_feed_calibration.py (feed-only; simulated; drift parameters are assumptions)."""

import unittest

import predictive
import step3b_feed_calibration as cal


class SeedParseTests(unittest.TestCase):
    def test_parse_seeds(self):
        self.assertEqual(cal.parse_seeds("101-103"), [101, 102, 103])
        self.assertEqual(cal.parse_seeds("101,106-107"), [101, 106, 107])


class CalibrationTests(unittest.TestCase):
    """The feed-only counts step 3b relies on (from the feed's own functions)."""

    @classmethod
    def setUpClass(cls):
        cls.rs = cal.rows(cal.parse_seeds("101-110"), days=1, run_h=20, list_h=24)

    def per_seed(self, s):
        return sum(r["drift_in_run"] for r in self.rs if r["seed"] == s)

    def lst(self, s, q):
        return next(r["drift_list"] for r in self.rs if r["seed"] == s and r["qpu"] == q)

    def test_in_run_counts(self):
        self.assertEqual([self.per_seed(s) for s in range(106, 111)], [2, 3, 1, 4, 0])
        self.assertEqual([self.per_seed(s) for s in range(101, 106)], [4, 0, 0, 1, 2])   # step 3's file
        self.assertEqual(sum(self.per_seed(s) > 0 for s in range(101, 111)), 7)
        self.assertEqual(sum(self.per_seed(s) for s in range(101, 111)), 17)

    def test_windows_near_the_run(self):
        self.assertEqual(self.lst(106, "qpu1"), [(-0.09, 0.58)])        # started before the epoch, overlaps the run start
        self.assertEqual(self.lst(110, "qpu0"), [(21.22, 21.89)])       # just after the first 20 feed h
        self.assertEqual(self.lst(110, "qpu1"), [])

    def test_report_totals(self):
        text = "\n".join(cal.report(self.rs, list(range(101, 111)), 1, 20, 24))
        self.assertIn("seeds with a drift recal in the first 20 feed h: 7 of 10; 17 in total", text)
        self.assertIn("simulated", text)
        self.assertIn("assumptions", text)


class GateMarginTests(unittest.TestCase):
    def test_longest_job_fits_after_a_reset(self):
        lim, poll = 420 * 36, 10 * 36                                    # feed s: 4.2 h and 0.1 h
        self.assertTrue(predictive.drift_fits({"error_ratio": 1.0, "trigger_ratio": 1.5}, lim, poll, 0.07))
        self.assertAlmostEqual(1.5 - (1.0 + 0.07 * (lim + poll) / 3600), 0.199, places=6)
        # the rule holds it only from a reading of 1.199
        self.assertTrue(predictive.drift_fits({"error_ratio": 1.1989, "trigger_ratio": 1.5}, lim, poll, 0.07))
        self.assertFalse(predictive.drift_fits({"error_ratio": 1.199, "trigger_ratio": 1.5}, lim, poll, 0.07))

    def test_longest_job_fits_at_the_highest_noisy_reading(self):
        g = cal.gate_margin(cal.parse_seeds("101-110"), days=10)
        self.assertTrue(g["fits_at_1"])
        self.assertEqual(g["margin_at_1"], 0.199)
        self.assertGreater(g["n_readings"], 500)
        self.assertLess(g["max_truth"], 1.001)                           # sampled right after a reset
        self.assertTrue(g["fits_at_max_reading"])
        self.assertGreater(g["margin_at_max_reading"], 0)
        self.assertEqual(g["reading_limit"], 1.199)
        self.assertGreater(g["reading_limit"], 1 + 5 * g["noise_sd"])    # 5 noise sd of headroom


if __name__ == "__main__":
    unittest.main()
