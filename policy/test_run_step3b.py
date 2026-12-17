"""Tests for run_step3b.sh's plan (step 3 drift arms on seeds 6-10). DRY_RUN only; simulated."""

import os
import subprocess
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


class RunnerPlanTests(unittest.TestCase):
    """run_step3b.sh DRY_RUN=1: item -> parameters and destination, nothing run."""

    def plan(self, items):
        env = {**os.environ, "DRY_RUN": "1", "ITEMS": items}
        r = subprocess.run(["bash", str(HERE / "run_step3b.sh")], env=env, capture_output=True, text=True)
        return r.returncode, r.stdout.splitlines()

    def test_items_use_the_step3_parameters(self):
        rc, out = self.plan("A1-pp-hidden:6 A2-pp-drift:10")
        self.assertEqual(rc, 0)
        self.assertIn("plan A1-pp-hidden:6 POLICY=predictive-pinned R=0.07 S=0.5 T=0.5 PUBLISH=0 ANNOUNCE=0 "
                      "R0=- FEED_SEED=106 -> results/step3/A1-pp-hidden/seed6", out[0])
        self.assertIn("plan A2-pp-drift:10 POLICY=predictive-pinned-drift R=0.07 S=0.5 T=0.5 PUBLISH=1 ANNOUNCE=0 "
                      "R0=0.07 FEED_SEED=110 -> results/step3/A2-pp-drift/seed10", out[1])

    def test_default_list_is_10_runs_interleaved(self):
        rc, out = self.plan("")
        plans = [l.split()[1] for l in out if l.startswith("plan ")]
        self.assertEqual(plans, [f"{a}:{s}" for s in range(6, 11) for a in ("A1-pp-hidden", "A2-pp-drift")])

    def test_only_a1_a2_and_seeds_6_to_10(self):
        # step 3's seeds 1-5 and the A3/B1 arms are refused, so no step 3 run directory is touched
        rc, out = self.plan("A1-pp-hidden:5 A2-pp-drift:11 A3-rh-hidden:6 B1-pp-announced:7 Z9:6 A1-pp-hidden:")
        self.assertEqual(rc, 1)
        self.assertEqual(sum("bad item" in l for l in out), 6)
        self.assertFalse([l for l in out if l.startswith("plan ")])

    def test_step3_parameters_unchanged(self):
        src = (HERE / "run_step3b.sh").read_text()
        ref = (HERE / "run_step3.sh").read_text()
        for line in ("R=0.07 ", "S=0.5 ", "T=0.5 ", "R0=0.07 "):
            self.assertIn("\n" + line, src)
            self.assertIn("\n" + line, ref)


if __name__ == "__main__":
    unittest.main()
