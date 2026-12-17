"""Tests for policy/step3_checks.py and run_step3.sh's plan (calibration drift). Simulated data only."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import step3_checks as c

HERE = Path(__file__).resolve().parent
BASE = {"policy": "predictive-pinned", "forecast_err_min": 0, "ondemand_per_day": 0, "limit_factor": 1.5,
        "limit_pad_s": 30, "announce_lead_min": None, "feed_seed": 101, "run_min": 30, "feed_speed": 36,
        "slurm_version": "26.11.0"}
DRIFT = {**BASE, "drift_rate_per_h": 0.07, "drift_sigma": 0.5, "drift_threshold": 0.5, "drift_publish": 0,
         "drift_announce": 0, "drift_gate": False, "drift_rate_nominal": None}


def ok(cfg, **kw):
    a = dict(policy="predictive-pinned", rate=0.07, sigma=0.5, threshold=0.5, publish=0, announce=0, r0=None,
             seed=1, slurm="26.11.0")
    a.update(kw)
    return c.config_matches(cfg, **a)


class ConfigTests(unittest.TestCase):
    def test_matches(self):
        self.assertTrue(ok(DRIFT))

    def test_each_drift_field_counts(self):
        for k, v in (("drift_rate_per_h", 0.1), ("drift_rate_per_h", None), ("drift_sigma", 0.3),
                     ("drift_threshold", 0.4), ("drift_publish", 1), ("drift_announce", 1),
                     ("drift_rate_nominal", 0.07), ("drift_gate", True)):
            self.assertFalse(ok({**DRIFT, k: v}), (k, v))

    def test_step2_fields_count(self):
        for k, v in (("policy", "predictive"), ("forecast_err_min", 60), ("ondemand_per_day", 1),
                     ("limit_factor", 1.1), ("announce_lead_min", 30), ("feed_seed", 102), ("run_min", 4),
                     ("feed_speed", 1), ("slurm_version", "26.05.2")):
            self.assertFalse(ok({**DRIFT, k: v}), k)

    def test_gate_item(self):
        g = {**DRIFT, "policy": "predictive-pinned-drift", "drift_publish": 1, "drift_gate": True,
             "drift_rate_nominal": 0.07}
        self.assertTrue(ok(g, policy="predictive-pinned-drift", publish=1, r0=0.07))
        self.assertFalse(ok(g, policy="predictive-pinned-drift", publish=1, r0=0.05))
        self.assertFalse(ok({**g, "drift_gate": False}, policy="predictive-pinned-drift", publish=1, r0=0.07))

    def test_missing_drift_fields_mean_off(self):
        self.assertTrue(ok(BASE, rate=None))          # e.g. an E0 reference run
        self.assertFalse(ok(BASE))                     # a drift item never matches a drift-off run

    def test_reuses_step2(self):
        self.assertEqual(c.CHECK3, "3_classical_running_on_qpu_out_node")
        self.assertEqual(c.failed_checks({"checks": {"0": True, c.CHECK3: False}}), [c.CHECK3])


class CliTests(unittest.TestCase):
    def run_dir(self, t, cfg, checks):
        d = Path(t) / "run"
        d.mkdir()
        (d / "run_config.json").write_text(json.dumps(cfg))
        (d / "summary.json").write_text(json.dumps({"checks": checks}))
        return d

    def test_match_modes(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.run_dir(t, DRIFT, {"0": True, c.CHECK3: False})
            args = ["match", str(d), "predictive-pinned", "0.07", "0.5", "0.5", "0", "0", "-", "1"]
            self.assertEqual(c.main(args + ["checks", "26.11.0"]), 1)
            self.assertEqual(c.main(args + ["check3", "26.11.0"]), 0)
            self.assertEqual(c.main(args + ["config", "26.11.0"]), 0)
            self.assertEqual(c.main(args[:3] + ["-"] + args[4:] + ["config", "26.11.0"]), 1)   # drift off item

    def test_manifest_byte_identical(self):
        root = HERE.parent / "results"
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            (d / "manifest.json").write_bytes((root / "static" / "seed1" / "manifest.json").read_bytes())
            self.assertTrue(c.manifest_ok(d, 1, root))
            self.assertFalse(c.manifest_ok(d, 2, root))
            (d / "manifest.json").write_bytes((root / "static" / "seed1" / "manifest.json").read_bytes() + b" ")
            self.assertFalse(c.manifest_ok(d, 1, root))


class RunnerPlanTests(unittest.TestCase):
    """run_step3.sh DRY_RUN=1: item -> parameters and destination, nothing run."""

    def plan(self, items):
        env = {**os.environ, "DRY_RUN": "1", "ITEMS": items}
        r = subprocess.run(["bash", str(HERE / "run_step3.sh")], env=env, capture_output=True, text=True)
        return r.returncode, r.stdout.splitlines()

    def test_items(self):
        rc, out = self.plan("A2-pp-drift:3 B1-pp-announced:5")
        self.assertEqual(rc, 0)
        self.assertIn("plan A2-pp-drift:3 POLICY=predictive-pinned-drift R=0.07 S=0.5 T=0.5 PUBLISH=1 ANNOUNCE=0 "
                      "R0=0.07 -> results/step3/A2-pp-drift/seed3", out[0])
        self.assertIn("plan B1-pp-announced:5 POLICY=predictive-pinned R=0.07 S=0.5 T=0.5 PUBLISH=0 ANNOUNCE=1 "
                      "R0=- -> results/step3/B1-pp-announced/seed5", out[1])

    def test_default_list_is_20_runs_in_order(self):
        rc, out = self.plan("")
        plans = [l.split()[1] for l in out if l.startswith("plan ")]
        self.assertEqual(len(plans), 20)
        self.assertEqual(plans[:4], ["A1-pp-hidden:1", "A2-pp-drift:1", "A1-pp-hidden:2", "A2-pp-drift:2"])
        arms = [p.split(":")[0] for p in plans]
        self.assertEqual(arms[10:], ["A3-rh-hidden"] * 5 + ["B1-pp-announced"] * 5)
        self.assertTrue(all("A3-rh-hidden" in l and "reservations-hres" in l for l in out if "A3-rh" in l))

    def test_bad_items_fail(self):
        rc, out = self.plan("Z9:1 A1-pp-hidden:")
        self.assertEqual(rc, 1)
        self.assertEqual(sum("bad item" in l for l in out), 2)


if __name__ == "__main__":
    unittest.main()
