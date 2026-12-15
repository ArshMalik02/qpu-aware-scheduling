"""Tests for policy/step2_checks.py (run_step2.sh's run checks). Simulated data only."""

import copy
import json
import os
import subprocess
import unittest
from pathlib import Path

import step2_checks as c

HERE = Path(__file__).resolve().parent
CFG = {"policy": "reservations-hres", "forecast_err_min": 60, "ondemand_per_day": 0, "limit_factor": 1.5,
       "limit_pad_s": 30, "feed_seed": 101, "run_min": 30, "feed_speed": 36, "slurm_version": "26.11.0"}


class ConfigTests(unittest.TestCase):
    def ok(self, cfg, **kw):
        a = dict(policy="reservations-hres", n=60, od=0, factor=1.5, pad_s=30, lead=None, seed=1, slurm="26.11.0")
        a.update(kw)
        return c.config_matches(cfg, **a)

    def test_matches(self):
        self.assertTrue(self.ok(CFG))

    def test_each_field_counts(self):
        for k, v in (("policy", "reservations"), ("forecast_err_min", 0), ("ondemand_per_day", 1),
                     ("limit_factor", 1.1), ("limit_pad_s", 10), ("feed_seed", 102), ("run_min", 20),
                     ("feed_speed", 1), ("slurm_version", "26.05.2"), ("announce_lead_min", 30)):
            self.assertFalse(self.ok({**CFG, k: v}), k)

    def test_old_runs_default_limits_and_lead(self):
        old = {k: v for k, v in CFG.items() if k not in ("limit_factor", "limit_pad_s")}
        self.assertTrue(self.ok(old))
        self.assertFalse(self.ok(old, factor=1.1, pad_s=10))

    def test_lead(self):
        self.assertTrue(self.ok({**CFG, "announce_lead_min": 30}, lead=30))
        self.assertFalse(self.ok({**CFG, "announce_lead_min": None}, lead=30))
        self.assertTrue(self.ok({**CFG, "announce_lead_min": None}))

    def test_failed_checks(self):
        self.assertIsNone(c.failed_checks({}))
        self.assertEqual(c.failed_checks({"checks": {"0": True, c.CHECK3: False}}), [c.CHECK3])
        self.assertEqual(c.failed_checks({"checks": {"0": True}}), [])


def manifest(limits=None):
    jobs = [{"idx": 0, "type": "qpu", "arrival_s": 1.0, "hold_s": 10.0, "limit_s": 45, "slurm_limit_s": 60,
             "cpus": 1, "qpu": True},
            {"idx": 1, "type": "classical", "arrival_s": 2.0, "hold_s": 100.0, "limit_s": 180, "slurm_limit_s": 180,
             "cpus": 1, "qpu": False}]
    m = {"seed": 1, "duration_min": 30, "limit_rule": "limit_s = ceil(hold_s * 1.5) + 30; ...", "jobs": jobs}
    if limits:
        m = copy.deepcopy(m)
        m["limit_rule"] = "limit_s = ceil(hold_s * 1.1) + 10; ..."
        for j, (l, sl) in zip(m["jobs"], limits):
            j["limit_s"], j["slurm_limit_s"] = l, sl
    return m


class ManifestTests(unittest.TestCase):
    def test_parts_a_c_must_be_identical(self):
        self.assertIsNone(c.manifest_problem("A", manifest(), manifest()))
        self.assertIsNotNone(c.manifest_problem("C", manifest([(21, 60), (120, 120)]), manifest()))

    def test_tight_only_limits_change(self):
        t = manifest([(21, 60), (120, 120)])
        self.assertIsNone(c.manifest_problem("B", t, manifest()))
        for k, v in (("arrival_s", 1.5), ("hold_s", 11.0), ("type", "hybrid"), ("cpus", 2), ("qpu", False)):
            bad = copy.deepcopy(t)
            bad["jobs"][0][k] = v
            self.assertIn(k, c.manifest_problem("B", bad, manifest()))
        bad = copy.deepcopy(t)
        bad["seed"] = 2
        self.assertIsNotNone(c.manifest_problem("B", bad, manifest()))
        self.assertIsNotNone(c.manifest_problem("B", manifest([(9, 60), (120, 120)]), manifest()))  # limit <= hold

    def test_tight_byte_identical_across_policies(self):
        t = manifest([(21, 60), (120, 120)])
        raw = json.dumps(t).encode()
        self.assertIsNone(c.manifest_problem("B", t, manifest(), [("x/reservations", raw)], raw))
        self.assertIn("x/predictive", c.manifest_problem("B", t, manifest(), [("x/predictive", raw + b" ")], raw))


class RunnerPlanTests(unittest.TestCase):
    """run_step2.sh DRY_RUN=1: item -> parameters and destination, nothing run."""

    def plan(self, items):
        env = {**os.environ, "DRY_RUN": "1", "ITEMS": items}
        r = subprocess.run(["bash", str(HERE / "run_step2.sh")], env=env, capture_output=True, text=True)
        return r.returncode, r.stdout.splitlines()

    def test_items(self):
        rc, out = self.plan("A:E2:reservations-hres:4 B:E1:predictive:2 C:L120:reservations-hres:3")
        self.assertEqual(rc, 0)
        self.assertIn("plan A:E2:reservations-hres:4 N=0 OD=1 F=1.5 P=30 LEAD=- -> "
                      "results/forecast_err_26.11/E2/reservations-hres/seed4", out[0])
        self.assertIn("plan B:E1:predictive:2 N=60 OD=0 F=1.1 P=10 LEAD=- -> "
                      "results/step2/timelimit/tight/E1/predictive/seed2", out[1])
        self.assertIn("plan C:L120:reservations-hres:3 N=0 OD=1 F=1.5 P=30 LEAD=120 -> "
                      "results/step2/lead/L120/reservations-hres/seed3", out[2])

    def test_default_list_is_75_runs_tier1_first(self):
        rc, out = self.plan("")
        plans = [l.split()[1] for l in out if l.startswith("plan ")]
        self.assertEqual(len(plans), 75)
        parts = [p.split(":")[0] for p in plans]
        self.assertEqual(parts, ["A"] * 20 + ["B"] * 25 + ["C"] * 30)

    def test_bad_items_fail(self):
        rc, out = self.plan("A:E9:x:1 C:Lx:y:1")
        self.assertEqual(rc, 1)
        self.assertEqual(sum("bad item" in l for l in out), 2)


if __name__ == "__main__":
    unittest.main()
