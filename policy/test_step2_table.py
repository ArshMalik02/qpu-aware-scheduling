"""Tests for step2_table.py (simulated). Run: python3 -m unittest -v (from policy/)."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import step2_table as st
from test_pinned_forecast_table import rec, run_dir

REPO = Path(__file__).resolve().parent.parent


def with_queue(d: Path, feed_times):
    (d / "queue.log").write_text("".join(json.dumps({"wall": f"2026-12-01T10:0{i}:00Z", "feed_time": t}) + "\n"
                                         for i, t in enumerate(feed_times)))


class LeadTests(unittest.TestCase):
    FC = [rec("qpu0", "quick", "2026-11-01T06:10:00Z", "2026-11-01T06:50:00Z", 0),
          rec("qpu1", "full", "2026-11-01T07:00:00Z", "2026-11-01T08:40:00Z", 0),
          rec("qpu1", "ondemand", "2026-11-01T06:20:00Z", "2026-11-01T07:00:00Z", None, announced=False),
          rec("qpu0", "quick", "2026-11-01T12:00:00Z", "2026-11-01T12:40:00Z", 0)]   # after the run

    def test_known_in_advance(self):
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), self.FC)
            with_queue(d, ["2026-11-01T06:00:00Z", "2026-11-01T09:00:00Z"])
            self.assertEqual(len(st.recals_in_run(d)), 3)
            self.assertEqual(st.known_in_advance(d), 2)            # no reservations: every announced one
            (d / "reservations.log").write_text("".join(json.dumps(e) + "\n" for e in [
                {"event": "watch_start"},
                {"event": "create", "qpu": "qpu0", "published_start": "2026-11-01T06:10:00Z", "rc": 0},
                {"event": "create", "qpu": "qpu1", "published_start": "2026-11-01T07:00:00Z", "rc": 1}]))
            self.assertEqual(st.known_in_advance(d), 1)            # the failed create doesn't count

    def test_cadence(self):
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), self.FC)
            with_queue(d, ["2026-11-01T06:00:00Z", "2026-11-01T10:00:00Z"])
            c = st.cadence(d)
            # 3 recals start in the 4 h span over 2 QPUs; paused 40 + 100 + 40 = 180 min of 480 QPU-min
            self.assertEqual(c, {"span_h": 4.0, "recals_per_qpu": 1.5, "ondemand_per_qpu": 0.5, "paused_frac": 0.375})

    def test_labels(self):
        self.assertEqual(st.Block.label("reservations@tight"), "reservations, TIGHT")
        self.assertEqual(st.Block.label("predictive-pinned@L30"), "predictive-pinned, L=30")
        self.assertEqual(st.Block.label("reservations-hres@Linf"), "reservations-hres, L=∞ (E2)")
        self.assertEqual(st.Block.label("reactive"), "reactive")


class ManifestRuleTests(unittest.TestCase):
    """Block B accepts a TIGHT manifest that differs only in the limits, and flags anything else."""

    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.res = Path(self.t.name)
        shutil.copytree(REPO / "results" / "static" / "seed1", self.res / "static" / "seed1")

    def tearDown(self):
        self.t.cleanup()

    def tight_run(self, policy, mutate=None):
        m = json.loads((self.res / "static" / "seed1" / "manifest.json").read_text())
        m["limit_rule"] = "limit_s = ceil(hold_s * 1.1) + 10; Slurm rounds up to whole minutes"
        for j in m["jobs"]:
            j["limit_s"] = -(-round(j["hold_s"] * 1.1, 6) // 1) + 10
            j["slurm_limit_s"] = -(-j["limit_s"] // 60) * 60
            j["limit_s"], j["slurm_limit_s"] = int(j["limit_s"]), int(j["slurm_limit_s"])
        if mutate:
            mutate(m)
        d = self.res / "step2" / "timelimit" / "tight" / "E1" / policy / "seed1"
        d.mkdir(parents=True)
        (d / "manifest.json").write_text(json.dumps(m, indent=2, sort_keys=True) + "\n")
        (d / "summary.json").write_text(json.dumps({"checks": {"0_all_jobs_completed": True}}))
        (d / "run_config.json").write_text(json.dumps({"slurm_version": "26.11.0"}))
        return d

    def block(self):
        return st.Block(self.res, ("reservations@tight", "predictive@tight"),
                        lambda k, s: st.b_dir(self.res, k, s) if s == 1 else None, "B", part="B")

    def test_tight_ok(self):
        self.tight_run("reservations")
        self.tight_run("predictive")
        self.assertEqual(self.block().bad, [])

    def test_changed_hold_is_flagged(self):
        self.tight_run("reservations")
        d = self.tight_run("predictive", lambda m: m["jobs"][0].update(hold_s=m["jobs"][0]["hold_s"] + 1))
        self.assertIn(str(d), self.block().bad)


if __name__ == "__main__":
    unittest.main()
