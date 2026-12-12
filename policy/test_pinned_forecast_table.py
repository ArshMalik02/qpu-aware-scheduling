"""Tests for pinned_forecast_table.py (simulated). Run: python3 -m unittest -v (from policy/)."""

import json
import tempfile
import unittest
from pathlib import Path

import pinned_forecast_table as pt
import week5_table as w5


def run_dir(root: Path, forecast: list[dict]) -> Path:
    """A minimal run: 36x feed, wall 10:00:00 = feed 2026-11-01T06:00:00, two QPU jobs."""
    d = root / "run"
    d.mkdir()
    (d / "summary.json").write_text("{}")
    (d / "run_config.json").write_text(json.dumps({"policy": "predictive-pinned", "feed_seed": 101,
                                                   "feed_speed": 36, "map": "qpu0=c1,qpu1=c2"}))
    (d / "queue.log").write_text(json.dumps({"wall": "2026-12-01T10:00:00Z",
                                             "feed_time": "2026-11-01T06:00:00Z"}) + "\n")
    # job 1 on c1: wall 10:00:00-10:02:00 = feed 06:00-07:12; job 2 on c2: feed 06:00-06:36
    (d / "jobs.csv").write_text(
        "job_id,name,type,node,submit,start,end\n"
        "1,qpu-000,qpu,c1,2026-12-01T10:00:00,2026-12-01T10:00:00,2026-12-01T10:02:00\n"
        "2,hybrid-001,hybrid,c2,2026-12-01T10:00:00,2026-12-01T10:00:00,2026-12-01T10:01:00\n"
        "3,classical-002,classical,c1,2026-12-01T10:00:00,2026-12-01T10:00:00,2026-12-01T10:05:00\n")
    (d / "forecast.log").write_text("".join(json.dumps(r) + "\n" for r in forecast))
    return d


def rec(qpu, kind, start, end, offset_s, announced=True):
    return {"qpu": qpu, "kind": kind, "true_start": start, "true_end": end, "offset_s": offset_s,
            "published_start": None if not announced else start, "announced": announced}


class SplitTests(unittest.TestCase):
    def test_split_by_recal_type_adds_up_to_true_overlap(self):
        fc = [
            rec("qpu0", "ondemand", "2026-11-01T06:10:00Z", "2026-11-01T06:50:00Z", None, announced=False),  # 40 min
            rec("qpu0", "quick", "2026-11-01T07:00:00Z", "2026-11-01T07:40:00Z", 300),    # early: 12 min
            rec("qpu1", "quick", "2026-11-01T06:30:00Z", "2026-11-01T07:10:00Z", -120),   # late: 6 min
            rec("qpu1", "full", "2026-11-01T09:00:00Z", "2026-11-01T10:40:00Z", 0),       # after the job
        ]
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), fc)
            sp = pt.true_overlap_split(d)
            self.assertEqual(sp, {"ondemand": 40.0, "early": 12.0, "late": 6.0, "exact": 0.0})
            self.assertEqual(round(sum(sp.values()), 1), w5.true_overlap_feed_min(d))

    def test_log_without_announced_field_counts_as_announced(self):
        fc = [{"qpu": "qpu0", "kind": "quick", "true_start": "2026-11-01T06:10:00Z",
               "true_end": "2026-11-01T06:50:00Z", "offset_s": 0, "published_start": "2026-11-01T06:10:00Z"}]
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(pt.true_overlap_split(run_dir(Path(t), fc))["exact"], 40.0)

    def test_e0_pinned_is_the_table1_run(self):
        with tempfile.TemporaryDirectory() as t:
            res = Path(t)
            for p in ("pinned_predictive/seed1", "forecast_err_26.11/E2/predictive-pinned/seed1"):
                (res / p).mkdir(parents=True)
                (res / p / "summary.json").write_text("{}")
            self.assertEqual(pt.t2_dir(res, "E0", "predictive-pinned", 1), res / "pinned_predictive/seed1")
            self.assertEqual(pt.t2_dir(res, "E2", "predictive-pinned", 1),
                             res / "forecast_err_26.11/E2/predictive-pinned/seed1")
            self.assertIsNone(pt.t2_dir(res, "E1", "predictive-pinned", 1))
            self.assertEqual(pt.t1_dir(res, "predictive-pinned", 1), res / "pinned_predictive/seed1")

    def test_run_failing_a_check_is_marked_and_listed(self):
        with tempfile.TemporaryDirectory() as t:
            res = Path(t)
            for s in pt.SEEDS:
                (res / "static" / f"seed{s}").mkdir(parents=True)
                (res / "static" / f"seed{s}" / "manifest.json").write_text("[]")
                for p in ("reservations", "predictive"):
                    d = res / "forecast_err_26.11/E1" / p / f"seed{s}"
                    d.mkdir(parents=True)
                    (d / "manifest.json").write_text("[]")
                    ok = not (p == "predictive" and s == 2)
                    (d / "summary.json").write_text(json.dumps(
                        {"checks": {"0_all_jobs_completed": True, "3_classical_running_on_qpu_out_node": ok}}))
            b = pt.Block(res, ["reservations", "predictive"], lambda p, s: pt.t2_dir(res, "E1", p, s), "2_E1")
            self.assertEqual(b.failed, {("predictive", 2): ["3_classical_running_on_qpu_out_node"]})
            b.version = lambda p, s: "26.11.0"
            self.assertTrue(b.cell("predictive", 2, lambda S: 0).endswith("‡"))
            self.assertFalse(b.cell("predictive", 1, lambda S: 0).endswith("‡"))
            self.assertEqual(len(b.failed_notes("E1")), 1)
            self.assertIn("predictive seed 2", b.failed_notes("E1")[0])

    def test_scenarios_match_the_runner(self):
        src = (Path(__file__).resolve().parent / "run_pinned_fe.sh").read_text()
        for e, (n, od, _) in pt.SCENARIOS.items():
            self.assertIn(f'{e}) echo "{n} {od}"', src.replace("A|E0", "E0"))


if __name__ == "__main__":
    unittest.main()
