"""Tests for step3b_table.py (Step 3 drift arms on seeds 6-10; simulated). Run: python3 -m unittest -v (from policy/)."""

import json
import tempfile
import unittest
from pathlib import Path

import step3_table as st
import step3b_table as sb
from test_pinned_forecast_table import run_dir
from test_step3_table import FC

REPO = Path(__file__).resolve().parent.parent


class DriftOverlapJobsTests(unittest.TestCase):
    def test_jobs_match_overlap_by_source(self):
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), FC)
            jobs = sb.drift_overlap_jobs(d)
            # qpu-000 (qpu0, feed 06:00-07:12) x drift 06:10-06:50 = 40; hybrid-001 (qpu1, 06:00-06:36)
            # x drift 06:30-07:10 = 6; the quick/full recals don't count
            self.assertEqual([(x["name"], x["qpu"], x["overlap_feed_min"]) for x in jobs],
                             [("qpu-000", "qpu0", 40.0), ("hybrid-001", "qpu1", 6.0)])
            self.assertEqual(sum(x["overlap_feed_min"] for x in jobs), st.overlap_by_source(d)["drift"])


class NotRunTests(unittest.TestCase):
    def test_queue_state_has_no_pipe(self):
        self.assertEqual(sb.queue_state("9216|qpu-045|PENDING|JobHeldUser|gres/qpu:1|"), "PENDING (JobHeldUser)")
        self.assertEqual(sb.queue_state("9216|qpu-045|PENDING|ReqNodeNotAvail, May be reserved|gres/qpu:1|"),
                         "PENDING (ReqNodeNotAvail, May be reserved)")
        self.assertEqual(sb.queue_state("9|x|RUNNING||"), "RUNNING")
        for e in ("9216|qpu-045|PENDING|JobHeldUser|gres/qpu:1|", "9|x|RUNNING||"):
            self.assertNotIn("|", sb.queue_state(e))

    def test_submitted_job_missing_from_sacct(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            (d / "run_config.json").write_text(json.dumps({"feed_speed": 36}))
            (d / "submitted.log").write_text("".join(json.dumps(x) + "\n" for x in [
                {"idx": 0, "type": "qpu", "job_id": "1"}, {"idx": 1, "type": "hybrid", "job_id": "2"}]))
            (d / "sacct.txt").write_text("JobID|JobName|State\n1|qpu-000|COMPLETED\n")
            (d / "queue.log").write_text("".join(json.dumps({"wall": w, "queue": q}) + "\n" for w, q in [
                ("2026-12-01T10:00:00Z", ["2|hybrid-001|PENDING|JobHeldUser|gres/qpu:1|"]),
                ("2026-12-01T10:01:40Z", ["2|hybrid-001|PENDING|JobHeldUser|gres/qpu:1|"]),
                ("2026-12-01T10:01:50Z", [])]))
            self.assertEqual(sb.not_run(d), [{"job": "2", "name": "hybrid-001", "type": "hybrid",
                                              "last_state": "PENDING (JobHeldUser)", "waited_feed_min": 60.0}])
            (d / "sacct.txt").write_text("JobID|JobName|State\n1|qpu-000|COMPLETED\n2|hybrid-001|COMPLETED\n")
            self.assertEqual(sb.not_run(d), [])


class WaitDiffTests(unittest.TestCase):
    def _run(self, root: Path, name: str, waits):
        d = root / name
        d.mkdir()
        (d / "manifest.json").write_text("{}")
        (d / "run_config.json").write_text(json.dumps({"feed_speed": 36}))
        (d / "jobs.csv").write_text("name,type,qpu_wait_s\n" + "".join(
            f"{n},{ty},{w}\n" for n, ty, w in waits))
        return d

    def test_sum_over_qpu_and_hybrid_in_feed_min(self):
        with tempfile.TemporaryDirectory() as t:
            a1 = self._run(Path(t), "a1", [("qpu-000", "qpu", 10), ("hybrid-001", "hybrid", 0),
                                           ("classical-002", "classical", 0)])
            a2 = self._run(Path(t), "a2", [("qpu-000", "qpu", 20), ("hybrid-001", "hybrid", 5),
                                           ("classical-002", "classical", 100)])
            self.assertEqual(sb.wait_sum_diff(a2, a1), 9.0)   # 15 wall s x 36 / 60
            (a1 / "manifest.json").write_text("[]")
            with self.assertRaises(SystemExit):
                sb.wait_sum_diff(a2, a1)


@unittest.skipUnless((REPO / "results" / "step3" / "A1-pp-hidden" / "seed1" / "summary.json").exists(),
                     "needs the Step 3 runs")
class Step3RunsTests(unittest.TestCase):
    """Seeds 1-5 read through step3b_table must give the Step 3 numbers."""

    def test_seed1_to_5_values(self):
        res = REPO / "results"
        R = sb.Runs(res)
        self.assertEqual(R.bad, [])
        a1 = [sb.drift_overlap_jobs(R.dirs["A1-pp-hidden", s]) for s in sb.OLD]
        self.assertEqual([[(x["name"], x["overlap_feed_min"]) for x in j] for j in a1],
                         [[("hybrid-001", 28.9)], [], [], [], [("qpu-030", 8.4)]])
        self.assertEqual([sb.drift_overlap_jobs(R.dirs["A2-pp-drift", s]) for s in sb.OLD], [[]] * 5)
        self.assertEqual([sb.wait_sum_diff(R.dirs["A2-pp-drift", s], R.dirs["A1-pp-hidden", s]) for s in sb.OLD],
                         [77.4, -12.0, 0.0, 147.6, 128.4])

    def test_seed6_a2_job_that_never_ran(self):
        R = sb.Runs(REPO / "results")
        if R.dirs["A2-pp-drift", 6] is None:
            self.skipTest("needs the Step 3b runs")
        self.assertEqual({k: [(x["name"], x["last_state"]) for x in v] for k, v in R.notrun.items()},
                         {("A2-pp-drift", 6): [("qpu-045", "PENDING (JobHeldUser)")]})
        self.assertEqual(R.notrun["A2-pp-drift", 6][0]["waited_feed_min"], 601.8)
        # the wait sum covers only the jobs that ran in both arms
        self.assertEqual(sb.wait_sum_diff(R.dirs["A2-pp-drift", 6], R.dirs["A1-pp-hidden", 6]), 123.0)
        idx = {label: i for i, (label, _) in enumerate(sb.METRICS)}
        self.assertTrue(R.cell("A2-pp-drift", 6, idx["QPU-only wait median (feed min)"]).endswith("§"))
        self.assertFalse(R.cell("A1-pp-hidden", 6, idx["QPU-only wait median (feed min)"]).endswith("§"))
        for label in sb.FEED_ONLY:   # feed-only rows use no per-job data, so they aren't marked
            self.assertFalse(R.cell("A2-pp-drift", 6, idx[label]).endswith("§"))
        # the never-ran table renders the queue state without a bare | (one cell per column)
        md = (REPO / "results" / "step3b_table.md").read_text()
        row = next(l for l in md.splitlines() if l.startswith("| A2-pp-drift/seed6 | qpu-045"))
        self.assertIn("| PENDING (JobHeldUser) |", row)
        self.assertEqual(row.count("|"), 5)

    def test_main_writes_only_step3b_files(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            for sub in ("static", "step3"):
                (root / sub).symlink_to(REPO / "results" / sub)
            self.assertEqual(sb.main(["--results", str(root)]), 0)
            self.assertEqual(sorted(p.name for p in root.iterdir()),
                             ["static", "step3", "step3b_table.csv", "step3b_table.md"])
            md = (root / "step3b_table.md").read_text()
            for h in ("## Seeds 1-5 (Step 3 runs)", "## Seeds 6-10 (Step 3b runs)", "## Seeds 1-10 pooled"):
                self.assertIn(h, md)
            self.assertIn("A1-pp-hidden, seeds 1-5: 2 of 5 seeds with a drift-recal overlap, 2 jobs in total", md)
            self.assertIn("simulated", md)
            self.assertNotIn("E0", md)


if __name__ == "__main__":
    unittest.main()
