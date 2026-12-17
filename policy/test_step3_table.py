"""Tests for step3_table.py (calibration drift; simulated). Run: python3 -m unittest -v (from policy/)."""

import json
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import step3_table as st
import week5_table as w5
from test_pinned_forecast_table import rec, run_dir
from test_step2_table import with_queue

REPO = Path(__file__).resolve().parent.parent

# job 1 on c1 (qpu0): feed 06:00-07:12; job 2 on c2 (qpu1): feed 06:00-06:36
FC = [rec("qpu0", "drift", "2026-11-01T06:10:00Z", "2026-11-01T06:50:00Z", None, announced=False),  # 40 min
      rec("qpu0", "quick", "2026-11-01T07:00:00Z", "2026-11-01T07:40:00Z", 0),                      # 12 min
      rec("qpu1", "drift", "2026-11-01T06:30:00Z", "2026-11-01T07:10:00Z", 0),                      # 6 min, announced
      rec("qpu1", "full", "2026-11-01T12:00:00Z", "2026-11-01T13:40:00Z", 0)]                       # after the run


def gate_run(t: Path, events, cfg_extra=None):
    d = run_dir(t, FC)
    cfg = {"policy": "predictive-pinned-drift", "feed_seed": 101, "feed_speed": 36, "map": "qpu0=c1,qpu1=c2",
           "poll_interval_s": 10, "drift_gate": True, "drift_rate_nominal": 0.07, "drift_threshold": 0.5,
           **(cfg_extra or {})}
    (d / "run_config.json").write_text(json.dumps(cfg))
    (d / "submitted.log").write_text("".join(json.dumps(x) + "\n" for x in [
        {"job_id": "1", "qpu_license": "qpu0"}, {"job_id": "2", "qpu_license": "qpu1"}, {"job_id": "3"}]))
    (d / "transitions.log").write_text("".join(json.dumps(e) + "\n" for e in events))
    return d


def ev(event, job, q0, q1, limit=252.0):
    return {"event": event, "job": job, "limit_feed_min": limit, "qpus": {"qpu0": q0, "qpu1": q1}}


def q(status="online", ttr=600.0, er=1.0):
    return {"status": status, "to_next_recal_feed_min": ttr, "error_ratio": er}


class DriftRowTests(unittest.TestCase):
    def test_overlap_by_source_sums_to_true_overlap(self):
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), FC)
            sp = st.overlap_by_source(d)
            self.assertEqual(sp, {"drift": 46.0, "schedule": 12.0})
            self.assertEqual(round(sum(sp.values()), 1), w5.true_overlap_feed_min(d))

    def test_counts_and_paused(self):
        with tempfile.TemporaryDirectory() as t:
            d = run_dir(Path(t), FC)
            with_queue(d, ["2026-11-01T06:00:00Z", "2026-11-01T08:00:00Z"])
            self.assertEqual(st.started_in_run(d, lambda r: r["kind"] == "drift" and r["announced"] is False), 1)
            self.assertEqual(st.started_in_run(d, lambda r: r["kind"] == "drift" and r["announced"]), 1)
            self.assertEqual(st.started_in_run(d, lambda r: r["kind"] != "drift"), 1)
            # paused: qpu0 40 + 40 min, qpu1 40 min, of 2 x 120 QPU-min
            self.assertEqual(st.paused_frac(d), round(120 / 240, 3))

    def test_drift_alone_holds(self):
        # limit 252 + poll 6 = 258 feed min = 4.3 h; R0 0.07 -> +0.301; trigger 1.5
        events = [
            ev("gate_hold", "1", q(er=1.25), q()),               # recal ok, 1.551 >= 1.5: drift alone
            ev("gate_rehold", "1", q(er=1.3), q()),              # same job again: counted once
            ev("gate_hold", "2", q(), q(ttr=100.0, er=1.4)),     # recal rule fails too: not drift alone
            ev("gate_hold", "2", q(), q(status="paused", er=1.4)),
            ev("gate_release", "2", q(), q(er=1.0)),
            ev("gate_hold", "3", q(er=1.4), q(er=1.4)),          # classical: no license, ignored
        ]
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(st.drift_alone_holds(gate_run(Path(t), events)), 1)
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(st.drift_alone_holds(gate_run(Path(t), events + [
                ev("gate_hold", "2", q(), q(ttr=None, er=1.2))])), 2)   # no next recal: recal rule holds
        with tempfile.TemporaryDirectory() as t:
            self.assertIsNone(st.drift_alone_holds(gate_run(Path(t), events, {"drift_gate": False})))

    def test_dq(self):
        s = {"drift_quality": {"start_ratio": {"median": 1.2}, "frac_started_above_q": 0.1}}
        self.assertEqual(st.dq("start_ratio", "median")(s), 1.2)
        self.assertEqual(st.dq("frac_started_above_q")(s), 0.1)
        self.assertIsNone(st.dq("start_ratio", "median")({}))


class StartCorrectionTests(unittest.TestCase):
    T = staticmethod(lambda s: datetime.fromisoformat(s).replace(tzinfo=timezone.utc))

    def test_correct_starts_rule(self):
        T = self.T
        wins = [("qpu0", T("2026-11-01T06:00:00"), T("2026-11-01T06:40:00"), "quick"),
                ("qpu1", T("2026-11-01T06:00:00"), T("2026-11-01T06:40:00"), "drift")]
        end = T("2026-11-01T07:00:00")
        jobs = [("1", "qpu0", T("2026-11-01T06:39:24"), end),   # 36 s left: moved
                ("2", "qpu0", T("2026-11-01T06:39:23"), end),   # 37 s left: kept
                ("3", "qpu0", T("2026-11-01T06:40:00"), end),   # at the end, not inside: kept
                ("4", "qpu1", T("2026-11-01T06:39:50"), end),   # other QPU's window, 10 s left: moved
                ("5", "qpu0", T("2026-11-01T05:59:59"), end)]   # before the window: kept
        fixed, aff = st.correct_starts(jobs, wins, 36.0)
        self.assertEqual([a[0] for a in aff], ["1", "4"])
        self.assertEqual(aff[1][4], "drift")
        moved = {j[0]: j[2] for j in fixed}
        self.assertEqual(moved["1"], T("2026-11-01T06:40:01"))
        self.assertEqual(moved["4"], T("2026-11-01T06:40:01"))
        self.assertEqual([moved[k] for k in "235"], [jobs[1][2], jobs[2][2], jobs[4][2]])
        self.assertEqual([j[3] for j in fixed], [end] * 5)            # ends unchanged
        self.assertEqual(st.correct_starts(jobs, wins, 0.0)[1], [])   # no tolerance: nothing moves

    def test_start_quality_on_a2_seed2(self):
        """On the committed run (read only): the raw recompute equals summary.json's
        drift_quality, and the one start inside the end of a recal is hybrid-007."""
        d = REPO / "results" / "step3" / "A2-pp-drift" / "seed2"
        if not (d / "summary.json").exists():
            self.skipTest("run directory not present")
        st.start_quality.cache_clear()
        x = st.start_quality(d)
        self.assertEqual(x["raw"], json.loads((d / "summary.json").read_text())["drift_quality"])
        self.assertEqual([(r["name"], r["job"], r["kind"]) for r in x["affected"]], [("hybrid-007", "8389", "full")])
        r = x["affected"][0]
        self.assertLessEqual(r["before_end_s"], 36.0)
        self.assertEqual((r["ratio_raw"], r["ratio_corrected"]), (1.6294, 1.0))
        self.assertEqual(r["gate_release_wall"], r["qpu_in_wall"])
        self.assertEqual(x["corrected"]["started_above_q"], x["raw"]["started_above_q"] - 1)
        self.assertEqual(x["corrected"]["n_jobs"], x["raw"]["n_jobs"])

    def test_start_quality_none_without_drift(self):
        d = REPO / "results" / "pinned_predictive" / "seed1"
        if not (d / "summary.json").exists():
            self.skipTest("run directory not present")
        self.assertIsNone(st.start_quality(d))


class TableTests(unittest.TestCase):
    def test_writes_only_step3_table_and_reads_refs(self):
        """On a copy of results/ with the E0 references: the table and csv are written, the
        references are read, missing step3 runs are listed, nothing else changes."""
        with tempfile.TemporaryDirectory() as t:
            res = Path(t) / "results"
            for sub in ("static", "pinned_predictive", "forecast_err_26.11/E0/reservations-hres"):
                shutil.copytree(REPO / "results" / sub, res / sub)
            before = {p: p.read_bytes() for p in res.rglob("*") if p.is_file()}
            self.assertEqual(st.main(["--results", str(res)]), 0)
            after = {p: p.read_bytes() for p in res.rglob("*") if p.is_file()}
            self.assertEqual({p for p in after if p not in before},
                             {res / "step3_table.md", res / "step3_table.csv"})
            self.assertTrue(all(after[p] == b for p, b in before.items()))
            md = (res / "step3_table.md").read_text()
            self.assertIn("not re-run", md)
            self.assertIn("Not run yet: A1-pp-hidden/seed1", md)
            self.assertIn("simulated", md)
            self.assertIn("## Job starts corrected for 1 s sacct resolution", md)
            self.assertIn("No job start was moved.", md)
            refs = [r for r in (res / "step3_table.csv").read_text().splitlines() if "E0 predictive-pinned" in r]
            self.assertTrue(refs)


if __name__ == "__main__":
    unittest.main()
