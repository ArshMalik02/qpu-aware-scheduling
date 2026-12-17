"""Tests for the predictive admission rule (pure functions). Run: python3 -m unittest -v (from policy/)."""

import unittest
from datetime import datetime, timedelta, timezone

import predictive as p

T0 = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)
MAP = {"qpu0": "c1", "qpu1": "c2"}


def state(status, minutes_to_recal):
    nr = (T0 + timedelta(minutes=minutes_to_recal)).isoformat().replace("+00:00", "Z")
    return {"status": status, "next_recal": {"start": nr}}


class FitsTests(unittest.TestCase):
    def test_fits(self):
        # 2 min wall limit at 36x = 72 feed min; poll 10 s = 6 feed min; recal in 90 min.
        self.assertTrue(p.fits("online", T0, 120 * 36, 10 * 36, T0 + timedelta(minutes=90)))

    def test_does_not_fit(self):
        # 72 + 6 = 78 feed min needed, recal in 75 min.
        self.assertFalse(p.fits("online", T0, 120 * 36, 10 * 36, T0 + timedelta(minutes=75)))

    def test_exact_boundary_fits(self):
        self.assertTrue(p.fits("online", T0, 120 * 36, 10 * 36, T0 + timedelta(minutes=78)))

    def test_recal_already_running(self):
        # paused (recal in progress): never fits, however far the next recal is.
        self.assertFalse(p.fits("paused", T0, 60, 10, T0 + timedelta(hours=6)))
        self.assertFalse(p.fits("offline", T0, 60, 10, T0 + timedelta(hours=6)))

    def test_no_next_recal_fits_if_online(self):
        self.assertTrue(p.fits("online", T0, 60, 10, None))

    def test_two_qpus_one_fits(self):
        states = {"qpu0": state("online", 30), "qpu1": state("online", 300)}
        now = {"qpu0": T0, "qpu1": T0}
        self.assertEqual(p.fitting_nodes(states, MAP, now, 120, 36, 10), ["c2"])

    def test_two_qpus_none_and_both(self):
        now = {"qpu0": T0, "qpu1": T0}
        none = {"qpu0": state("paused", 300), "qpu1": state("online", 10)}
        both = {"qpu0": state("online", 300), "qpu1": state("online", 300)}
        self.assertEqual(p.fitting_nodes(none, MAP, now, 120, 36, 10), [])
        self.assertEqual(p.fitting_nodes(both, MAP, now, 120, 36, 10), ["c1", "c2"])

    def test_next_recal_in_the_past_does_not_fit(self):
        self.assertFalse(p.fits("online", T0, 60, 10, T0 - timedelta(minutes=1)))
        self.assertFalse(p.fits("online", T0, 0, 0, T0 - timedelta(seconds=1)))

    def test_online_but_unhealthy_does_not_fit(self):
        # Matches reactive.py: the QPU is out when status != online or healthy == false.
        self.assertFalse(p.fits("online", T0, 60, 10, T0 + timedelta(hours=6), healthy=False))
        self.assertTrue(p.fits("online", T0, 60, 10, T0 + timedelta(hours=6), healthy=None))
        unhealthy = {"qpu0": dict(state("online", 300), healthy=False), "qpu1": state("online", 300)}
        self.assertEqual(p.fitting_nodes(unhealthy, MAP, {"qpu0": T0, "qpu1": T0}, 120, 36, 10), ["c2"])

    def test_missing_qpu_state_does_not_fit(self):
        self.assertFalse(p.fits(None, T0, 60, 10, None))
        only_qpu1 = {"qpu1": state("online", 300)}
        self.assertEqual(p.fitting_nodes(only_qpu1, MAP, {"qpu0": T0, "qpu1": T0}, 120, 36, 10), ["c2"])
        # state present but no feed time for it (never polled): also skipped
        both = {"qpu0": state("online", 300), "qpu1": state("online", 300)}
        self.assertEqual(p.fitting_nodes(both, MAP, {"qpu1": T0}, 120, 36, 10), ["c2"])


NODES = ["c1", "c2"]


class DecideTests(unittest.TestCase):
    def test_held_some_fit_releases_with_exclude(self):
        self.assertEqual(p.decide(True, ["c1"], NODES, None), ("release", ("c2",)))

    def test_held_all_fit_releases_with_empty_exclude(self):
        self.assertEqual(p.decide(True, ["c1", "c2"], NODES, None), ("release", ()))

    def test_held_none_fit_stays(self):
        self.assertEqual(p.decide(True, [], NODES, None), ("stay", None))
        self.assertEqual(p.decide(True, [], NODES, ("c2",)), ("stay", ("c2",)))

    def test_released_none_fit_reholds(self):
        self.assertEqual(p.decide(False, [], NODES, ("c2",)), ("rehold", ("c2",)))

    def test_released_fitting_set_changed_excludes(self):
        self.assertEqual(p.decide(False, ["c2"], NODES, ("c2",)), ("exclude", ("c1",)))
        self.assertEqual(p.decide(False, ["c1", "c2"], NODES, ("c2",)), ("exclude", ()))

    def test_released_same_set_does_nothing(self):
        self.assertEqual(p.decide(False, ["c1"], NODES, ("c2",)), ("nothing", ("c2",)))

    def test_released_seen_first_time_sets_exclude(self):
        # e.g. the loop restarted: no recorded ExcNodeList yet
        self.assertEqual(p.decide(False, ["c1"], NODES, None), ("exclude", ("c2",)))

    def test_both_hold_reasons_count_as_held(self):
        self.assertEqual(set(p.HELD_REASONS), {"JobHeldUser", "JobHeldAdmin"})


class PinnedTests(unittest.TestCase):
    """predictive-pinned: a job with --licenses=qpu<k>:1 may only use qpu<k>'s node."""

    def test_pinned_nodes_parse(self):
        self.assertEqual(p.pinned_nodes("qpu0:1", MAP), ["c1"])
        self.assertEqual(p.pinned_nodes("qpu1:1", MAP), ["c2"])
        self.assertIsNone(p.pinned_nodes("(null)", MAP))   # GRES-only job: not pinned
        self.assertIsNone(p.pinned_nodes("", MAP))
        self.assertIsNone(p.pinned_nodes("other:2", MAP))  # a license that isn't a QPU

    def test_pinned_job_ignores_the_other_qpu(self):
        # only qpu1 (c2) fits, but the job is pinned to qpu0 (c1): it must stay held
        states = {"qpu0": state("online", 30), "qpu1": state("online", 300)}
        ok = p.fitting_nodes(states, MAP, {"qpu0": T0, "qpu1": T0}, 120, 36, 10)
        self.assertEqual(ok, ["c2"])
        pinned = p.pinned_nodes("qpu0:1", MAP)
        ok = [n for n in ok if n in pinned]
        self.assertEqual(p.decide(True, ok, NODES, None), ("stay", None))

    def test_pinned_job_released_only_onto_its_node(self):
        states = {"qpu0": state("online", 300), "qpu1": state("online", 300)}
        ok = [n for n in p.fitting_nodes(states, MAP, {"qpu0": T0, "qpu1": T0}, 120, 36, 10)
              if n in p.pinned_nodes("qpu1:1", MAP)]
        self.assertEqual(p.decide(True, ok, NODES, None), ("release", ("c1",)))  # excludes the other node only


class ParseTests(unittest.TestCase):
    def test_slurm_limit(self):
        self.assertEqual(p.parse_slurm_limit("2:00"), 120)
        self.assertEqual(p.parse_slurm_limit("1:02:00"), 3720)
        self.assertEqual(p.parse_slurm_limit("1-00:00:00"), 86400)
        self.assertIsNone(p.parse_slurm_limit("UNLIMITED"))


class PendingLineTests(unittest.TestCase):
    """parse_pending_line: one `squeue -h -t PD -o "%i|%r|%b|%l|%W"` line (pure)."""

    def test_format_string(self):
        self.assertEqual(p.SQUEUE_PENDING_FMT, "%i|%r|%b|%l|%W")

    def test_gres_job_unpinned(self):
        self.assertEqual(p.parse_pending_line("101|JobHeldUser|gres/qpu:1|2:00|(null)", MAP),
                         {"jid": "101", "reason": "JobHeldUser", "held": True, "limit_s": 120, "pinned": None})

    def test_pinned_job(self):
        r = p.parse_pending_line("102|ReqNodeNotAvail, May be reserved for other job|gres/qpu:1|1:00|qpu1:1", MAP)
        self.assertEqual((r["jid"], r["held"], r["limit_s"], r["pinned"]), ("102", False, 60, ["c2"]))
        self.assertEqual(p.parse_pending_line("103|JobHeldAdmin|gres/qpu:1|7:00|qpu0:1", MAP)["pinned"], ["c1"])
        self.assertTrue(p.parse_pending_line("103|JobHeldAdmin|gres/qpu:1|7:00|qpu0:1", MAP)["held"])

    def test_not_the_gates_jobs(self):
        self.assertIsNone(p.parse_pending_line("104|Priority|N/A|1:00|(null)", MAP))      # classical
        self.assertIsNone(p.parse_pending_line("105|Resources|N/A|1:00|qpu0:1", MAP))     # license-only (hres/reservations)
        self.assertIsNone(p.parse_pending_line("106|Resources|gres/qpu:1|1:00", MAP))      # old 4-field line
        self.assertIsNone(p.parse_pending_line("", MAP))

    def test_unparseable_limit(self):
        self.assertIsNone(p.parse_pending_line("107|JobHeldUser|gres/qpu:1|UNLIMITED|(null)", MAP)["limit_s"])

    def test_pinned_filter(self):
        self.assertEqual(p.restrict_to_pinned(["c1", "c2"], None), ["c1", "c2"])   # either-QPU job
        self.assertEqual(p.restrict_to_pinned(["c1", "c2"], ["c2"]), ["c2"])
        self.assertEqual(p.restrict_to_pinned(["c1"], ["c2"]), [])                 # own QPU doesn't fit -> stays held
        line = p.parse_pending_line("108|JobHeldUser|gres/qpu:1|2:00|qpu0:1", MAP)
        states = {"qpu0": state("online", 30), "qpu1": state("online", 300)}
        ok = p.restrict_to_pinned(p.fitting_nodes(states, MAP, {"qpu0": T0, "qpu1": T0}, line["limit_s"], 36, 10),
                                  line["pinned"])
        self.assertEqual(p.decide(line["held"], ok, NODES, None), ("stay", None))


class NullNextRecalTests(unittest.TestCase):
    """Feed --announce-lead-min: next_recal is null while no recal is announced for the QPU."""

    def test_null_next_recal_fits_if_online(self):
        states = {"qpu0": {"status": "online", "next_recal": None, "healthy": True},
                  "qpu1": {"status": "paused", "next_recal": None, "healthy": True}}
        self.assertEqual(p.fitting_nodes(states, MAP, {"qpu0": T0, "qpu1": T0}, 420, 36, 10), ["c1"])

    def test_announced_recal_still_gates(self):
        states = {"qpu0": {"status": "online", "next_recal": None}, "qpu1": state("online", 30)}
        # a 120 s limit is 72 feed min at 36x: qpu1's recal 30 feed min ahead doesn't fit
        self.assertEqual(p.fitting_nodes(states, MAP, {"qpu0": T0, "qpu1": T0}, 120, 36, 10), ["c1"])


class DriftGateTests(unittest.TestCase):
    """--drift-gate: error_ratio + R0 * (limit + poll, feed h) < trigger_ratio (simulated feed field)."""

    def test_drift_fits_table(self):
        # limit 420 s wall at 36x = 4.2 feed h, poll 10 s = 0.1 feed h -> 4.3 h projection
        L, P = 420 * 36, 10 * 36
        cases = [  # (error_ratio, trigger, r0, expected)
            (1.0, 1.5, 0.07, True),     # 1 + 0.301 = 1.301 < 1.5
            (1.19, 1.5, 0.07, True),    # 1.491 < 1.5
            (1.199, 1.5, 0.07, False),  # 1.500 is not < 1.5 (strict)
            (1.2, 1.5, 0.07, False),
            (1.6, 1.5, 0.0, False),     # already above trigger, R0 = 0
            (1.49, 1.5, 0.0, True),
        ]
        for er, tr, r0, want in cases:
            with self.subTest(er=er, r0=r0):
                self.assertEqual(p.drift_fits({"error_ratio": er, "trigger_ratio": tr}, L, P, r0), want)

    def test_gate_off_or_no_drift_key_is_old_rule(self):
        hot = {"error_ratio": 9.0, "trigger_ratio": 1.5}
        self.assertTrue(p.drift_fits(hot, 60, 10, None))      # gate off
        self.assertTrue(p.drift_fits(None, 60, 10, 0.07))     # feed hides drift
        self.assertTrue(p.drift_fits({}, 60, 10, 0.07))
        far = T0 + timedelta(hours=6)
        for st, nr, h in [("online", far, True), ("online", T0 + timedelta(minutes=5), True),
                          ("paused", far, True), ("online", far, False), ("online", None, None)]:
            old = p.fits(st, T0, 120 * 36, 10 * 36, nr, h)
            self.assertEqual(p.fits(st, T0, 120 * 36, 10 * 36, nr, h, hot, None), old)
            self.assertEqual(p.fits(st, T0, 120 * 36, 10 * 36, nr, h, None, 0.07), old)

    def test_both_rules_must_hold(self):
        ok = {"error_ratio": 1.0, "trigger_ratio": 1.5}
        bad = {"error_ratio": 1.45, "trigger_ratio": 1.5}
        far, near = T0 + timedelta(hours=6), T0 + timedelta(minutes=30)
        self.assertTrue(p.fits("online", T0, 120 * 36, 10 * 36, far, True, ok, 0.07))
        self.assertFalse(p.fits("online", T0, 120 * 36, 10 * 36, far, True, bad, 0.07))   # drift fails
        self.assertFalse(p.fits("online", T0, 120 * 36, 10 * 36, near, True, ok, 0.07))   # recal rule fails
        self.assertFalse(p.fits("paused", T0, 120 * 36, 10 * 36, far, True, ok, 0.07))

    def test_fitting_nodes_reads_drift_only_with_r0(self):
        states = {"qpu0": dict(state("online", 600), drift={"error_ratio": 1.45, "trigger_ratio": 1.5}),
                  "qpu1": dict(state("online", 600), drift={"error_ratio": 1.02, "trigger_ratio": 1.5})}
        now = {"qpu0": T0, "qpu1": T0}
        self.assertEqual(p.fitting_nodes(states, MAP, now, 120, 36, 10), ["c1", "c2"])
        self.assertEqual(p.fitting_nodes(states, MAP, now, 120, 36, 10, 0.07), ["c2"])
        hidden = {"qpu0": state("online", 600), "qpu1": state("online", 600)}
        self.assertEqual(p.fitting_nodes(hidden, MAP, now, 120, 36, 10, 0.07), ["c1", "c2"])

    def test_longest_job_fits_at_ratio_one(self):
        # Longest workload hold 240 s -> limit 240*1.5+30 = 390 s, rounded up to 420 s (7 min) by
        # run_baseline's --time. At ratio 1.0 the margin to T = 0.5 must stay positive.
        L, P = 420 * 36, 10 * 36
        margin = 1.5 - (1.0 + 0.07 * (L + P) / 3600)
        self.assertAlmostEqual(margin, 0.199, places=3)
        self.assertTrue(p.drift_fits({"error_ratio": 1.0, "trigger_ratio": 1.5}, L, P, 0.07))

    def _loop(self, r0):
        import io
        lp = p.PredictiveLoop.__new__(p.PredictiveLoop)
        lp.mapping, lp.speed, lp.drift_r0, lp.tlog = MAP, 36, r0, io.StringIO()
        lp.last_state = {"qpu0": (dict(state("online", 600), drift={"error_ratio": 1.31, "trigger_ratio": 1.5}), 0),
                         "qpu1": (state("online", 600), 0)}
        return lp

    def test_log_gate_error_ratio(self):
        import contextlib, io, json
        on, off = self._loop(0.07), self._loop(None)
        with contextlib.redirect_stdout(io.StringIO()):
            on.log_gate("hold", "7", 120, [], {"qpu0": T0, "qpu1": T0})
            off.log_gate("hold", "7", 120, [], {"qpu0": T0, "qpu1": T0})
        q_on = json.loads(on.tlog.getvalue())["qpus"]
        q_off = json.loads(off.tlog.getvalue())["qpus"]
        self.assertEqual((q_on["qpu0"]["error_ratio"], q_on["qpu1"]["error_ratio"]), (1.31, None))
        self.assertNotIn("error_ratio", q_off["qpu0"])   # gate off: records exactly as before

    def test_cli_flags(self):
        import contextlib, io
        for argv, msg in [(["--drift-gate"], "--drift-gate needs"),
                          (["--drift-gate", "--drift-rate-nominal", "-1"], "--drift-gate needs"),
                          (["--drift-rate-nominal", "0.07"], "needs --drift-gate")]:
            err = io.StringIO()
            with self.subTest(argv=argv), contextlib.redirect_stderr(err), self.assertRaises(SystemExit):
                p.main(["--feed-speed", "36"] + argv)
            self.assertIn(msg, err.getvalue())


if __name__ == "__main__":
    unittest.main()
