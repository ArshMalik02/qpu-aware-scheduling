"""Tests for the simulated calibration feed. Run: python3 -m unittest -v (from feed/)."""

import contextlib
import io
import json
import threading
import unittest
import urllib.request
from datetime import timedelta
from http.server import ThreadingHTTPServer

import calibration_feed as f


class ModelTests(unittest.TestCase):
    cfg = f.FeedConfig(seed=7)
    t0 = f.FeedConfig.epoch + timedelta(hours=12)

    def test_same_seed_same_output(self):
        a = f.qpu_state(f.FeedConfig(seed=7), "qpu0", self.t0)
        b = f.qpu_state(f.FeedConfig(seed=7), "qpu0", self.t0)
        self.assertEqual(a, b)

    def test_different_seed_different_output(self):
        a = f.qpu_state(f.FeedConfig(seed=7), "qpu0", self.t0)
        b = f.qpu_state(f.FeedConfig(seed=8), "qpu0", self.t0)
        self.assertNotEqual(a["metrics"], b["metrics"])

    def test_changes_over_time(self):
        a = f.qpu_state(self.cfg, "qpu0", self.t0)
        b = f.qpu_state(self.cfg, "qpu0", self.t0 + timedelta(minutes=5))
        self.assertNotEqual(a["metrics"], b["metrics"])

    def test_schema(self):
        s = f.qpu_state(self.cfg, "qpu1", self.t0)
        self.assertIn(s["status"], {"online", "paused", "offline"})
        self.assertIn(s["next_recal"]["kind"], {"quick", "full"})
        self.assertEqual(set(s["metrics"]), {"t1_us", "readout_err", "gate_err_1q"})
        self.assertIs(s["simulated"], True)

    def test_recal_durations_and_paused_status(self):
        seen = {}
        for day in range(5):
            for w in f._day_windows(self.cfg, "qpu0", day):
                if w.kind != "maintenance":
                    seen[w.kind] = w.duration_min
                    mid = w.start + (w.end - w.start) / 2
                    self.assertEqual(f.qpu_state(self.cfg, "qpu0", mid)["status"], "paused")
        self.assertEqual(seen, {"full": 100, "quick": 40})

    def test_next_recal_is_in_the_future(self):
        for h in range(0, 48, 3):
            t = self.t0 + timedelta(hours=h)
            s = f.qpu_state(self.cfg, "qpu0", t)
            self.assertGreater(f.parse_time(s["next_recal"]["start"]), t)

    def test_day_to_day_correlation_is_weak(self):
        # Sample lag-1 ACF of the daily quality series should sit near phi=0.15.
        z = [f._day_quality(f.FeedConfig(seed=1), "qpu0", d) for d in range(3000)]
        m = sum(z) / len(z)
        num = sum((z[i] - m) * (z[i + 1] - m) for i in range(len(z) - 1))
        den = sum((x - m) ** 2 for x in z)
        self.assertAlmostEqual(num / den, 0.15, delta=0.06)

    def test_unknown_qpu(self):
        with self.assertRaises(KeyError):
            f.qpu_state(self.cfg, "qpu99", self.t0)



class HresShapeTests(unittest.TestCase):
    """QRMI ResourceStatus / HRES-plugin fields added in Week 3."""

    cfg = f.FeedConfig(seed=7)

    def sweep(self, cfg, days=3, step_min=5):
        t = f.FeedConfig.epoch
        for i in range(days * 24 * 60 // step_min):
            for q in f.qpu_ids(cfg):
                yield q, f.qpu_state(cfg, q, t + timedelta(minutes=i * step_min))

    def test_new_fields_present_and_typed(self):
        s = f.qpu_state(self.cfg, "qpu0", ModelTests.t0)
        self.assertIsInstance(s["healthy"], bool)
        self.assertIs(s["busy"], False)
        self.assertEqual(set(s["capacity"]), {"available_slots", "max_slots"})
        self.assertIsNone(s["pending_job_count"])
        for k in ("available", "max", "reason", "drift_score"):
            self.assertIn(k, s)
        self.assertEqual(s["reason"], s["status_reason"])
        self.assertEqual(s["available"], s["capacity"]["available_slots"])
        self.assertEqual(s["max"], s["capacity"]["max_slots"])

    def test_available_zero_unless_online(self):
        seen = set()
        for _, s in self.sweep(self.cfg):
            seen.add(s["status"])
            if s["status"] == "online":
                self.assertEqual(s["available"], s["max"])
            else:
                self.assertEqual(s["available"], 0)
        self.assertIn("paused", seen)

    def test_healthy_false_only_when_offline(self):
        # Seed-independent: find an offline window by scanning maintenance windows.
        cfg = f.FeedConfig(seed=7, p_offline_per_day=1.0)
        offline = 0
        for _, s in self.sweep(cfg, days=2):
            self.assertEqual(s["healthy"], s["status"] != "offline")
            offline += s["status"] == "offline"
        self.assertGreater(offline, 0)

    def test_slots_flag(self):
        cfg = f.FeedConfig(seed=7, slots=4)
        states = [s for _, s in self.sweep(cfg, days=1, step_min=30)]
        self.assertTrue(all(s["max"] == 4 for s in states))
        self.assertTrue(any(s["available"] == 4 for s in states))

    def test_drift_score_resets_after_each_recal(self):
        for day in range(3):
            for w in f._day_windows(self.cfg, "qpu1", day):
                if w.kind == "maintenance":
                    continue
                at_end = f.qpu_state(self.cfg, "qpu1", w.end)["drift_score"]
                before_end = f.qpu_state(self.cfg, "qpu1", w.end - timedelta(minutes=1))["drift_score"]
                later = f.qpu_state(self.cfg, "qpu1", w.end + timedelta(hours=2))["drift_score"]
                self.assertEqual(at_end, 0.0)
                self.assertLess(at_end, later)
                if day > 0 or w.kind == "quick":  # a previous recal exists to drift from
                    self.assertGreater(before_end, 0.0)

    def test_same_seed_identical_json(self):
        a = [json.dumps(s, sort_keys=True) for _, s in self.sweep(f.FeedConfig(seed=11), days=1, step_min=17)]
        b = [json.dumps(s, sort_keys=True) for _, s in self.sweep(f.FeedConfig(seed=11), days=1, step_min=17)]
        self.assertEqual(a, b)

class ForecastErrorTests(unittest.TestCase):
    """--forecast-err-min N: published next_recal.start = true start + U(-N, +N) min."""

    def states(self, cfg, hours=48, step_min=7):
        t = cfg.epoch
        out = []
        while t < cfg.epoch + timedelta(hours=hours):
            out.append({q: f.qpu_state(cfg, q, t) for q in f.qpu_ids(cfg)})
            t += timedelta(minutes=step_min)
        return out

    def test_n0_matches_default_exactly(self):
        # Byte-identical JSON to a config that never heard of forecast error.
        for seed in (42, 101, 105):
            a = json.dumps(self.states(f.FeedConfig(seed=seed)), sort_keys=True)
            b = json.dumps(self.states(f.FeedConfig(seed=seed, forecast_err_min=0)), sort_keys=True)
            self.assertEqual(a, b)
        log = f.forecast_log(f.FeedConfig(seed=101), f.FeedConfig.epoch, f.FeedConfig.epoch + timedelta(days=2))
        self.assertTrue(log)
        self.assertTrue(all(r["offset_s"] == 0 and r["published_start"] == r["true_start"] for r in log))

    def test_offsets_stay_in_range(self):
        for n in (15, 30, 60):
            cfg = f.FeedConfig(seed=101, forecast_err_min=n)
            log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=30))
            self.assertGreater(len(log), 100)
            offs = [r["offset_s"] for r in log]
            self.assertTrue(all(-n * 60 <= o <= n * 60 for o in offs), (n, min(offs), max(offs)))
            self.assertLess(min(offs), 0)   # both directions occur
            self.assertGreater(max(offs), 0)

    def test_same_seed_same_offsets(self):
        mk = lambda: f.forecast_log(f.FeedConfig(seed=101, forecast_err_min=30),
                                    f.FeedConfig.epoch, f.FeedConfig.epoch + timedelta(days=3))
        self.assertEqual(mk(), mk())
        other = f.forecast_log(f.FeedConfig(seed=102, forecast_err_min=30),
                               f.FeedConfig.epoch, f.FeedConfig.epoch + timedelta(days=3))
        self.assertNotEqual([r["offset_s"] for r in mk()], [r["offset_s"] for r in other])

    def test_only_published_start_changes(self):
        # The real recal (status, durations, everything else) stays at the true start.
        exact = self.states(f.FeedConfig(seed=101))
        err = self.states(f.FeedConfig(seed=101, forecast_err_min=60))
        changed = 0
        for a, b in zip(exact, err):
            for q in a:
                sa, sb = dict(a[q]), dict(b[q])
                if sa["next_recal"]["start"] != sb["next_recal"]["start"]:
                    changed += 1
                sa["next_recal"] = {k: v for k, v in sa["next_recal"].items() if k != "start"}
                sb["next_recal"] = {k: v for k, v in sb["next_recal"].items() if k != "start"}
                self.assertEqual(sa, sb)
        self.assertGreater(changed, 0)

    def test_served_start_matches_log(self):
        cfg = f.FeedConfig(seed=101, forecast_err_min=30)
        log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=1))
        for r in log[:6]:
            just_before = f.parse_time(r["true_start"]) - timedelta(seconds=1)
            st = f.qpu_state(cfg, r["qpu"], just_before)
            self.assertEqual(st["next_recal"]["start"], r["published_start"])


class OndemandTests(unittest.TestCase):
    """--ondemand-per-day K: unannounced on-demand recals (an ASSUMPTION; default off)."""

    # sha256 of the feed's output before on-demand recals existed (seeds 42, 101-105 x
    # forecast error 0/60 min, 3 days from the epoch: qpu_state every 7 min, forecast_log).
    GOLDEN = ("161c43742f3fa122d5da21eb1cd048f377fa7fe09409819cbac51d9e7b76f194",
              "da7f56990998cc5045c47524d529825d9e504eab392496e72ddec3286dff6491")

    def test_off_is_byte_identical_to_before(self):
        import hashlib
        h1, h2 = hashlib.sha256(), hashlib.sha256()
        for seed in (42, 101, 102, 103, 104, 105):
            for n in (0, 60):
                cfg = f.FeedConfig(seed=seed, forecast_err_min=n)
                t = cfg.epoch
                while t < cfg.epoch + timedelta(days=3):
                    for q in f.qpu_ids(cfg):
                        h1.update(json.dumps(f.qpu_state(cfg, q, t), sort_keys=True).encode())
                    t += timedelta(minutes=7)
                h2.update(json.dumps(f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=3)),
                                     sort_keys=True).encode())
        self.assertEqual((h1.hexdigest(), h2.hexdigest()), self.GOLDEN)
        self.assertEqual(f.FeedConfig().ondemand_per_day, 0)

    def ondemand(self, cfg, days=20):
        log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=days))
        return log, [r for r in log if r["kind"] == "ondemand"]

    def test_one_per_qpu_per_day_40_min_no_overlap(self):
        for seed in (101, 102, 103, 104, 105):
            cfg = f.FeedConfig(seed=seed, ondemand_per_day=1, forecast_err_min=60)
            log, od = self.ondemand(cfg)
            for q in f.qpu_ids(cfg):
                mine = [r for r in od if r["qpu"] == q]
                days = [f._day_index(cfg, f.parse_time(r["true_start"])) for r in mine]
                self.assertEqual(days, list(range(20)), (seed, q))
                for r in mine:
                    s, e = f.parse_time(r["true_start"]), f.parse_time(r["true_end"])
                    self.assertEqual(e - s, timedelta(minutes=cfg.quick_recal_min))
                    self.assertLessEqual(e, f._day_start(cfg, f._day_index(cfg, s)) + f.DAY)
                    day = f._day_index(cfg, s)
                    for d in (day - 1, day, day + 1):
                        for w in f._day_windows(cfg, q, d):   # announced recals and maintenance
                            self.assertTrue(e <= w.start or s >= w.end, (seed, q, r, w))

    def test_marked_unannounced_and_announced_marked(self):
        cfg = f.FeedConfig(seed=101, ondemand_per_day=1)
        log, od = self.ondemand(cfg, days=3)
        self.assertTrue(od)
        for r in od:
            self.assertIs(r["announced"], False)
            self.assertIsNone(r["published_start"])
            self.assertIsNone(r["offset_s"])
        self.assertTrue(all(r["announced"] is True for r in log if r["kind"] != "ondemand"))
        # Off: no field unless asked for; mark_announced adds it without other changes.
        off = f.FeedConfig(seed=101)
        plain = f.forecast_log(off, off.epoch, off.epoch + timedelta(days=3))
        self.assertTrue(all("announced" not in r for r in plain))
        marked = f.forecast_log(off, off.epoch, off.epoch + timedelta(days=3), mark_announced=True)
        self.assertEqual([{k: v for k, v in r.items() if k != "announced"} for r in marked], plain)
        self.assertTrue(all(r["announced"] is True for r in marked))
        # The announced recals are the same with on-demand recals on.
        self.assertEqual([r for r in log if r["kind"] != "ondemand"], marked)

    def test_paused_while_running_but_never_next_recal(self):
        cfg = f.FeedConfig(seed=102, ondemand_per_day=1, forecast_err_min=60)
        log, od = self.ondemand(cfg, days=3)
        announced = {(r["qpu"], r["true_start"]): r for r in log if r["announced"]}
        published = {r["published_start"] for r in announced.values()}
        for r in od:
            s, e = f.parse_time(r["true_start"]), f.parse_time(r["true_end"])
            for t in (s - timedelta(minutes=1), s, s + timedelta(minutes=20), e - timedelta(seconds=1)):
                st = f.qpu_state(cfg, r["qpu"], t)
                if s <= t < e:
                    self.assertEqual(st["status"], "paused")
                    self.assertIn("ondemand", st["status_reason"])
                self.assertNotEqual(st["next_recal"]["start"], r["true_start"])
                self.assertIn(st["next_recal"]["start"], published)
                self.assertNotEqual(st["next_recal"].get("kind"), "ondemand")
        # Outside on-demand windows the served state differs from the off config only in drift
        # (an on-demand recal resets it), never in next_recal or in status.
        off = f.FeedConfig(seed=102, forecast_err_min=60)
        t = cfg.epoch
        while t < cfg.epoch + timedelta(days=2):
            for q in f.qpu_ids(cfg):
                a, b = f.qpu_state(cfg, q, t), f.qpu_state(off, q, t)
                self.assertEqual(a["next_recal"], b["next_recal"])
                if a["status"] != b["status"]:
                    self.assertIn("ondemand", a["status_reason"])
            t += timedelta(minutes=11)

    def test_deterministic_and_seeded(self):
        mk = lambda s: self.ondemand(f.FeedConfig(seed=s, ondemand_per_day=1), days=5)[1]
        self.assertEqual(mk(101), mk(101))
        self.assertNotEqual([r["true_start"] for r in mk(101)], [r["true_start"] for r in mk(102)])

    def test_cli_flag(self):
        import contextlib, io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            f.main(["--seed", "101", "--ondemand-per-day", "1", "--dump-forecast",
                    "2026-01-05T00:00:00Z", "2026-01-06T00:00:00Z"])
        recs = [json.loads(x) for x in buf.getvalue().splitlines()]
        self.assertEqual(sum(r["kind"] == "ondemand" for r in recs), 2)


class OverrideTests(unittest.TestCase):
    """Test-only status override (PUT /qpus/<id>/override), used by the HRES smoke test."""

    cfg = f.FeedConfig(seed=42)
    t = f.FeedConfig.epoch + timedelta(minutes=30)  # seed 42: online then

    def test_no_override_is_unchanged(self):
        self.assertEqual(f.qpu_state(self.cfg, "qpu0", self.t), f.qpu_state(self.cfg, "qpu0", self.t, None))
        self.assertNotIn("status_override", f.qpu_state(self.cfg, "qpu0", self.t))

    def test_paused_override(self):
        base = f.qpu_state(self.cfg, "qpu0", self.t)
        self.assertEqual(base["status"], "online")
        s = f.qpu_state(self.cfg, "qpu0", self.t, {"status": "paused", "status_reason": "smoke test"})
        self.assertEqual((s["status"], s["status_reason"], s["healthy"]), ("paused", "smoke test", True))
        self.assertEqual(s["capacity"]["available_slots"], 0)
        self.assertTrue(s["status_override"])
        # everything else is the model's
        self.assertEqual(s["next_recal"], base["next_recal"])
        self.assertEqual(s["metrics"], base["metrics"])

    def test_offline_override_is_unhealthy(self):
        s = f.qpu_state(self.cfg, "qpu1", self.t, {"status": "offline", "status_reason": ""})
        self.assertEqual((s["status"], s["healthy"]), ("offline", False))
        self.assertIn("forced by override", s["status_reason"])


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cfg = f.FeedConfig(seed=3)
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), f.make_handler(cfg, f.SimClock(cfg)))
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def get(self, path):
        with urllib.request.urlopen(self.base + path) as r:
            return json.load(r)

    def test_list(self):
        body = self.get("/qpus")
        self.assertEqual([q["id"] for q in body["qpus"]], ["qpu0", "qpu1"])

    def test_state_at_is_reproducible(self):
        p = "/qpus/qpu0/state?at=2026-11-03T10:00:00Z"
        self.assertEqual(self.get(p), self.get(p))
        self.assertEqual(self.get(p)["updated_at"], "2026-11-03T10:00:00Z")

    def send(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        with urllib.request.urlopen(req) as r:
            return json.load(r)

    def test_override_put_get_delete(self):
        p = "/qpus/qpu1/state?at=2026-11-01T00:30:00Z"
        before = self.get(p)
        self.assertNotIn("status_override", before)
        r = self.send("PUT", "/qpus/qpu1/override", {"status": "paused", "status_reason": "smoke"})
        self.assertEqual(r["override"], {"status": "paused", "status_reason": "smoke"})
        s = self.get(p)
        self.assertEqual((s["status"], s["status_reason"], s["status_override"]), ("paused", "smoke", True))
        self.assertEqual(self.get("/qpus/qpu1/override")["override"]["status"], "paused")
        self.assertEqual(self.get("/qpus/qpu0/state?at=2026-11-01T00:30:00Z")["status"], before["status"])  # other QPU untouched
        self.send("DELETE", "/qpus/qpu1/override")
        self.assertEqual(self.get(p), before)

    def test_override_rejects_bad_status_and_unknown_qpu(self):
        for path, body, code in (("/qpus/qpu0/override", {"status": "broken"}, 400),
                                 ("/qpus/nope/override", {"status": "paused"}, 404)):
            with self.assertRaises(urllib.error.HTTPError) as e:
                self.send("PUT", path, body)
            self.assertEqual(e.exception.code, code)

    def test_404(self):
        with self.assertRaises(urllib.error.HTTPError) as e:
            self.get("/qpus/nope/state")
        self.assertEqual(e.exception.code, 404)


class AnnounceLeadTests(unittest.TestCase):
    """--announce-lead-min L: a recal is published as next_recal only from true start - L
    (an ASSUMPTION; default unset = as before)."""

    # sha256 of the feed's output before the lead time existed (seeds 42, 101-105 x forecast
    # error 0/60 x on-demand 0/1, 2 days: qpu_state every 7 min, forecast_log with and
    # without mark_announced).
    GOLDEN = ("0e7ba9b0139c0c86f7083600a6db32ab6565e72233b597855b122ad420660ecc",
              "8449d234da86164ee7dd46690e8d2649a30d2272b9e5ecd8f455ec2bb800dcb5")

    def test_unset_is_byte_identical_to_before(self):
        import hashlib
        self.assertIsNone(f.FeedConfig().announce_lead_min)
        h1, h2 = hashlib.sha256(), hashlib.sha256()
        for seed in (42, 101, 102, 103, 104, 105):
            for n in (0, 60):
                for od in (0, 1):
                    cfg = f.FeedConfig(seed=seed, forecast_err_min=n, ondemand_per_day=od)
                    t = cfg.epoch
                    while t < cfg.epoch + timedelta(days=2):
                        for q in f.qpu_ids(cfg):
                            h1.update(json.dumps(f.qpu_state(cfg, q, t), sort_keys=True).encode())
                        t += timedelta(minutes=7)
                    for mark in (False, True):
                        h2.update(json.dumps(f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=2),
                                                            mark_announced=mark), sort_keys=True).encode())
        self.assertEqual((h1.hexdigest(), h2.hexdigest()), self.GOLDEN)

    def test_visible_only_from_true_start_minus_l(self):
        for lead in (30, 120):
            cfg = f.FeedConfig(seed=101, ondemand_per_day=1, announce_lead_min=lead)
            log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=2))
            ann = [r for r in log if r["announced"]]
            self.assertTrue(ann)
            for r in log:
                if not r["announced"]:
                    self.assertIsNone(r["announce_time"])
                    continue
                at, start = f.parse_time(r["announce_time"]), f.parse_time(r["true_start"])
                self.assertEqual(start - at, timedelta(minutes=lead))
                self.assertEqual(r["published_start"], r["true_start"])   # N = 0: exact
                # logged times are truncated to whole seconds (true starts have sub-second
                # parts), so test 1 s either side of the logged announce time
                for dt, visible in ((-timedelta(seconds=1), False), (timedelta(seconds=1), True),
                                    (timedelta(minutes=lead) - timedelta(seconds=1), True)):
                    t = at + dt
                    if t <= cfg.epoch:
                        continue
                    nr = f.qpu_state(cfg, r["qpu"], t)["next_recal"]
                    # just before the announce time the recal isn't next_recal (null, unless an
                    # earlier announced recal on this QPU is still ahead)
                    self.assertEqual(nr is not None and nr["start"] == r["true_start"], visible, (r, dt))

    def test_null_when_nothing_announced(self):
        cfg = f.FeedConfig(seed=101, announce_lead_min=30)
        plain = f.FeedConfig(seed=101)
        nulls = 0
        t = cfg.epoch
        while t < cfg.epoch + timedelta(days=1):
            for q in f.qpu_ids(cfg):
                st, ref = f.qpu_state(cfg, q, t), f.qpu_state(plain, q, t)
                self.assertEqual({k: v for k, v in st.items() if k != "next_recal"},
                                 {k: v for k, v in ref.items() if k != "next_recal"})  # only next_recal changes
                if st["next_recal"] is None:
                    nulls += 1
                else:
                    self.assertEqual(st["next_recal"], ref["next_recal"])
                    start = f.parse_time(ref["next_recal"]["start"])
                    self.assertLessEqual(start - t, timedelta(minutes=30))
            t += timedelta(minutes=5)
        self.assertGreater(nulls, 0)

    def test_ondemand_never_announced(self):
        cfg = f.FeedConfig(seed=102, ondemand_per_day=1, announce_lead_min=120)
        log = f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=2))
        for r in (r for r in log if r["kind"] == "ondemand"):
            for m in (-60, 0, 20):
                nr = f.qpu_state(cfg, r["qpu"], f.parse_time(r["true_start"]) + timedelta(minutes=m))["next_recal"]
                self.assertTrue(nr is None or nr["start"] != r["true_start"])

    def test_needs_exact_forecast(self):
        with self.assertRaises(ValueError):
            f.FeedConfig(forecast_err_min=60, announce_lead_min=30)
        with self.assertRaises(ValueError):
            f.FeedConfig(announce_lead_min=-1)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            f.main(["--forecast-err-min", "60", "--announce-lead-min", "30", "--dump-forecast",
                    "2026-11-01T00:00:00Z", "2026-11-01T01:00:00Z"])

    def test_dump_forecast_cli(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            f.main(["--seed", "101", "--announce-lead-min", "120", "--dump-forecast",
                    "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"])
        recs = [json.loads(l) for l in out.getvalue().splitlines()]
        self.assertTrue(recs and all("announce_time" in r for r in recs))


class NullNextRecalConsumerTests(unittest.TestCase):
    """With a lead time, next_recal can be null: the HTTP feed serves it, and the HRES
    plugin's status shim (cluster/config/26.11/hres/qrmi.lua, PY_STATUS) still reports the
    QPU's status. predictive.py and make_reservations.py are tested in policy/."""

    @classmethod
    def setUpClass(cls):
        cfg = f.FeedConfig(seed=101, announce_lead_min=30)   # at the epoch nothing is announced yet
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), f.make_handler(cfg, f.SimClock(cfg)))
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def test_http_serves_null(self):
        with urllib.request.urlopen(self.base + "/qpus/qpu0/state") as r:
            st = json.load(r)
        self.assertIsNone(st["next_recal"])
        self.assertEqual(st["status"], "online")
        with urllib.request.urlopen(self.base + "/qpus") as r:
            self.assertTrue(all(q["next_recal"] is None for q in json.load(r)["qpus"]))

    def test_hres_shim_status_script(self):
        import re
        import subprocess
        from pathlib import Path
        lua = (Path(__file__).resolve().parent.parent / "cluster/config/26.11/hres/qrmi.lua").read_text()
        script = re.search(r"local PY_STATUS = \[\[\n(.*?)\]\]", lua, re.S).group(1)
        out = subprocess.run(["python3", "-c", script, self.base, "qpu0"], capture_output=True, text=True,
                             timeout=10).stdout
        self.assertIn("status=online", out)
        self.assertIn("available_slots=1", out)
        self.assertNotIn("error=", out)

    def test_compose_passes_unset_as_none(self):
        self.assertIsNone(f._opt_float("none"))
        self.assertIsNone(f._opt_float(""))
        self.assertEqual(f._opt_float("30"), 30.0)


class DriftTests(unittest.TestCase):
    """--drift-rate-per-h R: calibration drift and drift-triggered recals (ASSUMPTIONS; default off)."""

    # sha256 of the feed's output before drift existed (seeds 42, 101-105 x (forecast error,
    # on-demand, lead) in {(0,0,-), (60,0,-), (0,1,-), (60,1,-), (0,0,30), (0,1,120)}, 2 days:
    # qpu_state every 7 min, forecast_log with and without mark_announced).
    GOLDEN = ("272f4776f69bc64a2b597baf7291dac2b0843e84fd5aacebd8d832fea0fa87dc",
              "d70a8465dc7ff74d4f98464167df333680727e26f9992ab994113981101257e4")
    DAYS = 100

    @staticmethod
    def cfg(seed=101, **kw):
        return f.FeedConfig(seed=seed, **{"drift_rate_per_h": 0.07, **kw})

    def test_off_is_byte_identical_to_before(self):
        import hashlib
        self.assertIsNone(f.FeedConfig().drift_rate_per_h)
        h1, h2 = hashlib.sha256(), hashlib.sha256()
        for seed in (42, 101, 102, 103, 104, 105):
            for n, od, lead in ((0, 0, None), (60, 0, None), (0, 1, None), (60, 1, None), (0, 0, 30), (0, 1, 120)):
                cfg = f.FeedConfig(seed=seed, forecast_err_min=n, ondemand_per_day=od, announce_lead_min=lead)
                t = cfg.epoch
                while t < cfg.epoch + timedelta(days=2):
                    for q in f.qpu_ids(cfg):
                        h1.update(json.dumps(f.qpu_state(cfg, q, t), sort_keys=True).encode())
                    t += timedelta(minutes=7)
                for mark in (False, True):
                    h2.update(json.dumps(f.forecast_log(cfg, cfg.epoch, cfg.epoch + timedelta(days=2),
                                                        mark_announced=mark), sort_keys=True).encode())
        self.assertEqual((h1.hexdigest(), h2.hexdigest()), self.GOLDEN)
        cfg = f.FeedConfig(seed=101)
        self.assertIsNone(f.error_ratio(cfg, "qpu0", cfg.epoch))
        self.assertEqual(f.drift_windows(cfg, "qpu0", cfg.epoch, cfg.epoch + timedelta(days=3)), [])

    def test_needs_no_ondemand_forecast_error_or_lead(self):
        for kw in ({"ondemand_per_day": 1}, {"forecast_err_min": 60}, {"announce_lead_min": 30},
                   {"drift_rate_per_h": 0}, {"drift_sigma": -0.1}, {"drift_threshold": 0}):
            with self.assertRaises(ValueError, msg=kw):
                self.cfg(**kw)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            f.main(["--drift-rate-per-h", "0.07", "--ondemand-per-day", "1", "--dump-forecast",
                    "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"])

    def test_publish_flag_controls_the_drift_key(self):
        on, off = self.cfg(), self.cfg(drift_publish=False)
        t = on.epoch + timedelta(hours=7, minutes=13)
        st = f.qpu_state(on, "qpu0", t)
        self.assertEqual(st["drift"]["trigger_ratio"], 1.5)
        self.assertAlmostEqual(st["drift"]["error_ratio"], f.error_ratio(on, "qpu0", t), delta=0.15)
        self.assertNotIn("drift", f.qpu_state(off, "qpu0", t))
        # Hiding the reading changes nothing else.
        self.assertEqual({k: v for k, v in st.items() if k != "drift"}, f.qpu_state(off, "qpu0", t))

    def test_drift_recals_never_overlap_and_fit_their_segment(self):
        for seed in (101, 102, 103, 104, 105):
            cfg = self.cfg(seed)
            for q in f.qpu_ids(cfg):
                t0, t1 = cfg.epoch, cfg.epoch + timedelta(days=self.DAYS)
                dw = f.drift_windows(cfg, q, t0, t1)
                self.assertGreater(len(dw), 0)
                other = [w for d in range(-1, self.DAYS + 1) for w in f._day_windows(cfg, q, d)]
                allw = sorted(dw + other, key=lambda w: w.start)
                for a, b in zip(allw, allw[1:]):
                    if "drift" in (a.kind, b.kind):
                        self.assertLessEqual(a.end, b.start, (seed, q, a, b))
                for w in dw:
                    self.assertEqual(w.kind, "drift")
                    self.assertEqual(w.end - w.start, timedelta(minutes=cfg.quick_recal_min))
                    self.assertEqual(w.start.microsecond, 0)
                    # It starts when the noise-free ratio reaches 1 + T (start is rounded up to a second).
                    self.assertAlmostEqual(f.error_ratio(cfg, q, w.start), 1 + cfg.drift_threshold, delta=1e-3)

    def test_ratio_resets_at_every_recal_end(self):
        cfg = self.cfg(102)
        t0 = cfg.epoch
        ends = [w.end for w in f.drift_windows(cfg, "qpu1", t0, t0 + timedelta(days=10))]
        ends += [w.end for d in range(10) for w in f._day_windows(cfg, "qpu1", d) if w.kind != "maintenance"]
        for e in ends:
            self.assertEqual(f.error_ratio(cfg, "qpu1", e), 1.0)
            self.assertGreater(f.error_ratio(cfg, "qpu1", e - timedelta(minutes=1)), 1.0)
            self.assertGreater(f.error_ratio(cfg, "qpu1", e + timedelta(hours=1)), 1.0)

    def test_deterministic_and_independent_of_query_order(self):
        import random
        cfg = self.cfg(103)
        times = [cfg.epoch + timedelta(minutes=37 * i) for i in range(400)]
        fwd = [(f.error_ratio(cfg, "qpu0", t), f.qpu_state(cfg, "qpu0", t)) for t in times]
        f._drift_windows.cache_clear(); f._day_windows.cache_clear()
        order = list(range(len(times)))
        random.Random(5).shuffle(order)
        back = {i: (f.error_ratio(cfg, "qpu0", times[i]), f.qpu_state(cfg, "qpu0", times[i])) for i in order}
        self.assertEqual(fwd, [back[i] for i in range(len(times))])

    def test_segments_across_day_boundaries(self):
        """Querying day by day finds the same drift recals as one long query, including ones
        whose segment began on the previous simulated day."""
        cfg = self.cfg(104)
        t0 = cfg.epoch
        whole = f.drift_windows(cfg, "qpu0", t0, t0 + timedelta(days=30))
        daily = [w for d in range(30) for w in f.drift_windows(cfg, "qpu0", t0 + d * f.DAY, t0 + (d + 1) * f.DAY)]
        self.assertEqual(whole, daily)
        # At least one drift recal whose segment started before midnight: the ratio just after
        # midnight, looked up alone, uses the previous day's recal end.
        crossing = [w for w in whole if f._day_index(cfg, w.start) > 0 and
                    f._last_recal_end(f._windows_around(cfg, "qpu0", w.start), w.start).date() < w.start.date()]
        self.assertTrue(crossing)

    def test_status_next_recal_and_forecast_log(self):
        hid, ann = self.cfg(105), self.cfg(105, drift_announce=True)
        t0 = hid.epoch
        dw = f.drift_windows(hid, "qpu0", t0, t0 + timedelta(days=5))
        self.assertTrue(dw)
        w = dw[0]
        mid = w.start + timedelta(minutes=10)
        st = f.qpu_state(hid, "qpu0", mid)
        self.assertEqual(st["status"], "paused")
        self.assertIn("drift recalibration", st["status_reason"])
        before = w.start - timedelta(minutes=5)
        self.assertNotEqual((f.qpu_state(hid, "qpu0", before)["next_recal"] or {}).get("kind"), "drift")
        self.assertEqual(f.qpu_state(ann, "qpu0", before)["next_recal"]["kind"], "drift")
        self.assertEqual(f.qpu_state(ann, "qpu0", before)["next_recal"]["start"], f._iso(w.start))
        # Same recals either way; only the published fields differ.
        self.assertEqual(f.drift_windows(ann, "qpu0", t0, t0 + timedelta(days=5)), dw)
        for cfg, announced in ((hid, False), (ann, True)):
            log = f.forecast_log(cfg, t0, t0 + timedelta(days=5))
            dr = [r for r in log if r["kind"] == "drift" and r["qpu"] == "qpu0"]
            self.assertEqual([r["true_start"] for r in dr], [f._iso(x.start) for x in dw])
            self.assertTrue(all(r["announced"] is announced for r in dr))
            self.assertTrue(all(r["announced"] is True for r in log if r["kind"] != "drift"))
            self.assertEqual(dr[0]["published_start"], f._iso(w.start) if announced else None)

    def test_cli_dump_includes_drift_recals(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            f.main(["--seed", "101", "--drift-rate-per-h", "0.07", "--drift-publish", "0",
                    "--dump-forecast", "2026-11-01T00:00:00Z", "2026-11-04T00:00:00Z"])
        kinds = [json.loads(l)["kind"] for l in buf.getvalue().splitlines()]
        self.assertIn("drift", kinds)


if __name__ == "__main__":
    unittest.main()
