#!/usr/bin/env python3
"""Simulated QPU calibration feed.

Everything this service returns is SIMULATED. No real hardware is involved.

Serves JSON over HTTP so that Slurm hooks and workflow managers can read
per-QPU state:

    GET /qpus                 -> list of QPU ids plus a state snapshot for each
    GET /qpus/<id>/state      -> state for one QPU
    GET /healthz              -> {"ok": true}
    PUT /qpus/<id>/override   -> force status (test only), body {"status", "status_reason"}
    DELETE /qpus/<id>/override -> back to the seeded model

Both /qpus endpoints accept ?at=<ISO-8601 UTC time> to read state at a fixed
moment instead of "now", which makes queries reproducible.

State is a pure function of (seed, qpu id, simulated time). Two feeds started
with the same --seed and --epoch return identical JSON for the same `at`.

Model (see feed/README.md for the sources behind the defaults):
  * Every QPU runs a full recalibration once per simulated day (default 100 min)
    and quick recalibrations every few hours (default 40 min). While a recal
    runs, status is "paused".
  * Rare maintenance windows make a QPU "offline".
  * Each day's post-calibration quality is an AR(1) draw with phi ~0.15, so a
    score from yesterday's calibration says little about today's (lag-1 ACF
    0.10-0.20).
  * Between recals, errors grow and T1 decays with time since the last recal.
  * Forecast error (--forecast-err-min N, default 0): each recal's published
    next_recal.start is its true start plus a seeded offset uniform in [-N, +N]
    minutes. The recal itself (status "paused") still happens at the true start.
    With N = 0 no offset is drawn and the output is exactly the same as before.
  * On-demand recals (--ondemand-per-day K, default 0): K unannounced recals per
    QPU per simulated day (kind "ondemand", quick_recal_min long), at a seeded time in
    the free time between announced windows, never overlapping them. While one runs the
    status is "paused" like any recal, but it is never published: next_recal skips it
    (even while it runs) and forecast_log() marks it announced=false. With K = 0 the
    output is exactly the same as before. The rate and placement are ASSUMPTIONS.
  * Announcement lead time (--announce-lead-min L, default unset = every recal is
    published as soon as it is the next one, as before): an announced recal becomes
    visible as next_recal only from true_start - L on; before that, if no recal is
    announced for the QPU, next_recal is null. On-demand recals stay unannounced.
    forecast_log() adds "announce_time" only when L is set. Only for forecast error
    N = 0 (a shifted published start and a lead time would need a rule for which one the
    lead counts from). With L unset the output is exactly the same as before. L is an
    ASSUMPTION.
  * Calibration drift (--drift-rate-per-h R, default unset = off; R, --drift-sigma S,
    --drift-threshold T and the reading noise are ASSUMPTIONS): between recals an error
    ratio grows as 1 + rate * hours since the last recal, with a new rate R * exp(S * z) per
    segment. When it reaches 1 + T before the next announced recal, an unannounced drift
    recal (kind "drift", quick_recal_min long, status "paused") starts and resets it. With
    --drift-publish 1 (default) the state carries "drift": {"error_ratio": noisy reading,
    "trigger_ratio": 1 + T}; with 0 the key is absent. --drift-announce 1 publishes drift
    recals as announced recals. Only with --ondemand-per-day 0, --forecast-err-min 0 and no
    lead time. With drift off the output is exactly the same as before.

Stdlib only. Python 3.9+.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DAY = timedelta(days=1)


@dataclass(frozen=True)
class FeedConfig:
    seed: int = 0
    n_qpus: int = 2
    epoch: datetime = datetime(2026, 11, 1, tzinfo=timezone.utc)
    # Simulated seconds per wall-clock second. 1 = real time.
    speed: float = 1.0
    quick_recal_min: int = 40
    full_recal_min: int = 100
    # A quick recal starts this many hours after the previous recal ends.
    quick_every_h: float = 6.0
    # AR(1) coefficient for day-to-day calibration quality.
    day_phi: float = 0.15
    # Per-day probability of a maintenance window (status "offline").
    p_offline_per_day: float = 0.05
    # Baseline medians across qubits (illustrative, not tied to any device).
    t1_us: float = 250.0
    readout_err: float = 0.012
    gate_err_1q: float = 2.5e-4
    # Capacity reported in the QRMI-shaped fields (max_slots / available_slots).
    slots: int = 1
    # Forecast error: published next_recal.start = true start + U(-N, +N) minutes.
    forecast_err_min: float = 0.0
    # Unannounced on-demand recals per QPU per simulated day (assumption; 0 = off).
    ondemand_per_day: int = 0
    # Announcement lead time in minutes (assumption; None = off, published as before).
    announce_lead_min: float | None = None
    # Calibration drift (all ASSUMPTIONS; drift_rate_per_h None = off, the rest is then ignored).
    # Median growth per hour of an error ratio since the last recal; each segment between
    # recals draws its own rate, rate = R * exp(sigma * z).
    drift_rate_per_h: float | None = None
    drift_sigma: float = 0.5
    # A drift recal is triggered when the noise-free ratio 1 + rate * age_h reaches 1 + T.
    drift_threshold: float = 0.5
    # Publish {"drift": {"error_ratio", "trigger_ratio"}} in the state (False: key absent).
    drift_publish: bool = True
    # Publish drift recals as normal announced recals (next_recal, forecast_log announced).
    drift_announce: bool = False

    def __post_init__(self):
        if self.announce_lead_min is not None:
            if self.announce_lead_min < 0:
                raise ValueError("announce_lead_min must be >= 0")
            if self.forecast_err_min:
                raise ValueError("announce_lead_min needs forecast_err_min = 0")
        if self.drift_rate_per_h is not None:
            if not self.drift_rate_per_h > 0 or self.drift_sigma < 0 or not self.drift_threshold > 0:
                raise ValueError("drift needs drift_rate_per_h > 0, drift_sigma >= 0, drift_threshold > 0")
            if self.ondemand_per_day or self.forecast_err_min or self.announce_lead_min is not None:
                raise ValueError("drift needs ondemand_per_day = 0, forecast_err_min = 0 and "
                                 "announce_lead_min unset")


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    kind: str  # "quick" | "full" | "maintenance"

    @property
    def duration_min(self) -> int:
        return round((self.end - self.start).total_seconds() / 60)


def _rng(cfg: FeedConfig, *key: object) -> random.Random:
    """Deterministic RNG for a (seed, key...) tuple, stable across runs and platforms."""
    raw = "|".join([str(cfg.seed), *map(str, key)]).encode()
    return random.Random(int.from_bytes(hashlib.sha256(raw).digest()[:8], "big"))


def qpu_ids(cfg: FeedConfig) -> list[str]:
    return [f"qpu{i}" for i in range(cfg.n_qpus)]


def _day_index(cfg: FeedConfig, t: datetime) -> int:
    return math.floor((t - cfg.epoch) / DAY)


def _day_start(cfg: FeedConfig, day: int) -> datetime:
    return cfg.epoch + day * DAY


@lru_cache(maxsize=4096)
def _day_windows(cfg: FeedConfig, qpu: str, day: int) -> tuple[Window, ...]:
    """Recal and maintenance windows that start on a given simulated day."""
    r = _rng(cfg, qpu, "schedule", day)
    d0 = _day_start(cfg, day)
    windows: list[Window] = []

    # Full recal once a day at a per-QPU hour (stable across days), +-15 min jitter.
    full_hour = _rng(cfg, qpu, "full_hour").uniform(1.0, 5.0)
    full_start = d0 + timedelta(hours=full_hour, minutes=r.uniform(-15, 15))
    full_end = full_start + timedelta(minutes=cfg.full_recal_min)
    windows.append(Window(full_start, full_end, "full"))

    # Quick recals every `quick_every_h` after the full one, until the day ends.
    t = full_end
    while True:
        start = t + timedelta(hours=cfg.quick_every_h, minutes=r.uniform(-20, 20))
        if start >= d0 + DAY:
            break
        end = start + timedelta(minutes=cfg.quick_recal_min)
        windows.append(Window(start, end, "quick"))
        t = end

    # Occasional maintenance outage (1-3 h), placed after the full recal.
    if r.random() < cfg.p_offline_per_day:
        start = full_end + timedelta(hours=r.uniform(1, 18))
        windows.append(Window(start, start + timedelta(hours=r.uniform(1, 3)), "maintenance"))

    return tuple(sorted(windows, key=lambda w: w.start))


def forecast_offset_s(cfg: FeedConfig, qpu: str, w: Window) -> int:
    """Seeded forecast error for one recal, in whole seconds (published - true start).

    offset = u * N with u ~ U(-1, 1) drawn from an RNG keyed by (seed, qpu, the recal's
    true start), so it doesn't depend on query order, and changing N rescales the same
    draws instead of reshuffling them. N = 0 returns 0 without drawing.
    """
    n = cfg.forecast_err_min
    if not n:
        return 0
    u = _rng(cfg, qpu, "forecast", _iso(w.start)).uniform(-1.0, 1.0)
    return round(u * n * 60)


def published_start(cfg: FeedConfig, qpu: str, w: Window) -> datetime:
    """next_recal.start as published: the true start plus the forecast offset."""
    return w.start + timedelta(seconds=forecast_offset_s(cfg, qpu, w))


def _ceil_s(t: datetime) -> datetime:
    return t if not t.microsecond else t.replace(microsecond=0) + timedelta(seconds=1)


@lru_cache(maxsize=4096)
def _ondemand_windows(cfg: FeedConfig, qpu: str, day: int) -> tuple[Window, ...]:
    """Unannounced on-demand recals on a simulated day (none unless ondemand_per_day > 0).

    Each is quick_recal_min long and starts at a seeded time, uniform over the moments
    in [day start, day end - duration] where it overlaps no announced recal or
    maintenance window (of this or the adjacent days) and no earlier on-demand recal.
    It ends within the day, so on-demand recals of adjacent days can't overlap. Seeded
    by (seed, qpu, "ondemand", day), a stream separate from the announced schedule's.
    """
    if cfg.ondemand_per_day <= 0:
        return ()
    d0, dur = _day_start(cfg, day), timedelta(minutes=cfg.quick_recal_min)
    busy = sorted((w.start, w.end) for d in (day - 1, day, day + 1) for w in _day_windows(cfg, qpu, d))
    r = _rng(cfg, qpu, "ondemand", day)
    placed: list[Window] = []
    for _ in range(cfg.ondemand_per_day):
        # Start ranges [a, b] where a window of length dur fits between busy blocks and
        # ends by the end of the day (a zero-length block at the day's end closes it).
        blocks = sorted(busy + [(w.start, w.end) for w in placed] + [(d0 + DAY, d0 + DAY)])
        free, cur = [], d0
        for s, e in blocks:
            s = min(s, d0 + DAY)
            if s - cur >= dur:
                free.append((cur, s - dur))
            cur = max(cur, e)
            if cur >= d0 + DAY:
                break
        # Whole-second starts (the log prints seconds), kept inside each range.
        free = [(_ceil_s(a), b.replace(microsecond=0)) for a, b in free]
        free = [(a, b) for a, b in free if b >= a]
        total = sum((b - a).total_seconds() for a, b in free)
        if not free or total <= 0:
            break
        x = r.uniform(0, total)
        for a, b in free:
            span = (b - a).total_seconds()
            if x <= span:
                start = a + timedelta(seconds=math.floor(x))
                break
            x -= span
        placed.append(Window(start, start + dur, "ondemand"))
    return tuple(sorted(placed, key=lambda w: w.start))


ANNOUNCED_KINDS = ("quick", "full")


def _segment_rate(cfg: FeedConfig, qpu: str, seg_start: datetime) -> float:
    """Drift rate (per hour) of the segment that starts at seg_start (the end of a recal).

    R * exp(sigma * z), z ~ N(0, 1) from an RNG keyed by (seed, qpu, "drift_rate", the
    segment start), so it doesn't depend on query order."""
    z = _rng(cfg, qpu, "drift_rate", seg_start.isoformat()).gauss(0, 1)
    return cfg.drift_rate_per_h * math.exp(cfg.drift_sigma * z)


@lru_cache(maxsize=4096)
def _drift_windows(cfg: FeedConfig, qpu: str, day: int) -> tuple[Window, ...]:
    """Drift recals in the segments that follow the announced recals starting on `day`.

    A segment runs from the end of an announced recal A to the start of the next announced
    recal B. In it the error ratio is 1 + rate * age_h (rate from _segment_rate); a drift
    recal (kind "drift", quick_recal_min long) starts at the crossing time c, where the
    ratio reaches 1 + T, if c + duration <= B.start and it overlaps no maintenance window.
    Its end starts a new segment (new rate), and so on. If it doesn't fit, B comes first and
    resets the error. Empty unless drift is on.
    """
    if cfg.drift_rate_per_h is None:
        return ()
    dur = timedelta(minutes=cfg.quick_recal_min)
    near = [w for d in (day - 1, day, day + 1, day + 2) for w in _day_windows(cfg, qpu, d)]
    announced = sorted((w for w in near if w.kind in ANNOUNCED_KINDS), key=lambda w: w.start)
    maint = [w for w in near if w.kind == "maintenance"]
    out: list[Window] = []
    for a in (w for w in _day_windows(cfg, qpu, day) if w.kind in ANNOUNCED_KINDS):
        nxt = next((b for b in announced if b.start > a.start), None)
        if nxt is None or nxt.start <= a.end:
            continue
        s = a.end
        while True:
            c = _ceil_s(s + timedelta(hours=cfg.drift_threshold / _segment_rate(cfg, qpu, s)))
            e = c + dur
            if e > nxt.start or any(m.start < e and c < m.end for m in maint):
                break
            out.append(Window(c, e, "drift"))
            s = e
    return tuple(sorted(out, key=lambda w: w.start))


def drift_windows(cfg: FeedConfig, qpu: str, t0: datetime, t1: datetime) -> list[Window]:
    """Drift recals of one QPU that start in [t0, t1) (empty unless drift is on)."""
    seen, out = set(), []
    for day in range(_day_index(cfg, t0) - 2, _day_index(cfg, t1) + 1):
        for w in _drift_windows(cfg, qpu, day):
            if t0 <= w.start < t1 and w.start not in seen:
                seen.add(w.start)
                out.append(w)
    return sorted(out, key=lambda w: w.start)


def error_ratio(cfg: FeedConfig, qpu: str, t: datetime) -> float | None:
    """Ground truth: the noise-free drift error ratio at t (None unless drift is on).

    1 + rate * hours since the most recent finished recal (announced or drift), with the
    rate of the segment that recal's end started. It keeps growing while a recal runs and
    drops back to 1 at the recal's end. Quality metrics use this, never the noisy reading."""
    if cfg.drift_rate_per_h is None:
        return None
    last = _last_recal_end(_windows_around(cfg, qpu, t), t)
    if last is None:
        return 1.0
    return 1 + _segment_rate(cfg, qpu, last) * (t - last).total_seconds() / 3600


DRIFT_READ_NOISE = 0.02   # ASSUMED relative noise of the published error-ratio reading


def drift_reading(cfg: FeedConfig, qpu: str, t: datetime) -> dict:
    """The published drift field: a noisy reading of error_ratio (relative noise
    DRIFT_READ_NOISE, new RNG stream keyed by (seed, qpu, "drift_reading", feed minute))
    and the trigger ratio 1 + T."""
    tick = math.floor((t - cfg.epoch).total_seconds() / 60)
    noise = _rng(cfg, qpu, "drift_reading", tick).gauss(0, DRIFT_READ_NOISE)
    return {"error_ratio": round(error_ratio(cfg, qpu, t) * (1 + noise), 4),
            "trigger_ratio": round(1 + cfg.drift_threshold, 4)}


def announce_time(cfg: FeedConfig, w: Window) -> datetime | None:
    """When an announced recal becomes visible as next_recal: true start - L with
    announce_lead_min = L; None (as soon as it is the next recal) when L is unset."""
    if cfg.announce_lead_min is None:
        return None
    return w.start - timedelta(minutes=cfg.announce_lead_min)


def forecast_log(cfg: FeedConfig, t0: datetime, t1: datetime, mark_announced: bool = False) -> list[dict]:
    """Every recal starting in [t0, t1): true start, published start, offset (simulated).

    With on-demand recals enabled (or mark_announced=True), each entry also has
    "announced": announced recals True, on-demand ones False with no published start
    or offset (they are never published). With both off the output is unchanged.
    With announce_lead_min set, each entry also has "announce_time": true start - L for
    announced recals, None for on-demand ones.
    """
    mark = mark_announced or cfg.ondemand_per_day > 0 or cfg.drift_rate_per_h is not None
    out = []
    for qpu in qpu_ids(cfg):
        # Drift recals (only with drift on): announced like any recal with drift_announce,
        # otherwise unannounced like on-demand ones.
        for w in drift_windows(cfg, qpu, t0, t1):
            pub = cfg.drift_announce
            out.append({"qpu": qpu, "kind": w.kind, "true_start": _iso(w.start),
                        "published_start": _iso(w.start) if pub else None, "true_end": _iso(w.end),
                        "offset_s": 0 if pub else None, "offset_min": 0.0 if pub else None,
                        "forecast_err_min": cfg.forecast_err_min, "simulated": True, "announced": bool(pub)})
        seen = set()
        for day in range(_day_index(cfg, t0), _day_index(cfg, t1) + 1):
            for w in _day_windows(cfg, qpu, day):
                if w.kind == "maintenance" or not (t0 <= w.start < t1) or w.start in seen:
                    continue
                seen.add(w.start)
                off = forecast_offset_s(cfg, qpu, w)
                rec = {"qpu": qpu, "kind": w.kind, "true_start": _iso(w.start),
                       "published_start": _iso(w.start + timedelta(seconds=off)),
                       "true_end": _iso(w.end), "offset_s": off,
                       "offset_min": round(off / 60, 2),
                       "forecast_err_min": cfg.forecast_err_min, "simulated": True}
                if mark:
                    rec["announced"] = True
                if cfg.announce_lead_min is not None:
                    rec["announce_time"] = _iso(announce_time(cfg, w))
                out.append(rec)
            for w in _ondemand_windows(cfg, qpu, day):
                if t0 <= w.start < t1:
                    out.append({"qpu": qpu, "kind": w.kind, "true_start": _iso(w.start),
                                "published_start": None, "true_end": _iso(w.end), "offset_s": None,
                                "offset_min": None, "forecast_err_min": cfg.forecast_err_min,
                                "announced": False, "simulated": True}
                               | ({"announce_time": None} if cfg.announce_lead_min is not None else {}))
    return sorted(out, key=lambda r: (r["true_start"], r["qpu"]))


def _windows_around(cfg: FeedConfig, qpu: str, t: datetime) -> list[Window]:
    day = _day_index(cfg, t)
    out: list[Window] = []
    for d in (day - 1, day, day + 1):
        out.extend(_day_windows(cfg, qpu, d))
        out.extend(_ondemand_windows(cfg, qpu, d))   # empty unless ondemand_per_day > 0
    for d in (day - 2, day - 1, day, day + 1):
        out.extend(_drift_windows(cfg, qpu, d))      # empty unless drift is on
    return sorted(out, key=lambda w: w.start)


_BURN_IN_DAYS = 20
_quality_memo: dict[tuple, dict[int, float]] = {}


def _day_quality(cfg: FeedConfig, qpu: str, day: int) -> float:
    """AR(1) z-score of calibration quality on `day` (0 = typical, >0 = worse).

    The series starts from a burn-in before day 0 and is extended forward, so it
    is stationary and any day can be asked for. Values are memoized per series.
    """
    phi = cfg.day_phi
    innov = math.sqrt(1 - phi * phi)
    first = -_BURN_IN_DAYS
    if day < first:  # far past: start a fresh burn-in just for that day
        first = day - _BURN_IN_DAYS
    memo = _quality_memo.setdefault((cfg, qpu, first), {})
    if not memo:
        memo[first] = _rng(cfg, qpu, "q", first).gauss(0, 1)
    d = max(memo)
    while d < day:
        d += 1
        memo[d] = phi * memo[d - 1] + innov * _rng(cfg, qpu, "q", d).gauss(0, 1)
    return memo[day]


def _last_recal_end(windows: list[Window], t: datetime) -> datetime | None:
    """End time of the most recent finished recal (quick or full)."""
    ended = [w for w in windows if w.kind != "maintenance" and w.end <= t]
    return ended[-1].end if ended else None


OVERRIDE_STATUSES = ("online", "paused", "offline")


def qpu_state(cfg: FeedConfig, qpu: str, t: datetime, override: dict | None = None) -> dict:
    """State of one QPU at simulated time t.

    override (test only, set through PUT /qpus/<id>/override): {"status", "status_reason"}
    replaces the modelled status and reason; healthy and capacity follow from it as usual,
    and the response gains "status_override": true. Without an override the result is
    exactly the seeded model's.
    """
    if qpu not in qpu_ids(cfg):
        raise KeyError(qpu)
    windows = _windows_around(cfg, qpu, t)

    status, reason = "online", "calibrated (simulated)"
    for w in windows:
        if w.start <= t < w.end:
            if w.kind == "maintenance":
                status, reason = "offline", "maintenance window (simulated)"
            else:
                status, reason = "paused", f"{w.kind} recalibration in progress (simulated)"
            break

    # Only announced recals are published: on-demand ones are never next_recal, drift recals
    # only with drift_announce.
    hidden = ("maintenance", "ondemand") + (() if cfg.drift_announce else ("drift",))
    upcoming = next(w for w in windows if w.kind not in hidden and w.start > t)
    # With a lead time, the next recal is published only from true start - L on.
    at = announce_time(cfg, upcoming)
    if at is not None and t < at:
        upcoming = None

    # Quality: today's AR(1) draw, set by the most recent full recal.
    fulls = [w for w in windows if w.kind == "full" and w.end <= t]
    cal_day = _day_index(cfg, fulls[-1].start) if fulls else _day_index(cfg, t) - 1
    z = _day_quality(cfg, qpu, cal_day)

    # Drift: hours since the most recent finished recal (quick or full).
    last_end = _last_recal_end(windows, t)
    age_h = max(0.0, (t - last_end).total_seconds() / 3600) if last_end else 0.0

    # Small per-tick noise so the numbers move between reads. Tick = 1 sim minute.
    tick = math.floor((t - cfg.epoch).total_seconds() / 60)
    n = _rng(cfg, qpu, "noise", tick)

    quality = math.exp(0.15 * z)  # >1 means worse than baseline
    t1_drift = 1 - math.exp(-0.02 * age_h)  # fractional T1 loss since last recal
    readout_drift = 0.03 * age_h            # fractional readout-error growth
    gate_drift = 0.05 * age_h               # fractional 1q-gate-error growth
    t1 = cfg.t1_us / quality * (1 - t1_drift) * (1 + n.gauss(0, 0.01))
    readout = cfg.readout_err * quality * (1 + readout_drift) * (1 + n.gauss(0, 0.02))
    gate = cfg.gate_err_1q * quality * (1 + gate_drift) * (1 + n.gauss(0, 0.02))
    # ASSUMED summary: mean fractional degradation of the three metrics versus their
    # noise-free post-recal values. 0 right after a recal, rising with time since it.
    # It is a deterministic function of time since the last recalibration and carries no
    # information beyond that: it does not reflect day-to-day calibration quality (the
    # AR(1) factor above). Policies that need quality should read metrics{} directly.
    drift_score = (t1_drift + readout_drift + gate_drift) / 3

    if override:
        status = override["status"]
        reason = override.get("status_reason") or f"{status}: forced by override (simulated)"

    # QRMI ResourceStatus-shaped fields (what the Slurm HRES plugin consumes).
    healthy = status != "offline"
    available = cfg.slots if status == "online" else 0

    return {
        "id": qpu,
        "status": status,
        "status_reason": reason,
        "next_recal": None if upcoming is None else {
            "start": _iso(published_start(cfg, qpu, upcoming)),
            "kind": upcoming.kind,
            "duration_min": upcoming.duration_min,
        },
        "metrics": {
            "t1_us": round(t1, 1),
            "readout_err": round(readout, 5),
            "gate_err_1q": round(gate, 7),
        },
        "drift_score": round(drift_score, 4),
        # QRMI ResourceStatus shape (qrmi src/models/resource_status.rs). busy is always
        # False and pending_job_count None: the feed doesn't track jobs or queues.
        "healthy": healthy,
        "busy": False,
        "capacity": {"available_slots": available, "max_slots": cfg.slots},
        "pending_job_count": None,
        # Flat copies matching the HRES plugin's status cache keys (qrmi_hres.lua).
        "available": available,
        "max": cfg.slots,
        "reason": reason,
        "updated_at": _iso(t),
        "simulated": True,
    } | ({"status_override": True} if override else {}) | (
        {"drift": drift_reading(cfg, qpu, t)} if cfg.drift_rate_per_h is not None and cfg.drift_publish else {})


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_time(s: str) -> datetime:
    t = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


class SimClock:
    """Maps wall-clock time to simulated time: epoch + speed * elapsed."""

    def __init__(self, cfg: FeedConfig):
        self.cfg = cfg
        self.wall_start = datetime.now(timezone.utc)

    def now(self) -> datetime:
        elapsed = datetime.now(timezone.utc) - self.wall_start
        return self.cfg.epoch + elapsed * self.cfg.speed


_STATE_PATH = re.compile(r"^/qpus/([^/]+)/state/?$")
_OVERRIDE_PATH = re.compile(r"^/qpus/([^/]+)/override/?$")


def make_handler(cfg: FeedConfig, clock: SimClock):
    overrides: dict[str, dict] = {}  # qpu id -> {"status", "status_reason"}; test only

    class Handler(BaseHTTPRequestHandler):
        server_version = "SimCalibrationFeed/0.1"

        def log_message(self, fmt, *args):  # quieter default logging
            sys.stderr.write("feed: " + fmt % args + "\n")

        def _send(self, code: int, body: dict) -> None:
            data = json.dumps(body, indent=2).encode() + b"\n"
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            url = urlparse(self.path)
            q = parse_qs(url.query)
            try:
                t = parse_time(q["at"][0]) if "at" in q else clock.now()
            except ValueError:
                return self._send(400, {"error": "bad 'at' timestamp, use ISO-8601"})

            if url.path in ("/healthz", "/healthz/"):
                return self._send(200, {"ok": True, "simulated": True})
            if url.path in ("/qpus", "/qpus/"):
                return self._send(200, {
                    "qpus": [qpu_state(cfg, i, t, overrides.get(i)) for i in qpu_ids(cfg)],
                    "seed": cfg.seed,
                    "simulated": True,
                })
            m = _STATE_PATH.match(url.path)
            if m:
                try:
                    return self._send(200, qpu_state(cfg, m.group(1), t, overrides.get(m.group(1))))
                except KeyError:
                    return self._send(404, {"error": f"unknown qpu {m.group(1)!r}"})
            m = _OVERRIDE_PATH.match(url.path)
            if m and m.group(1) in qpu_ids(cfg):
                return self._send(200, {"qpu": m.group(1), "override": overrides.get(m.group(1)), "simulated": True})
            return self._send(404, {"error": "not found"})

        def do_PUT(self):
            """Force a QPU's status (test only): {"status": "online"|"paused"|"offline", "status_reason": str}."""
            m = _OVERRIDE_PATH.match(urlparse(self.path).path)
            if not m or m.group(1) not in qpu_ids(cfg):
                return self._send(404, {"error": "not found"})
            try:
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
            except ValueError:
                return self._send(400, {"error": "body must be JSON"})
            if body.get("status") not in OVERRIDE_STATUSES:
                return self._send(400, {"error": f"status must be one of {list(OVERRIDE_STATUSES)}"})
            overrides[m.group(1)] = {"status": body["status"],
                                     "status_reason": str(body.get("status_reason") or "")}
            sys.stderr.write(f"feed: override {m.group(1)} -> {overrides[m.group(1)]}\n")
            return self._send(200, {"qpu": m.group(1), "override": overrides[m.group(1)], "simulated": True})

        def do_DELETE(self):
            """Clear a QPU's override: back to the seeded model."""
            m = _OVERRIDE_PATH.match(urlparse(self.path).path)
            if not m or m.group(1) not in qpu_ids(cfg):
                return self._send(404, {"error": "not found"})
            overrides.pop(m.group(1), None)
            sys.stderr.write(f"feed: override {m.group(1)} cleared\n")
            return self._send(200, {"qpu": m.group(1), "override": None, "simulated": True})

    return Handler


def _opt_float(v: str) -> float | None:
    """A float, or None for "" / "none" (so docker compose can pass the flag unset)."""
    return None if v.strip().lower() in ("", "none") else float(v)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Simulated QPU calibration feed (all data is fake).")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--qpus", type=int, default=2, help="number of QPUs (default 2, one per Slurm node)")
    p.add_argument("--slots", type=int, default=FeedConfig.slots,
                   help="capacity per QPU reported as max_slots / available_slots (default 1)")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8787)
    p.add_argument("--epoch", default=_iso(FeedConfig.epoch),
                   help="simulated time at startup (ISO-8601, default %(default)s)")
    p.add_argument("--speed", type=float, default=1.0,
                   help="simulated seconds per real second (e.g. 60 = 1 sim hour per minute)")
    p.add_argument("--quick-recal-min", type=int, default=FeedConfig.quick_recal_min)
    p.add_argument("--full-recal-min", type=int, default=FeedConfig.full_recal_min)
    p.add_argument("--day-phi", type=float, default=FeedConfig.day_phi,
                   help="AR(1) coefficient for day-to-day calibration quality")
    p.add_argument("--ondemand-per-day", type=int, default=FeedConfig.ondemand_per_day,
                   help="unannounced on-demand recals per QPU per simulated day (default 0: none)")
    p.add_argument("--forecast-err-min", type=float, default=FeedConfig.forecast_err_min,
                   help="publish next_recal.start = true start + U(-N, +N) min (default 0: exact)")
    p.add_argument("--announce-lead-min", type=_opt_float, default=None,
                   help="publish each recal as next_recal only from true start - L min (default: unset, "
                        "published as soon as it is the next recal); needs --forecast-err-min 0")
    p.add_argument("--drift-rate-per-h", type=_opt_float, default=None,
                   help="calibration drift ON with median error-ratio growth R per hour since the last recal "
                        "(default: unset = drift off; an assumption); needs --ondemand-per-day 0, "
                        "--forecast-err-min 0 and no --announce-lead-min")
    p.add_argument("--drift-sigma", type=float, default=FeedConfig.drift_sigma,
                   help="lognormal spread of each segment's drift rate (default %(default)s)")
    p.add_argument("--drift-threshold", type=float, default=FeedConfig.drift_threshold,
                   help="a drift recal starts when the error ratio reaches 1 + T (default %(default)s)")
    p.add_argument("--drift-publish", type=int, choices=(0, 1), default=1,
                   help="1: publish the drift reading in the state (default); 0: hide it")
    p.add_argument("--drift-announce", type=int, choices=(0, 1), default=0,
                   help="1: publish drift recals as announced recals; 0: unannounced (default)")
    p.add_argument("--dump-forecast", nargs=2, metavar=("FROM", "TO"),
                   help="print one JSON line per recal in [FROM, TO) (true/published start, "
                        "offset) and exit, instead of serving")
    a = p.parse_args(argv)
    if a.announce_lead_min is not None and (a.announce_lead_min < 0 or a.forecast_err_min):
        p.error("--announce-lead-min must be >= 0 and needs --forecast-err-min 0")

    try:
        cfg = FeedConfig(
            seed=a.seed, n_qpus=a.qpus, slots=a.slots, epoch=parse_time(a.epoch), speed=a.speed,
            quick_recal_min=a.quick_recal_min, full_recal_min=a.full_recal_min, day_phi=a.day_phi,
            forecast_err_min=a.forecast_err_min, ondemand_per_day=a.ondemand_per_day,
            announce_lead_min=a.announce_lead_min, drift_rate_per_h=a.drift_rate_per_h,
            drift_sigma=a.drift_sigma, drift_threshold=a.drift_threshold,
            drift_publish=bool(a.drift_publish), drift_announce=bool(a.drift_announce),
        )
    except ValueError as e:
        p.error(str(e))
    if a.dump_forecast:
        for rec in forecast_log(cfg, parse_time(a.dump_forecast[0]), parse_time(a.dump_forecast[1])):
            print(json.dumps(rec))
        return
    server = ThreadingHTTPServer((a.host, a.port), make_handler(cfg, SimClock(cfg)))
    print(f"SIMULATED calibration feed on http://{a.host}:{a.port} "
          f"(seed={cfg.seed}, qpus={cfg.n_qpus}, speed={cfg.speed}x, "
          f"forecast_err_min={cfg.forecast_err_min:g}, ondemand_per_day={cfg.ondemand_per_day}"
          + (f", announce_lead_min={cfg.announce_lead_min:g}" if cfg.announce_lead_min is not None else "")
          + (f", drift R={cfg.drift_rate_per_h:g}/h sigma={cfg.drift_sigma:g} T={cfg.drift_threshold:g} "
             f"publish={int(cfg.drift_publish)} announce={int(cfg.drift_announce)}"
             if cfg.drift_rate_per_h is not None else "") + ")",
          file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
