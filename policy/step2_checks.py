#!/usr/bin/env python3
"""Run-directory checks for policy/run_step2.sh. SIMULATED.

  step2_checks.py match <dir> <policy> <N> <OD> <F> <P> <LEAD|-> <seed> <mode> <slurm_version>
      exit 0 if <dir>/run_config.json matches the item and, by mode, "checks": every
      summary check passed; "check3": check 3 is the only failed check; "config": config only.
  step2_checks.py manifest <part> <dir> <seed>
      exit 0 if <dir>/manifest.json obeys the part's rule (see manifest_problem).

Stdlib only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

CHECK3 = "3_classical_running_on_qpu_out_node"
JOB_KEYS = ("idx", "arrival_s", "hold_s", "type", "cpus", "qpu")   # what TIGHT must not change
LIMIT_KEYS = ("limit_s", "slurm_limit_s")


def config_matches(cfg: dict, policy: str, n: float, od: int, factor: float, pad_s: float,
                   lead: float | None, seed: int, slurm: str) -> bool:
    """Does a run_config.json belong to this item? Missing limit/lead fields mean the defaults
    (1.5, 30, announce everything), as in runs made before those options existed."""
    got_lead = cfg.get("announce_lead_min")
    return (cfg.get("policy") == policy and float(cfg.get("forecast_err_min", 0)) == float(n)
            and int(cfg.get("ondemand_per_day", 0)) == int(od)
            and float(cfg.get("limit_factor", 1.5)) == float(factor)
            and float(cfg.get("limit_pad_s", 30)) == float(pad_s)
            and (None if got_lead is None else float(got_lead)) == (None if lead is None else float(lead))
            and int(cfg.get("feed_seed", -1)) == 100 + int(seed) and float(cfg.get("run_min", 0)) == 30
            and float(cfg.get("feed_speed", 0)) == 36 and cfg.get("slurm_version") == slurm)


def failed_checks(summary: dict) -> list[str] | None:
    """Sorted failed check names; None if the summary has no checks at all."""
    c = summary.get("checks")
    return sorted(k for k, v in c.items() if not v) if c else None


def manifest_problem(part: str, m: dict, ref: dict, others: list[tuple[str, bytes]] = (),
                     raw: bytes = b"") -> str | None:
    """Why a manifest breaks its part's rule, or None.

    Parts A and C: identical to the static run's (the caller compares bytes; here the
    parsed manifests must be equal). Part B (TIGHT limits): same top-level fields except
    limit_rule, and per job the same idx, arrival_s, hold_s, type, cpus and qpu; only
    limit_s and slurm_limit_s may differ (and must still exceed the hold). It must also be
    byte-identical to every other TIGHT run of the seed (others = [(label, bytes)])."""
    if part != "B":
        return None if m == ref else "differs from the static run"
    top = lambda x: {k: v for k, v in x.items() if k not in ("jobs", "limit_rule")}
    if top(m) != top(ref):
        return "top-level fields differ from the static run"
    if len(m["jobs"]) != len(ref["jobs"]):
        return "job count differs from the static run"
    for a, b in zip(m["jobs"], ref["jobs"]):
        bad = [k for k in JOB_KEYS if a.get(k) != b.get(k)] + [k for k in a if k not in JOB_KEYS + LIMIT_KEYS]
        if bad:
            return f"job {b.get('idx')}: {', '.join(bad)} differ from the static run"
        if not a["hold_s"] < a["limit_s"] <= a["slurm_limit_s"]:
            return f"job {b.get('idx')}: limits {a['limit_s']}/{a['slurm_limit_s']} don't exceed hold {a['hold_s']}"
    for label, other in others:
        if other != raw:
            return f"not byte-identical to the TIGHT manifest in {label}"
    return None


def main(argv: list[str]) -> int:
    if argv[:1] == ["match"] and len(argv) == 11:
        d, pol, n, od, f, p, lead, seed, mode, ver = argv[1:]
        try:
            cfg = json.loads((Path(d) / "run_config.json").read_text())
            summ = json.loads((Path(d) / "summary.json").read_text())
        except (OSError, ValueError):
            return 1
        if not config_matches(cfg, pol, float(n), int(od), float(f), float(p),
                              None if lead == "-" else float(lead), int(seed), ver):
            return 1
        failed = failed_checks(summ)
        if mode == "checks":
            return 0 if failed == [] else 1
        if mode == "check3":
            return 0 if failed == [CHECK3] else 1
        return 0 if mode == "config" else 2
    if argv[:1] == ["manifest"] and len(argv) == 4:
        part, d, seed = argv[1], Path(argv[2]), argv[3]
        root = Path(__file__).resolve().parent.parent / "results"
        refp = root / "static" / f"seed{seed}" / "manifest.json"
        raw = (d / "manifest.json").read_bytes()
        if part != "B":
            ok = raw == refp.read_bytes()
            if not ok:
                print(f"    {d}: manifest differs from {refp}")
            return 0 if ok else 1
        others = [(str(o.parent), o.read_bytes())
                  for o in sorted((root / "step2" / "timelimit" / "tight").glob(f"*/*/seed{seed}/manifest.json"))
                  if o.parent.resolve() != d.resolve()]
        why = manifest_problem("B", json.loads(raw), json.loads(refp.read_text()), others, raw)
        if why:
            print(f"    {d}: {why}")
        return 0 if why is None else 1
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
