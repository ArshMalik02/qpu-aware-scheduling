#!/usr/bin/env python3
"""Run-directory checks for policy/run_step3.sh (calibration drift). SIMULATED.

  step3_checks.py match <dir> <policy> <R|-> <S> <T> <PUB> <ANN> <R0|-> <seed> <mode> <slurm_version>
      exit 0 if <dir>/run_config.json matches the item and, by mode, "checks": every
      summary check passed; "check3": check 3 is the only failed check; "config": config only.
      R "-" = drift off; R0 "-" = no drift gate.
  step3_checks.py manifest <dir> <seed>
      exit 0 if <dir>/manifest.json is byte-identical to results/static/seed<N>/manifest.json.

The drift base: FORECAST_ERR_MIN 0, ONDEMAND_PER_DAY 0, announce lead unset, default time
limits (1.5, 30), feed seed 100+N, RUN_MIN 30, 36x. Missing drift fields in run_config.json
mean drift off (runs made before the drift model existed). Reuses step2_checks. Stdlib only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from step2_checks import CHECK3, config_matches as step2_config_matches, failed_checks

__all__ = ["CHECK3", "config_matches", "failed_checks", "manifest_ok", "main"]

DRIFT_DEFAULTS = {"drift_rate_per_h": None, "drift_sigma": 0.5, "drift_threshold": 0.5,
                  "drift_publish": 1, "drift_announce": 0, "drift_rate_nominal": None}


def _f(x):
    return None if x is None else float(x)


def config_matches(cfg: dict, policy: str, rate: float | None, sigma: float, threshold: float,
                   publish: int, announce: int, r0: float | None, seed: int, slurm: str) -> bool:
    """Does a run_config.json belong to this drift item? The step2 fields must be the drift
    base (N 0, OD 0, limits 1.5/30, no lead); missing drift fields are off/defaults."""
    if not step2_config_matches(cfg, policy, 0, 0, 1.5, 30, None, seed, slurm):
        return False
    g = {k: cfg.get(k, v) for k, v in DRIFT_DEFAULTS.items()}
    if _f(g["drift_rate_per_h"]) != _f(rate):
        return False
    if rate is not None and (float(g["drift_sigma"]) != float(sigma) or float(g["drift_threshold"]) != float(threshold)
                             or int(g["drift_publish"]) != int(publish) or int(g["drift_announce"]) != int(announce)):
        return False
    return _f(g["drift_rate_nominal"]) == _f(r0) and bool(cfg.get("drift_gate", False)) == (r0 is not None)


def manifest_ok(d: Path, seed: int, root: Path) -> bool:
    return (d / "manifest.json").read_bytes() == (root / "static" / f"seed{seed}" / "manifest.json").read_bytes()


def main(argv: list[str]) -> int:
    if argv[:1] == ["match"] and len(argv) == 12:
        d, pol, r, s, t, pub, ann, r0, seed, mode, ver = argv[1:]
        try:
            cfg = json.loads((Path(d) / "run_config.json").read_text())
            summ = json.loads((Path(d) / "summary.json").read_text())
        except (OSError, ValueError):
            return 1
        if not config_matches(cfg, pol, None if r == "-" else float(r), float(s), float(t), int(pub), int(ann),
                              None if r0 == "-" else float(r0), int(seed), ver):
            return 1
        failed = failed_checks(summ)
        if mode == "checks":
            return 0 if failed == [] else 1
        if mode == "check3":
            return 0 if failed == [CHECK3] else 1
        return 0 if mode == "config" else 2
    if argv[:1] == ["manifest"] and len(argv) == 3:
        d, seed = Path(argv[1]), int(argv[2])
        root = Path(__file__).resolve().parent.parent / "results"
        try:
            ok = manifest_ok(d, seed, root)
        except OSError as e:
            print(f"    {d}: {e}")
            return 1
        if not ok:
            print(f"    {d}: manifest differs from {root / 'static' / f'seed{seed}' / 'manifest.json'}")
        return 0 if ok else 1
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
