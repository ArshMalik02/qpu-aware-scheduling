#!/usr/bin/env python3
"""Regenerate or verify the committed result tables from the committed run directories.

    python3 policy/reproduce_tables.py tables   # rewrite the 8 tables in results/ (14 files)
    python3 policy/reproduce_tables.py verify   # regenerate into a temporary copy of results/,
                                                # compare byte for byte with results/, and check
                                                # that policy/step3b_recompute.py finds 0 mismatches

`verify` leaves the working tree untouched and exits non-zero on any difference. Every table
generator is stdlib-only Python and reads only the run directories under results/. No cluster
or Docker is needed. All results are simulated (see README.md).
"""

from __future__ import annotations

import filecmp
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# (generator script, files it writes, relative to results/). Order matters only for readability:
# no generator reads another generator's output.
TABLES = [
    ("aggregate.py", ["sweep_summary.csv", "sweep_table.md"]),
    ("week5_table.py", ["week5_combined.md", "week5_combined.csv"]),
    ("trade_table.py", ["trade_table.md"]),
    ("forecast_table.py", ["forecast_err/table.md"]),
    ("pinned_forecast_table.py", ["pinned_forecast_table.md", "pinned_forecast_table.csv"]),
    ("step2_table.py", ["step2_table.md", "step2_table.csv"]),
    ("step3_table.py", ["step3_table.md", "step3_table.csv"]),
    ("step3b_table.py", ["step3b_table.md", "step3b_table.csv"]),
]


def generate(results: Path) -> None:
    for script, _ in TABLES:
        r = subprocess.run([sys.executable, str(REPO / "policy" / script), "--results", str(results)],
                           cwd=REPO, capture_output=True, text=True)
        # step2/3/3b_table.py return 1 on a manifest mismatch; anything else non-zero is a failure too
        if r.returncode != 0:
            sys.stderr.write(r.stdout + r.stderr)
            raise SystemExit(f"{script} exited {r.returncode}")
        print(f"  {script}: {', '.join(out for out in dict(TABLES)[script])}")


def verify() -> int:
    bad = []
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t) / "results"
        shutil.copytree(REPO / "results", tmp, symlinks=True)
        print(f"regenerating the {len(TABLES)} tables into a temporary copy of results/")
        generate(tmp)
        for _, outs in TABLES:
            for o in outs:
                same = filecmp.cmp(REPO / "results" / o, tmp / o, shallow=False)
                print(f"  {'same' if same else 'DIFF'}  results/{o}")
                if not same:
                    bad.append(o)
        # nothing else under results/ may change either
        extra = [str(p.relative_to(tmp)) for p in sorted(tmp.rglob("*")) if p.is_file()
                 and not (REPO / "results" / p.relative_to(tmp)).exists()]
        changed = [str(p.relative_to(tmp)) for p in sorted(tmp.rglob("*")) if p.is_file()
                   and (REPO / "results" / p.relative_to(tmp)).is_file()
                   and not filecmp.cmp(REPO / "results" / p.relative_to(tmp), p, shallow=False)]
        bad += [f"new file {x}" for x in extra] + [f"changed {x}" for x in changed if x not in bad]
    print("running policy/step3b_recompute.py (raw logs vs results/step3b_table.csv)")
    r = subprocess.run([sys.executable, str(REPO / "policy" / "step3b_recompute.py"), "."],
                       cwd=REPO, capture_output=True, text=True)
    m = re.search(r"compared (\d+) values; mismatches (\d+)", r.stdout)
    print(f"  {m.group(0) if m else 'no summary line'}")
    if r.returncode != 0 or not m or m.group(2) != "0" or m.group(1) == "0":
        sys.stderr.write(r.stdout[-2000:] + r.stderr)
        bad.append("step3b_recompute")
    if bad:
        print(f"VERIFY FAILED: {', '.join(bad)}")
        return 1
    n = sum(len(o) for _, o in TABLES)
    print(f"verify OK: {len(TABLES)} tables ({n} files) byte-identical to results/; step3b recompute 0 mismatches")
    return 0


def main(argv: list[str]) -> int:
    if argv == ["tables"]:
        print(f"regenerating the {len(TABLES)} tables in results/")
        generate(REPO / "results")
        return 0
    if argv == ["verify"]:
        return verify()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
