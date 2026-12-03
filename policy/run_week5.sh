#!/usr/bin/env bash
# Week 5 baselines on the Slurm 26.11.0 cluster (.env.26.11). SIMULATED.
#
# Same settings as the 26.05.2 sweep: workload seed N, feed seed 100+N, 36x, 10 s poll,
# RUN_MIN 30, exact forecast. Order (most important first, so a cut-short run still
# leaves the priority results):
#   1. hres          seeds 1-5 -> results/hres/seed<N>/
#   2. reservations  seeds 1-5 -> results/reservations/seed<N>/
#   3. static, reactive, predictive seeds 1-5 -> results/slurm-26.11/<policy>/seed<N>/
# Each item goes through policy/run_sweep.sh (skips a run that already passed with these
# settings, retries a failed run once, SKIP_AGGREGATE=1 so the 26.05.2 sweep table is
# never rewritten). A finished run is checked against that seed's 26.05.2 sweep manifest
# (results/static/seed<N>/manifest.json, byte-identical), then committed (that directory
# only) and pushed.
#
# Unattended, from the repo root (resumable: re-run the same command):
#   setsid nohup policy/run_week5.sh > results/week5_runs.log 2>&1 < /dev/null &
# Env: ITEMS to override the list, e.g. ITEMS="hres:1:results reservations:2:results"
set -uo pipefail
cd "$(dirname "$0")/.."
export CLUSTER_ENV_FILE=.env.26.11

if [ -z "${ITEMS:-}" ]; then
    ITEMS=""
    for p in hres reservations; do for s in 1 2 3 4 5; do ITEMS+="$p:$s:results "; done; done
    for p in static reactive predictive; do for s in 1 2 3 4 5; do ITEMS+="$p:$s:results/slurm-26.11 "; done; done
fi

git_retry() { for i in 1 2 3 4 5; do git "$@" && return 0; sleep $((i * 3)); done; return 1; }
commit_push() {  # commit_push <dir> <policy> <seed>
    git_retry add "$1" || return 1
    git_retry commit -q -m "Week 5 run on Slurm 26.11.0 (simulated): $2, seed $3

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "$1" || return 1
    for i in 1 2 3 4; do git push -q && return 0; sleep $((2 ** i)); done
    echo "==> push failed for $1 (committed locally)"
}

failed=()
for item in $ITEMS; do
    IFS=: read -r policy seed rdir <<<"$item"
    d="$rdir/$policy/seed$seed"
    echo "==> $(date -u +%H:%M:%SZ) item $policy seed $seed -> $d"
    if ! SEEDS="$seed" POLICIES="$policy" RESULTS_DIR="$rdir" SKIP_AGGREGATE=1 policy/run_sweep.sh; then
        echo "==> $(date -u +%H:%M:%SZ) $policy seed $seed FAILED (after the sweep runner's retry)"
        failed+=("$policy/seed$seed"); continue
    fi
    if [ -n "$(git status --porcelain -- "$d")" ]; then
        if ! cmp -s "$d/manifest.json" "results/static/seed$seed/manifest.json"; then
            echo "==> MANIFEST MISMATCH $d vs results/static/seed$seed (not committed)"
            failed+=("$policy/seed$seed:manifest"); continue
        fi
        echo "==> manifest identical to results/static/seed$seed (md5 $(md5sum < "$d/manifest.json" | cut -c1-12))"
        commit_push "$d" "$policy" "$seed" && echo "==> committed and pushed $d"
    fi
done
if [ ${#failed[@]} -gt 0 ]; then echo "==> ALL DONE with failures: ${failed[*]}"; exit 1; fi
echo "==> ALL DONE $(date -u +%H:%M:%SZ)"
