#!/usr/bin/env bash
# Pinned predictive + forecast-error scenarios on the Slurm 26.11.0 cluster. SIMULATED.
#
# Same settings as week 5: workload seed N, feed seed 100+N, 36x, 10 s poll, RUN_MIN 30.
# Scenarios (the forecast-error parameters are ASSUMPTIONS):
#   E0  exact forecast (control)            FORECAST_ERR_MIN=0   ONDEMAND_PER_DAY=0
#   E1  announced recals shifted only       FORECAST_ERR_MIN=60  ONDEMAND_PER_DAY=0
#   E2  unannounced on-demand recals only   FORECAST_ERR_MIN=0   ONDEMAND_PER_DAY=1
#   E3  shifted + on-demand                 FORECAST_ERR_MIN=60  ONDEMAND_PER_DAY=1
# Output:
#   (a) predictive-pinned, E0 -> results/pinned_predictive/seed<N>/  (this is also E0's
#       predictive-pinned column; it is not run twice)
#   (b) <scenario> x {reservations, predictive, predictive-pinned, reactive}
#       -> results/forecast_err_26.11/<scenario>/<policy>/seed<N>/
# Order (most important first, so a cut-short run still leaves the priority results):
#   (a); E2, E3, E1 x {reservations, predictive, predictive-pinned}; E0 x {reservations,
#   predictive}; reactive E2, E0, E1, E3.
#
# Resumable: a run is skipped if its summary.json has every check passing and its
# run_config.json matches the policy, FORECAST_ERR_MIN, ONDEMAND_PER_DAY, feed seed, RUN_MIN
# and Slurm version (26.11.0). A failed run is retried once. A finished run's manifest.json
# must be byte-identical to results/static/seed<N>/manifest.json; then that directory
# only is committed and pushed.
#
# Unattended, from the repo root (re-run the same command to resume):
#   setsid nohup policy/run_pinned_fe.sh > results/pinned_fe_runs.log 2>&1 < /dev/null &
# Env: ITEMS to override the list; each item is <scenario>:<policy>:<seed>, scenario A = (a).
set -uo pipefail
cd "$(dirname "$0")/.."
export CLUSTER_ENV_FILE=.env.26.11
SLURM_WANT=26.11.0

scenario() {  # scenario <E0..E3|A> -> "N OD"
    case "$1" in
        A|E0) echo "0 0" ;; E1) echo "60 0" ;; E2) echo "0 1" ;; E3) echo "60 1" ;;
        *) return 1 ;;
    esac
}
dest() {  # dest <scenario> <policy> <seed>
    if [ "$1" = A ]; then echo "results/pinned_predictive/seed$3"
    else echo "results/forecast_err_26.11/$1/$2/seed$3"; fi
}

if [ -z "${ITEMS:-}" ]; then
    ITEMS=""
    for s in 1 2 3 4 5; do ITEMS+="A:predictive-pinned:$s "; done
    for e in E2 E3 E1; do for p in reservations predictive predictive-pinned; do
        for s in 1 2 3 4 5; do ITEMS+="$e:$p:$s "; done; done; done
    for p in reservations predictive; do for s in 1 2 3 4 5; do ITEMS+="E0:$p:$s "; done; done
    for e in E2 E0 E1 E3; do for s in 1 2 3 4 5; do ITEMS+="$e:reactive:$s "; done; done
fi

passed() {  # passed <dir> <policy> <N> <OD> <seed>
    python3 - "$@" "$SLURM_WANT" <<'PY' 2>/dev/null
import json, sys
d, pol, n, od, seed, ver = sys.argv[1], sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]), sys.argv[6]
s = json.load(open(f"{d}/summary.json")); c = json.load(open(f"{d}/run_config.json"))
ok = (bool(s.get("checks")) and all(s["checks"].values()) and c["policy"] == pol
      and float(c.get("forecast_err_min", 0)) == n and int(c.get("ondemand_per_day", 0)) == od
      and int(c["feed_seed"]) == 100 + seed and float(c["run_min"]) == 30
      and float(c["feed_speed"]) == 36 and c.get("slurm_version") == ver)
sys.exit(0 if ok else 1)
PY
}

git_retry() { for i in 1 2 3 4 5; do git "$@" && return 0; sleep $((i * 3)); done; return 1; }
commit_push() {  # commit_push <dir> <scenario> <policy> <seed>
    git_retry add "$1" || return 1
    git_retry commit -q -m "Pinned/forecast-error run on Slurm 26.11.0 (simulated): $2 $3, seed $4

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "$1" || return 1
    for i in 1 2 3 4; do git push -q && return 0; sleep $((2 ** i)); done
    echo "==> push failed for $1 (committed locally)"
}

failed=()
for item in $ITEMS; do
    IFS=: read -r sc policy seed <<<"$item"
    read -r N OD <<<"$(scenario "$sc")" || { echo "==> bad item $item"; failed+=("$item"); continue; }
    D=$(dest "$sc" "$policy" "$seed")
    if passed "$D" "$policy" "$N" "$OD" "$seed"; then echo "==> skip $item: already passed ($D)"; continue; fi
    ok=0
    for attempt in 1 2; do
        echo "==> $(date -u +%H:%M:%SZ) run $item: N=$N on-demand/day=$OD -> $D (attempt $attempt/2)"
        if POLICY=$policy SEED=$seed FEED_SEED=$((100 + seed)) FEED_SPEED=36 RUN_MIN=30 \
             RATE_PER_MIN=1.5 DRAIN_MIN=15 FORECAST_ERR_MIN=$N ONDEMAND_PER_DAY=$OD DEST=$D \
             policy/run_baseline.sh; then
            passed "$D" "$policy" "$N" "$OD" "$seed" && { ok=1; break; }
            echo "==> $item: run finished but run_config/summary don't match (see $D)"
        fi
        echo "==> $(date -u +%H:%M:%SZ) $item failed (attempt $attempt/2)"
    done
    if [ "$ok" != 1 ]; then failed+=("$item"); continue; fi
    if ! cmp -s "$D/manifest.json" "results/static/seed$seed/manifest.json"; then
        echo "==> MANIFEST MISMATCH $D vs results/static/seed$seed (not committed)"
        failed+=("$item:manifest"); continue
    fi
    echo "==> manifest identical to results/static/seed$seed (md5 $(md5sum < "$D/manifest.json" | cut -c1-12))"
    commit_push "$D" "$sc" "$policy" "$seed" && echo "==> committed and pushed $D"
done
if [ ${#failed[@]} -gt 0 ]; then echo "==> ALL DONE with failures: ${failed[*]}"; exit 1; fi
echo "==> ALL DONE $(date -u +%H:%M:%SZ)"
