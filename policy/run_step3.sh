#!/usr/bin/env bash
# Step 3 runs on the Slurm 26.11.0 cluster: calibration drift. SIMULATED.
#
# Same settings as PR #10/#11: workload seed N, feed seed 100+N, 36x, 10 s poll, RUN_MIN 30,
# rate 1.5/min, DRAIN_MIN 15, default time limits (LIMIT_FACTOR 1.5, LIMIT_PAD_S 30).
# Drift base D (ASSUMPTIONS): FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0, announce lead unset,
# feed drift model on: DRIFT_RATE_PER_H=$R, DRIFT_SIGMA=$S, DRIFT_THRESHOLD=$T.
# Items are <arm>:<seed>; arms (results/step3/<arm>/seed<N>/):
#   A1-pp-hidden     POLICY=predictive-pinned        DRIFT_PUBLISH=0  (drift recals unannounced)
#   A2-pp-drift      POLICY=predictive-pinned-drift  DRIFT_PUBLISH=1  (gate reads the error ratio, R0)
#   A3-rh-hidden     POLICY=reservations-hres        DRIFT_PUBLISH=0
#   B1-pp-announced  POLICY=predictive-pinned        DRIFT_PUBLISH=0  DRIFT_ANNOUNCE=1 (bracket)
# Default order: A1 and A2 interleaved seed by seed, then A3, then B1.
# References (NOT re-run here): E0 predictive-pinned = results/pinned_predictive/seed<N>,
# E0 reservations-hres = results/forecast_err_26.11/E0/reservations-hres/seed<N>.
#
# Resumable: a run is skipped if its summary.json has every check passing and its
# run_config.json matches the item (policy, feed seed, drift settings, gate, RUN_MIN, speed,
# Slurm 26.11.0; see step3_checks.py). A failed run is retried once. Its manifest must be
# byte-identical to results/static/seed<N>/manifest.json. Then that run directory only is
# committed and pushed.
#
# Check 3 (a classical job seen running on a QPU-out node): as in run_step2.sh, a run whose
# ONLY failed check is check 3, on both attempts, is kept with a KEPT_FAILED_CHECK3 marker
# file, committed (marked in the commit message) and not re-run later. The check is unchanged.
#
# Unattended, from the repo root (re-run the same command to resume):
#   setsid nohup policy/run_step3.sh >> results/step3_runs.log 2>&1 < /dev/null &
# Env: ITEMS to override the list; DRY_RUN=1 prints each item's parameters and destination
# (and whether it would be skipped) without running anything.
set -uo pipefail
cd "$(dirname "$0")/.."
export CLUSTER_ENV_FILE=.env.26.11
SLURM_WANT=26.11.0
MARK=KEPT_FAILED_CHECK3
R=0.07    # drift rate per feed hour (assumption; tuned once from feed-only counts, see DEVLOG)
S=0.5     # per-segment log-normal spread (assumption)
T=0.5     # drift recal trigger: error ratio 1 + T (assumption)
R0=0.07   # nominal rate predictive-pinned-drift's gate projects with (assumption)

# arm <name> -> "POLICY PUBLISH ANNOUNCE R0|-"
arm() {
    case "$1" in
        A1-pp-hidden)    echo "predictive-pinned 0 0 -" ;;
        A2-pp-drift)     echo "predictive-pinned-drift 1 0 $R0" ;;
        A3-rh-hidden)    echo "reservations-hres 0 0 -" ;;
        B1-pp-announced) echo "predictive-pinned 0 1 -" ;;
        *) return 1 ;;
    esac
}

if [ -z "${ITEMS:-}" ]; then
    ITEMS=""
    for s in 1 2 3 4 5; do ITEMS+="A1-pp-hidden:$s A2-pp-drift:$s "; done
    for s in 1 2 3 4 5; do ITEMS+="A3-rh-hidden:$s "; done
    for s in 1 2 3 4 5; do ITEMS+="B1-pp-announced:$s "; done
fi

# matches <dir> <policy> <PUB> <ANN> <R0> <seed> <mode>: see step3_checks.py.
matches() { python3 policy/step3_checks.py match "$1" "$2" "$R" "$S" "$T" "$3" "$4" "$5" "$6" "$7" "$SLURM_WANT" 2>/dev/null; }
manifest_ok() { python3 policy/step3_checks.py manifest "$@"; }

git_retry() { for i in 1 2 3 4 5; do git "$@" && return 0; sleep $((i * 3)); done; return 1; }
commit_push() {  # commit_push <dir> <arm> <policy> <seed> [note]
    git_retry add "$1" || return 1
    git_retry commit -q -m "Step 3 drift run on Slurm 26.11.0 (simulated): $2 $3, seed $4${5:+ ($5)}

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "$1" || return 1
    for i in 1 2 3 4; do git push -q && return 0; sleep $((2 ** i)); done
    echo "==> push failed for $1 (committed locally)"
}

failed=(); kept=()
for item in $ITEMS; do
    IFS=: read -r name seed <<<"$item"
    read -r policy PUB ANN GATE_R0 <<<"$(arm "$name")"
    if [ -z "${policy:-}" ] || [ -z "$seed" ]; then echo "==> bad item $item"; failed+=("$item"); continue; fi
    D="results/step3/$name/seed$seed"
    if [ "${DRY_RUN:-0}" = 1 ]; then
        st=run; matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" checks && st=skip
        echo "plan $item POLICY=$policy R=$R S=$S T=$T PUBLISH=$PUB ANNOUNCE=$ANN R0=$GATE_R0 -> $D [$st]"; continue
    fi
    if matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" checks; then
        echo "==> skip $item: already passed ($D)"; continue
    fi
    if [ -f "$D/$MARK" ] && matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" check3; then
        echo "==> skip $item: kept with only check 3 failed ($D/$MARK)"; continue
    fi
    ok=0; c3=0
    for attempt in 1 2; do
        echo "==> $(date -u +%Y-%m-%dT%H:%M:%SZ) run $item: $policy R=$R S=$S T=$T publish=$PUB announce=$ANN R0=$GATE_R0 -> $D (attempt $attempt/2)"
        r0_env=(); [ "$GATE_R0" != "-" ] && r0_env=(DRIFT_RATE_NOMINAL="$GATE_R0")
        if env POLICY="$policy" SEED="$seed" FEED_SEED=$((100 + seed)) FEED_SPEED=36 RUN_MIN=30 \
             RATE_PER_MIN=1.5 DRAIN_MIN=15 FORECAST_ERR_MIN=0 ONDEMAND_PER_DAY=0 \
             LIMIT_FACTOR=1.5 LIMIT_PAD_S=30 ANNOUNCE_LEAD_MIN= \
             DRIFT_RATE_PER_H="$R" DRIFT_SIGMA="$S" DRIFT_THRESHOLD="$T" \
             DRIFT_PUBLISH="$PUB" DRIFT_ANNOUNCE="$ANN" "${r0_env[@]}" DEST="$D" \
             policy/run_baseline.sh; then
            matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" checks && { ok=1; break; }
            echo "==> $item: run finished but run_config/summary don't match (see $D)"
        fi
        matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" check3 && c3=$((c3 + 1))
        echo "==> $(date -u +%Y-%m-%dT%H:%M:%SZ) $item failed (attempt $attempt/2)"
    done
    note=""
    if [ "$ok" != 1 ]; then
        if [ "$c3" = 2 ]; then
            printf 'Only check 3 (3_classical_running_on_qpu_out_node) failed, on both attempts; this is the second.\nKept as is (the check is unchanged); see the DEVLOG. Simulated.\n' > "$D/$MARK"
            note="fails check 3, kept"; kept+=("$item")
            echo "==> $item: only check 3 failed on both attempts; keeping the second run ($D/$MARK)"
        else
            failed+=("$item"); continue
        fi
    fi
    if ! manifest_ok "$D" "$seed"; then
        echo "==> MANIFEST MISMATCH $D (not committed)"
        failed+=("$item:manifest"); continue
    fi
    echo "==> manifest ok for $D (md5 $(md5sum < "$D/manifest.json" | cut -c1-12))"
    commit_push "$D" "$name" "$policy" "$seed" "$note" && echo "==> committed and pushed $D"
done
[ ${#kept[@]} -gt 0 ] && echo "==> kept with only check 3 failed: ${kept[*]}"
if [ ${#failed[@]} -gt 0 ]; then echo "==> ALL DONE with failures: ${failed[*]}"; exit 1; fi
echo "==> ALL DONE $(date -u +%Y-%m-%dT%H:%M:%SZ)"
