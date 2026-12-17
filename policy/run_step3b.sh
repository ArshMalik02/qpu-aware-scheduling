#!/usr/bin/env bash
# Step 3b runs on the Slurm 26.11.0 cluster: the step 3 drift arms A1/A2 on workload seeds
# 6-10 (feed seeds 106-110), at exactly the step 3 parameters. SIMULATED.
#
# Same settings as run_step3.sh: workload seed N, feed seed 100+N, 36x, 10 s poll, RUN_MIN 30,
# rate 1.5/min, DRAIN_MIN 15, default time limits (LIMIT_FACTOR 1.5, LIMIT_PAD_S 30).
# Drift base D (ASSUMPTIONS, unchanged from step 3): FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0,
# announce lead unset, DRIFT_RATE_PER_H=$R, DRIFT_SIGMA=$S, DRIFT_THRESHOLD=$T.
# Items are <arm>:<seed>, seed 6-10 only (so no step 3 run directory, seeds 1-5, is touched);
# arms (results/step3/<arm>/seed<N>/, new directories):
#   A1-pp-hidden  POLICY=predictive-pinned        DRIFT_PUBLISH=0  (drift recals unannounced)
#   A2-pp-drift   POLICY=predictive-pinned-drift  DRIFT_PUBLISH=1  (gate reads the error ratio, R0)
# A3/B1 are not part of step 3b. Default order: A1 and A2 interleaved seed by seed, 6 to 10.
#
# Resumable, retry once, KEPT_FAILED_CHECK3 marker and manifest rule exactly as run_step3.sh
# (matching through step3_checks.py). Each passed run directory is committed alone and
# pushed to the current branch.
#
# Unattended, from the repo root (re-run the same command to resume):
#   setsid nohup policy/run_step3b.sh >> results/step3b_runs.log 2>&1 < /dev/null &
# Env: ITEMS to override the list; DRY_RUN=1 prints each item's parameters and destination
# (and whether it would be skipped) without running anything.
set -uo pipefail
cd "$(dirname "$0")/.."
export CLUSTER_ENV_FILE=.env.26.11
SLURM_WANT=26.11.0
MARK=KEPT_FAILED_CHECK3
R=0.07    # drift rate per feed hour (assumption; as step 3)
S=0.5     # per-segment log-normal spread (assumption; as step 3)
T=0.5     # drift recal trigger: error ratio 1 + T (assumption; as step 3)
R0=0.07   # nominal rate predictive-pinned-drift's gate projects with (assumption; as step 3)

# arm <name> -> "POLICY PUBLISH ANNOUNCE R0|-"
arm() {
    case "$1" in
        A1-pp-hidden) echo "predictive-pinned 0 0 -" ;;
        A2-pp-drift)  echo "predictive-pinned-drift 1 0 $R0" ;;
        *) return 1 ;;
    esac
}

if [ -z "${ITEMS:-}" ]; then
    ITEMS=""
    for s in 6 7 8 9 10; do ITEMS+="A1-pp-hidden:$s A2-pp-drift:$s "; done
fi

# matches <dir> <policy> <PUB> <ANN> <R0> <seed> <mode>: see step3_checks.py.
matches() { python3 policy/step3_checks.py match "$1" "$2" "$R" "$S" "$T" "$3" "$4" "$5" "$6" "$7" "$SLURM_WANT" 2>/dev/null; }
manifest_ok() { python3 policy/step3_checks.py manifest "$@"; }

BRANCH=$(git branch --show-current)
git_retry() { for i in 1 2 3 4 5; do git "$@" && return 0; sleep $((i * 3)); done; return 1; }
commit_push() {  # commit_push <dir> <arm> <policy> <seed> [note]
    git_retry add "$1" || return 1
    git_retry commit -q -m "Step 3b drift run on Slurm 26.11.0 (simulated): $2 $3, seed $4${5:+ ($5)}

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "$1" || return 1
    for i in 1 2 3 4; do git push -q origin "$BRANCH" && return 0; sleep $((2 ** i)); done
    echo "==> push failed for $1 (committed locally)"
}

failed=(); kept=()
for item in $ITEMS; do
    IFS=: read -r name seed <<<"$item"
    read -r policy PUB ANN GATE_R0 <<<"$(arm "$name")"
    case "$seed" in 6|7|8|9|10) ;; *) seed="" ;; esac
    if [ -z "${policy:-}" ] || [ -z "$seed" ]; then echo "==> bad item $item (arms A1-pp-hidden/A2-pp-drift, seeds 6-10)"; failed+=("$item"); continue; fi
    D="results/step3/$name/seed$seed"
    if [ "${DRY_RUN:-0}" = 1 ]; then
        st=run; matches "$D" "$policy" "$PUB" "$ANN" "$GATE_R0" "$seed" checks && st=skip
        echo "plan $item POLICY=$policy R=$R S=$S T=$T PUBLISH=$PUB ANNOUNCE=$ANN R0=$GATE_R0 FEED_SEED=$((100 + seed)) -> $D [$st]"; continue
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
