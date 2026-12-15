#!/usr/bin/env bash
# Step 2 runs on the Slurm 26.11.0 cluster. SIMULATED.
#
# Same settings as PR #10: workload seed N, feed seed 100+N, 36x, 10 s poll, RUN_MIN 30,
# rate 1.5/min, DRAIN_MIN 15. Forecast-error scenarios as in run_pinned_fe.sh (ASSUMPTIONS):
#   E0  exact forecast                      FORECAST_ERR_MIN=0   ONDEMAND_PER_DAY=0
#   E1  announced recals shifted            FORECAST_ERR_MIN=60  ONDEMAND_PER_DAY=0
#   E2  unannounced on-demand recals        FORECAST_ERR_MIN=0   ONDEMAND_PER_DAY=1
#   E3  shifted + on-demand                 FORECAST_ERR_MIN=60  ONDEMAND_PER_DAY=1
# Items are <part>:<scenario>:<policy>:<seed>:
#   A:<E0..E3>:reservations-hres:<N>   reservations + the vendor HRES plugin (live status)
#       -> results/forecast_err_26.11/<E>/reservations-hres/seed<N>/
#   B:E1:<policy>:<N>                   TIGHT time limits, limit_s = ceil(hold_s * 1.1) + 10
#       (an assumption; LIMIT_FACTOR=1.1 LIMIT_PAD_S=10) -> results/step2/timelimit/tight/E1/<policy>/seed<N>/
#   C:L<min>:<policy>:<N>               recal announced only <min> feed min ahead (an assumption;
#       ANNOUNCE_LEAD_MIN), on the E2 base -> results/step2/lead/L<min>/<policy>/seed<N>/
# Default order: Tier 1 first (Part A, then Part B), then Part C. Part C items are skipped
# (not failed) until run_baseline.sh supports ANNOUNCE_LEAD_MIN.
#
# Resumable: a run is skipped if its summary.json has every check passing and its
# run_config.json matches the policy, FORECAST_ERR_MIN, ONDEMAND_PER_DAY, the time-limit
# rule, the announce lead time, feed seed, RUN_MIN, feed speed and Slurm version (26.11.0).
# A failed run is retried once. Manifests: Parts A and C must be byte-identical to
# results/static/seed<N>/manifest.json; Part B (TIGHT) must have the same arrival_s, hold_s,
# type, cpus and qpu per job (only limit_s, slurm_limit_s and limit_rule differ) and be
# byte-identical to every other TIGHT run of that seed. Then that run directory only is
# committed and pushed.
#
# Check 3 (a classical job seen running on a QPU-out node) can fail by chance (PR #10, E1
# predictive seed 2). A run whose ONLY failed check is check 3, on both attempts, is kept:
# it gets a KEPT_FAILED_CHECK3 marker file, is committed (marked in the commit message) and
# is not re-run on later invocations. The check itself is unchanged.
#
# Unattended, from the repo root (re-run the same command to resume):
#   setsid nohup policy/run_step2.sh >> results/step2_runs.log 2>&1 < /dev/null &
# Env: ITEMS to override the list; DRY_RUN=1 prints each item's parameters and destination
# (and whether it would be skipped) without running anything.
set -uo pipefail
cd "$(dirname "$0")/.."
export CLUSTER_ENV_FILE=.env.26.11
SLURM_WANT=26.11.0
MARK=KEPT_FAILED_CHECK3

scenario() {  # scenario <E0..E3> -> "N OD"
    case "$1" in
        E0) echo "0 0" ;; E1) echo "60 0" ;; E2) echo "0 1" ;; E3) echo "60 1" ;;
        *) return 1 ;;
    esac
}
# params <part> <scenario> -> "N OD LIMIT_FACTOR LIMIT_PAD_S LEAD" (LEAD "" = announce everything)
params() {
    case "$1" in
        A) sc=$(scenario "$2") || return 1; echo "$sc 1.5 30 -" ;;
        B) sc=$(scenario "$2") || return 1; echo "$sc 1.1 10 -" ;;
        C) case "$2" in L[0-9]*) echo "0 1 1.5 30 ${2#L}" ;; *) return 1 ;; esac ;;
        *) return 1 ;;
    esac
}
dest() {  # dest <part> <scenario> <policy> <seed>
    case "$1" in
        A) echo "results/forecast_err_26.11/$2/$3/seed$4" ;;
        B) echo "results/step2/timelimit/tight/$2/$3/seed$4" ;;
        C) echo "results/step2/lead/$2/$3/seed$4" ;;
    esac
}

if [ -z "${ITEMS:-}" ]; then
    ITEMS=""
    for e in E1 E2 E3 E0; do for s in 1 2 3 4 5; do ITEMS+="A:$e:reservations-hres:$s "; done; done
    for p in reservations reservations-hres predictive-pinned predictive reactive; do
        for s in 1 2 3 4 5; do ITEMS+="B:E1:$p:$s "; done; done
    for l in L30 L120; do for p in reservations reservations-hres predictive-pinned; do
        for s in 1 2 3 4 5; do ITEMS+="C:$l:$p:$s "; done; done; done
fi

# matches <dir> <policy> <N> <OD> <F> <P> <LEAD> <seed> <mode>: run_config matches the item and,
# by mode, every check passed ("checks") or only check 3 failed ("check3"). See step2_checks.py.
matches() { python3 policy/step2_checks.py match "$@" "$SLURM_WANT" 2>/dev/null; }

# manifest_ok <part> <dir> <seed>: Part B's rule, or byte-identical to the static run.
manifest_ok() { python3 policy/step2_checks.py manifest "$@"; }

git_retry() { for i in 1 2 3 4 5; do git "$@" && return 0; sleep $((i * 3)); done; return 1; }
commit_push() {  # commit_push <dir> <part> <scenario> <policy> <seed> [note]
    git_retry add "$1" || return 1
    git_retry commit -q -m "Step 2 run on Slurm 26.11.0 (simulated): $2 $3 $4, seed $5${6:+ ($6)}

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "$1" || return 1
    for i in 1 2 3 4; do git push -q && return 0; sleep $((2 ** i)); done
    echo "==> push failed for $1 (committed locally)"
}

failed=(); kept=()
for item in $ITEMS; do
    IFS=: read -r part sc policy seed <<<"$item"
    read -r N OD F P LEAD <<<"$(params "$part" "$sc")"
    if [ -z "${N:-}" ] || [ -z "$seed" ]; then echo "==> bad item $item"; failed+=("$item"); continue; fi
    if [ "$part" = C ] && [ "${DRY_RUN:-0}" != 1 ] && ! grep -q ANNOUNCE_LEAD_MIN policy/run_baseline.sh; then
        echo "==> skip $item: run_baseline.sh has no ANNOUNCE_LEAD_MIN yet (Part C not ready)"; continue
    fi
    D=$(dest "$part" "$sc" "$policy" "$seed")
    if [ "${DRY_RUN:-0}" = 1 ]; then
        st=run; matches "$D" "$policy" "$N" "$OD" "$F" "$P" "$LEAD" "$seed" checks && st=skip
        echo "plan $item N=$N OD=$OD F=$F P=$P LEAD=$LEAD -> $D [$st]"; continue
    fi
    if matches "$D" "$policy" "$N" "$OD" "$F" "$P" "$LEAD" "$seed" checks; then
        echo "==> skip $item: already passed ($D)"; continue
    fi
    if [ -f "$D/$MARK" ] && matches "$D" "$policy" "$N" "$OD" "$F" "$P" "$LEAD" "$seed" check3; then
        echo "==> skip $item: kept with only check 3 failed ($D/$MARK)"; continue
    fi
    ok=0; c3=0
    for attempt in 1 2; do
        echo "==> $(date -u +%Y-%m-%dT%H:%M:%SZ) run $item: N=$N on-demand/day=$OD limit=ceil(hold*$F)+$P lead=$LEAD -> $D (attempt $attempt/2)"
        lead_env=(); [ "$LEAD" != "-" ] && lead_env=(ANNOUNCE_LEAD_MIN="$LEAD")
        if env POLICY="$policy" SEED="$seed" FEED_SEED=$((100 + seed)) FEED_SPEED=36 RUN_MIN=30 \
             RATE_PER_MIN=1.5 DRAIN_MIN=15 FORECAST_ERR_MIN="$N" ONDEMAND_PER_DAY="$OD" \
             LIMIT_FACTOR="$F" LIMIT_PAD_S="$P" "${lead_env[@]}" DEST="$D" \
             policy/run_baseline.sh; then
            matches "$D" "$policy" "$N" "$OD" "$F" "$P" "$LEAD" "$seed" checks && { ok=1; break; }
            echo "==> $item: run finished but run_config/summary don't match (see $D)"
        fi
        matches "$D" "$policy" "$N" "$OD" "$F" "$P" "$LEAD" "$seed" check3 && c3=$((c3 + 1))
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
    if ! manifest_ok "$part" "$D" "$seed"; then
        echo "==> MANIFEST MISMATCH $D (not committed)"
        failed+=("$item:manifest"); continue
    fi
    echo "==> manifest ok for $D (md5 $(md5sum < "$D/manifest.json" | cut -c1-12))"
    commit_push "$D" "$part" "$sc" "$policy" "$seed" "$note" && echo "==> committed and pushed $D"
done
[ ${#kept[@]} -gt 0 ] && echo "==> kept with only check 3 failed: ${kept[*]}"
if [ ${#failed[@]} -gt 0 ]; then echo "==> ALL DONE with failures: ${failed[*]}"; exit 1; fi
echo "==> ALL DONE $(date -u +%Y-%m-%dT%H:%M:%SZ)"
