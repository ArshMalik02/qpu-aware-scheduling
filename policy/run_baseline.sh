#!/usr/bin/env bash
# One baseline run: feed sidecar + a QPU policy + the seeded workload. SIMULATED.
# Run from the repo root, or via `make baseline-reactive SEED=1` / `make sweep`.
#
# Env:
#   POLICY        static | reactive | predictive (default reactive)
#                   static     = reactive.py --observe-only (logs recal windows, never touches nodes)
#                   reactive   = reactive.py (QPU out during recal; HRES-like)
#                   predictive = predictive.py (reactive + start a QPU job only if it ends before
#                                the next recal); QPU jobs are submitted held (gen.py --hold-qpu)
#   SEED          workload seed (default 1)
#   FEED_SEED     feed seed (default 42; the sweep uses 100 + SEED)
#   FEED_SPEED    feed simulated-seconds per wall-second (default 36)
#   RUN_MIN       workload arrival window in minutes (default 20; the sweep uses 30)
#   RATE_PER_MIN  mean job arrivals per minute (default 1.5)
#   DRAIN_MIN     max minutes to wait for the queue to empty afterwards (default 15)
#   FORECAST_ERR_MIN  feed forecast error N (default 0 = exact): published next_recal.start
#                 = true start + U(-N, +N) feed min; the recal itself stays at the true start
#   ONDEMAND_PER_DAY  unannounced on-demand recals per QPU per simulated day (default 0 = none;
#                 an assumption): the QPU pauses for quick_recal_min, but next_recal never shows
#                 it and reservations are never made for it
#   ANNOUNCE_LEAD_MIN  feed announcement lead time L in feed min (default unset = every recal is
#                 published as soon as it is the next one, as before; an assumption): a recal is
#                 visible as next_recal only from true start - L, else next_recal is null. Needs
#                 FORECAST_ERR_MIN=0. With RESERVE=1, make_reservations.py watch (every 5 wall s)
#                 reserves each recal once it is announced, instead of create up front.
#   DRIFT_RATE_PER_H  feed drift model (default unset = off; an assumption): each QPU's simulated
#                 error ratio grows from 1.0 after every recal at R*exp(S*z) per feed hour, and a
#                 drift recal (quick_recal_min, paused) starts when it reaches 1 + T. Needs
#                 FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0 and ANNOUNCE_LEAD_MIN unset.
#   DRIFT_SIGMA (S, default 0.5), DRIFT_THRESHOLD (T, default 0.5)
#   DRIFT_PUBLISH  1 (default): the feed publishes "drift": {error_ratio, trigger_ratio}; 0: hidden
#   DRIFT_ANNOUNCE 0 (default): drift recals never show as next_recal; 1: they do
#   DRIFT_RATE_NOMINAL  R0 for predictive-pinned-drift's gate (default DRIFT_RATE_PER_H, else 0.07)
#   LIMIT_FACTOR, LIMIT_PAD_S  time-limit rule (an assumption): limit_s = ceil(hold_s * F) + P,
#                 default F = 1.5, P = 30 (gen.py --limit-factor/--limit-pad-s; the defaults give
#                 the same manifest as before; Slurm rounds limits up to whole minutes)
#   DEST          where results go (default $RESULTS_DIR/<policy>/seed<N>)
#   RESULTS_DIR   default results
#   CLUSTER_ENV_FILE  compose env file for the cluster, e.g. .env.26.11 (default: none = 26.05.2)
#
# Slurm 26.11 only (CLUSTER_ENV_FILE=.env.26.11): the QPU is requested as an HRES license
# (--licenses=qpu<k>:1, one QPU per job, round-robin) instead of the GRES:
#   hres          the vendor HRES plugin alone (qrmi_hres.lua via the qrmi shim, reading the
#                 feed); the loop only observes recal windows (reactive.py --observe-only)
#   reservations  HRES licenses without the plugin, plus one license-only reservation per
#                 published recal (policy/make_reservations.py); the loop only observes
#   reservations-hres  reservations + live status: the same license requests and reservations,
#                 with the vendor HRES plugin ON (baked resources.yaml), so a QPU the feed
#                 reports paused also blocks new license jobs (HRESDisabled); the loop only observes
# Policies with RESERVE=1 (reservations, reservations-hres) get the reservations made before
# the workload starts and deleted afterwards (and on any early exit).
#   predictive-pinned  predictive.py with each QPU/hybrid job pinned to one QPU like hres and
#                 reservations: --gres=qpu:1 --licenses=qpu<k>:1 (same round-robin), submitted
#                 held, HRES licenses without the plugin (resources.noplugin.yaml). The GRES
#                 still lets the loop take a QPU out and the gate release only onto the job's
#                 own QPU's node; the license only pins.
#   predictive-pinned-drift  predictive-pinned + predictive.py --drift-gate --drift-rate-nominal R0:
#                 a QPU fits only if also error_ratio + R0 * (limit + poll, feed h) < trigger_ratio
#                 (only when the feed publishes "drift"; otherwise exactly predictive-pinned)
#
# Unattended-safe: a non-empty queue before the run is cancelled (and waited out) instead
# of failing; on any early exit the trap cancels this run's jobs, waits for the queue to
# empty and stops the loop (which restores every QPU), so the next run starts clean.
set -euo pipefail

POLICY=${POLICY:-reactive}
SEED=${SEED:-1}
export FEED_SEED=${FEED_SEED:-42}
export FEED_SPEED=${FEED_SPEED:-36}
RUN_MIN=${RUN_MIN:-20}
RATE_PER_MIN=${RATE_PER_MIN:-1.5}
DRAIN_MIN=${DRAIN_MIN:-15}
export FORECAST_ERR_MIN=${FORECAST_ERR_MIN:-0}
export ONDEMAND_PER_DAY=${ONDEMAND_PER_DAY:-0}
export ANNOUNCE_LEAD_MIN=${ANNOUNCE_LEAD_MIN:-}
INTERVAL_S=10
RUN=/data/results/run
RESULTS_DIR=${RESULTS_DIR:-results}
DEST=${DEST:-${RESULTS_DIR}/${POLICY}/seed${SEED}}
CLUSTER_ENV_FILE=${CLUSTER_ENV_FILE:-}
QPU_REQ=gres    # gres | license | gres+license
HRES_MODE=""    # "" | plugin | noplugin (26.11 resources.yaml for this run)
RESERVE=0       # 1: license-only reservations from the published recal schedule
PINNING="none: either QPU (GRES)"
LIMIT_FACTOR=${LIMIT_FACTOR:-1.5}
LIMIT_PAD_S=${LIMIT_PAD_S:-30}
export DRIFT_RATE_PER_H=${DRIFT_RATE_PER_H:-}
export DRIFT_SIGMA=${DRIFT_SIGMA:-0.5}
export DRIFT_THRESHOLD=${DRIFT_THRESHOLD:-0.5}
export DRIFT_PUBLISH=${DRIFT_PUBLISH:-1}
export DRIFT_ANNOUNCE=${DRIFT_ANNOUNCE:-0}
DRIFT_RATE_NOMINAL=${DRIFT_RATE_NOMINAL:-${DRIFT_RATE_PER_H:-0.07}}
DRIFT_GATE=false

case "$POLICY" in
    static)     LOOP="python3 /data/policy/reactive.py --observe-only --interval $INTERVAL_S"; HOLD="" ;;
    reactive)   LOOP="python3 /data/policy/reactive.py --interval $INTERVAL_S"; HOLD="" ;;
    predictive) LOOP="python3 /data/policy/predictive.py --interval $INTERVAL_S --feed-speed $FEED_SPEED"
                HOLD="--hold-qpu" ;;
    hres)       LOOP="python3 /data/policy/reactive.py --observe-only --interval $INTERVAL_S"; HOLD=""
                QPU_REQ=license; HRES_MODE=plugin; PINNING="license qpu<k>:1, round-robin (gen.py license_for)" ;;
    reservations) LOOP="python3 /data/policy/reactive.py --observe-only --interval $INTERVAL_S"; HOLD=""
                QPU_REQ=license; HRES_MODE=noplugin; RESERVE=1; PINNING="license qpu<k>:1, round-robin (gen.py license_for)" ;;
    reservations-hres) LOOP="python3 /data/policy/reactive.py --observe-only --interval $INTERVAL_S"; HOLD=""
                QPU_REQ=license; HRES_MODE=plugin; RESERVE=1; PINNING="license qpu<k>:1, round-robin (gen.py license_for)" ;;
    predictive-pinned) LOOP="python3 /data/policy/predictive.py --interval $INTERVAL_S --feed-speed $FEED_SPEED"
                HOLD="--hold-qpu"; QPU_REQ=gres+license; HRES_MODE=noplugin
                PINNING="--gres=qpu:1 --licenses=qpu<k>:1, round-robin (gen.py license_for), resources.noplugin.yaml; gate releases only onto the license's node" ;;
    predictive-pinned-drift) LOOP="python3 /data/policy/predictive.py --interval $INTERVAL_S --feed-speed $FEED_SPEED --drift-gate --drift-rate-nominal $DRIFT_RATE_NOMINAL"
                HOLD="--hold-qpu"; QPU_REQ=gres+license; HRES_MODE=noplugin; DRIFT_GATE=true
                PINNING="--gres=qpu:1 --licenses=qpu<k>:1, round-robin (gen.py license_for), resources.noplugin.yaml; gate releases only onto the license's node" ;;
    *) echo "unknown POLICY=$POLICY (static|reactive|predictive|predictive-pinned|predictive-pinned-drift|hres|reservations|reservations-hres)" >&2; exit 2 ;;
esac

if [ -n "$ANNOUNCE_LEAD_MIN" ] && [ "$FORECAST_ERR_MIN" != 0 ]; then
    echo "ANNOUNCE_LEAD_MIN needs FORECAST_ERR_MIN=0 (got $FORECAST_ERR_MIN)" >&2; exit 2
fi
if [ -n "$DRIFT_RATE_PER_H" ] && { [ "$FORECAST_ERR_MIN" != 0 ] || [ "$ONDEMAND_PER_DAY" != 0 ] || [ -n "$ANNOUNCE_LEAD_MIN" ]; }; then
    echo "DRIFT_RATE_PER_H needs FORECAST_ERR_MIN=0, ONDEMAND_PER_DAY=0 and ANNOUNCE_LEAD_MIN unset" >&2; exit 2
fi
# Drift fields for the forecast.log FeedConfig and make_reservations create (empty = off).
DRIFT_PY=""; DRIFT_RES=""
if [ -n "$DRIFT_RATE_PER_H" ]; then
    DRIFT_PY=", drift_rate_per_h=$DRIFT_RATE_PER_H, drift_sigma=$DRIFT_SIGMA, drift_threshold=$DRIFT_THRESHOLD, drift_publish=bool($DRIFT_PUBLISH), drift_announce=bool($DRIFT_ANNOUNCE)"
    DRIFT_RES="--drift-rate-per-h $DRIFT_RATE_PER_H --drift-sigma $DRIFT_SIGMA --drift-threshold $DRIFT_THRESHOLD --drift-announce $DRIFT_ANNOUNCE"
fi

ctl() { docker exec slurmctld "$@"; }
cd "$(dirname "$0")/.."
compose() { (cd cluster && docker compose ${CLUSTER_ENV_FILE:+--env-file "$CLUSTER_ENV_FILE"} --profile reactive "$@"); }
del_reservations() { ctl python3 /data/policy/make_reservations.py delete --log "${1:-/dev/null}" >/dev/null 2>&1 || true; }

# The loop and, with ANNOUNCE_LEAD_MIN, the reservation watcher.
LOOP_PAT="/data/policy/(reactive\.py|predictive\.py|make_reservations\.py watch)"
stop_loop() { ctl pkill -TERM -f "$LOOP_PAT" >/dev/null 2>&1 || true; }
queue_empty() { [ -z "$(ctl squeue -h 2>/dev/null)" ]; }
# cancel_and_wait <why>: scancel everything, then wait (up to 2 min) until squeue is empty.
cancel_and_wait() {
    echo "    $1: cancelling $(ctl squeue -h 2>/dev/null | wc -l) job(s) and waiting for an empty queue"
    ctl scancel -u root >/dev/null 2>&1 || true
    for _ in $(seq 1 60); do queue_empty && return 0; sleep 2; done
    echo "    queue still not empty after 2 min:" >&2
    ctl squeue -h -o "    %i %j %T %r" >&2 || true
    return 1
}
finished=0
on_exit() {
    local rc=$?
    [ "$finished" = 1 ] && return
    echo "==> Early exit (rc=$rc): cleaning up so the next run starts clean" >&2
    ctl pkill -TERM -f "/data/workload/gen.py" >/dev/null 2>&1 || true  # stop submitting first
    cancel_and_wait "early exit" || true
    stop_loop
    [ "$RESERVE" = 1 ] && del_reservations
}
trap on_exit EXIT
trap 'exit 130' INT TERM HUP  # so a killed run still goes through on_exit

echo "==> [$POLICY seed $SEED] cluster + feed sidecar (feed seed $FEED_SEED, speed ${FEED_SPEED}x, forecast error ±${FORECAST_ERR_MIN} min, on-demand recals/QPU/day ${ONDEMAND_PER_DAY}, announce lead ${ANNOUNCE_LEAD_MIN:-unset} min, drift ${DRIFT_RATE_PER_H:-off}${DRIFT_RATE_PER_H:+/h S=$DRIFT_SIGMA T=$DRIFT_THRESHOLD publish=$DRIFT_PUBLISH announce=$DRIFT_ANNOUNCE}, time limit ceil(hold*${LIMIT_FACTOR})+${LIMIT_PAD_S} s; simulated)"
compose up -d >/dev/null && compose up -d --force-recreate feed >/dev/null
for _ in $(seq 1 30); do
    ctl python3 -c "import urllib.request; urllib.request.urlopen('http://feed:8787/healthz')" 2>/dev/null && break
    sleep 2
done

echo "==> Preflight: c1 and c2 must be up, queue empty"
# After a Docker restart slurmctld marks the nodes DOWN ("Node unexpectedly rebooted")
# and every job would sit in ReqNodeNotAvail. Resume once, then require idle/mixed/alloc.
stop_loop
# Restore the QPU GRES first: on Slurm 26.11 static nodes, a slurmd that re-registers
# while the loop has set qpu:0 and a job still holds the GRES is set INVAL + DRAIN
# ("gres/qpu count changed and jobs are using them (1 != 0)"), and RESUME is refused
# ("Invalid node state transition") until the count matches and slurmd re-registers.
for n in c1 c2; do ctl scontrol update NodeName="$n" Gres=qpu:1 >/dev/null 2>&1 || true; done
for n in c1 c2; do
    if ctl scontrol show node "$n" | grep -q INVALID_REG; then
        w=$(docker ps --format '{{.Names}}' | grep -E "cpu-worker-${n#c}$" | head -1)
        echo "    $n is INVALID_REG; restarting ${w:-its worker} so slurmd re-registers"
        [ -n "$w" ] && docker restart "$w" >/dev/null
        for _ in $(seq 1 30); do ctl scontrol show node "$n" | grep -q INVALID_REG || break; sleep 2; done
    fi
done
down=$(ctl sinfo -h -N -n c1,c2 -t down,drain,fail,unknown -o "%N" | sort -u | tr '\n' ' ')
if [ -n "$down" ]; then
    echo "    nodes not up: $down; trying State=RESUME"
    for n in $down; do ctl scontrol update NodeName="$n" State=RESUME || true; done
    sleep 5
fi
bad=$(ctl sinfo -h -N -n c1,c2 -t down,drain,fail,unknown -o "%N %T %E" | sort -u)
if [ -n "$bad" ]; then
    echo "FAIL: nodes still not up, not starting the run:" >&2
    echo "$bad" >&2
    exit 1
fi
if ! queue_empty; then
    cancel_and_wait "queue not empty before the run" || { echo "FAIL: could not empty the queue" >&2; exit 1; }
fi
ctl sinfo -N -n c1,c2 -o "    %N %G %t"

echo "==> Staging jobs/, policy/, workload/ into slurmctld:/data"
ctl rm -rf "$RUN" && ctl mkdir -p "$RUN" /data/jobs
docker cp --quiet jobs/. slurmctld:/data/jobs/
docker cp --quiet policy slurmctld:/data/
docker cp --quiet workload slurmctld:/data/
docker cp --quiet feed slurmctld:/data/
ctl rm -rf /data/jobs/results
SLURM_VERSION_RUN=$(ctl scontrol --version | awk '{print $2}')

# Slurm 26.11: this run's HRES config. hres/static/reactive/predictive use the baked
# resources.yaml (the vendor plugin; GRES jobs don't request its licenses), reservations
# and predictive-pinned use HRES without the plugin, hres and reservations-hres the plugin.
# Leftover recal_* reservations are always removed.
if ctl test -f /etc/slurm.baked/resources.yaml; then
    del_reservations
    src=/etc/slurm.baked/resources.yaml
    if [ "$HRES_MODE" = noplugin ]; then
        docker cp --quiet cluster/config/26.11/hres/resources.noplugin.yaml slurmctld:/tmp/resources.noplugin.yaml
        src=/tmp/resources.noplugin.yaml
    fi
    echo "==> HRES config for $POLICY: $(basename "$src") (Slurm $SLURM_VERSION_RUN)"
    ctl bash -c "cp $src /etc/slurm/resources.yaml && chown root:slurm /etc/slurm/resources.yaml && chmod 640 /etc/slurm/resources.yaml && scontrol reconfigure"
    for _ in $(seq 1 30); do ctl scontrol show license qpu0 >/dev/null 2>&1 && break; sleep 2; done
    sleep 12   # one maintenance cycle, so the plugin's status cache is fresh
    ctl scontrol show license | sed 's/^/    /'
elif [ -n "$HRES_MODE" ]; then
    echo "FAIL: POLICY=$POLICY needs the Slurm 26.11 cluster (CLUSTER_ENV_FILE=.env.26.11); this is $SLURM_VERSION_RUN" >&2
    exit 2
fi
start_utc=$(ctl date -u +%Y-%m-%dT%H:%M:%S)

# Run config: summarize.py reads policy and feed_speed from here.
printf '{"policy": "%s", "seed": %s, "feed_seed": %s, "feed_speed": %s, "forecast_err_min": %s, "run_min": %s, "rate_per_min": %s, "poll_interval_s": %s, "map": "qpu0=c1,qpu1=c2", "slurm_version": "%s", "qpu_request": "%s", "hres_config": "%s", "reserve": %s, "pinning": "%s", "ondemand_per_day": %s, "limit_factor": %s, "limit_pad_s": %s, "announce_lead_min": %s, "drain_min": %s, "drift_rate_per_h": %s, "drift_sigma": %s, "drift_threshold": %s, "drift_publish": %s, "drift_announce": %s, "drift_gate": %s, "drift_rate_nominal": %s, "start_utc": "%s", "simulated": true}\n' \
    "$POLICY" "$SEED" "$FEED_SEED" "$FEED_SPEED" "$FORECAST_ERR_MIN" "$RUN_MIN" "$RATE_PER_MIN" "$INTERVAL_S" "$SLURM_VERSION_RUN" "$QPU_REQ" "${HRES_MODE:-none}" "$([ "$RESERVE" = 1 ] && echo true || echo false)" "$PINNING" "$ONDEMAND_PER_DAY" "$LIMIT_FACTOR" "$LIMIT_PAD_S" "${ANNOUNCE_LEAD_MIN:-null}" "$DRAIN_MIN" "${DRIFT_RATE_PER_H:-null}" "$DRIFT_SIGMA" "$DRIFT_THRESHOLD" "$DRIFT_PUBLISH" "$DRIFT_ANNOUNCE" "$DRIFT_GATE" "$([ "$DRIFT_GATE" = true ] && echo "$DRIFT_RATE_NOMINAL" || echo null)" "$start_utc" \
    | docker exec -i slurmctld tee "$RUN/run_config.json" >/dev/null

if [ "$RESERVE" = 1 ] && [ -n "$ANNOUNCE_LEAD_MIN" ]; then
    echo "==> License-only reservations as recals are announced (${ANNOUNCE_LEAD_MIN} feed min ahead): make_reservations.py watch"
    ctl bash -c "cd /data/policy && nohup python3 /data/policy/make_reservations.py watch --speed $FEED_SPEED --interval 5 --log $RUN/reservations.log > $RUN/watch.out 2>&1 &"
elif [ "$RESERVE" = 1 ]; then
    echo "==> License-only reservations from the feed's published recal schedule"
    ctl python3 /data/policy/make_reservations.py create --seed "$FEED_SEED" --speed "$FEED_SPEED" \
        --forecast-err-min "$FORECAST_ERR_MIN" --ondemand-per-day "$ONDEMAND_PER_DAY" --horizon-min $((RUN_MIN + DRAIN_MIN + 5)) $DRIFT_RES \
        --log "$RUN/reservations.log" | sed 's/^/    /'
fi

echo "==> Starting the $POLICY loop (poll ${INTERVAL_S} s, qpu0->c1, qpu1->c2)"
ctl bash -c "cd /data/policy && nohup $LOOP --out-dir $RUN > $RUN/loop.out 2>&1 &"

echo "==> Submitting the seeded workload (seed $SEED, ${RUN_MIN} min, ${RATE_PER_MIN}/min)"
# In the background + wait, so a signal reaches the trap now, not after the arrival window.
ctl python3 /data/workload/gen.py --seed "$SEED" --duration-min "$RUN_MIN" \
    --rate-per-min "$RATE_PER_MIN" --limit-factor "$LIMIT_FACTOR" --limit-pad-s "$LIMIT_PAD_S" \
    --manifest "$RUN/manifest.json" --submit $HOLD --qpu-request "$QPU_REQ" \
    --out-dir "$RUN/jobs" --submit-log "$RUN/submitted.log" &
wait $!

echo "==> Waiting for the queue to drain (max ${DRAIN_MIN} min)"
for _ in $(seq 1 $((DRAIN_MIN * 6))); do
    [ -z "$(ctl squeue -h)" ] && break
    sleep 10
done
if [ -n "$(ctl squeue -h)" ]; then
    echo "    queue not empty after ${DRAIN_MIN} min; cancelling the rest"
    ctl squeue -h -o "    %i %j %T %r"
    cancel_and_wait "drain timeout" || true
fi

echo "==> Stopping the loop (restores every QPU)"
stop_loop
for _ in $(seq 1 20); do ctl pgrep -f "$LOOP_PAT" >/dev/null || break; sleep 1; done
ctl sinfo -N -o "%N %G %t"

sleep 3  # accounting
ctl bash -c "sacct -X -P -S $start_utc -o JobID,JobName,State,Submit,Start,End,Elapsed,NodeList,ReqTRES%60,Flags > $RUN/sacct.txt"

# Every recal's true and published start over the run's feed time (+4 h), from the same
# seeded function the feed serves (calibration_feed.py --dump-forecast).
ctl bash -c "cd /data/feed && python3 - $RUN <<'PY' > $RUN/forecast.log
import json, sys
from datetime import timedelta
import calibration_feed as f
q = [json.loads(l) for l in open(sys.argv[1] + '/queue.log') if l.strip()]
end = max(f.parse_time(x['feed_time']) for x in q if x.get('feed_time')) + timedelta(hours=4)
cfg = f.FeedConfig(seed=$FEED_SEED, speed=$FEED_SPEED, forecast_err_min=$FORECAST_ERR_MIN,
                   ondemand_per_day=$ONDEMAND_PER_DAY, announce_lead_min=${ANNOUNCE_LEAD_MIN:-None}$DRIFT_PY)
for r in f.forecast_log(cfg, cfg.epoch, end, mark_announced=True):
    print(json.dumps(r))
PY"

echo "==> Summary (times UTC; simulated)"
status=0
ctl python3 /data/policy/summarize.py --run-dir "$RUN" || status=$?

echo "==> Copying results to $DEST/"
rm -rf "$DEST" && mkdir -p "$DEST"
[ "$RESERVE" = 1 ] && del_reservations "$RUN/reservations.log"
for f in run_config.json manifest.json submitted.log transitions.log queue.log loop.out sacct.txt jobs.csv summary.json forecast.log reservations.log watch.out; do
    ctl test -f "$RUN/$f" || continue
    docker cp --quiet "slurmctld:$RUN/$f" "$DEST/$f"
done
echo "    copied to $DEST/"
finished=1
exit $status
