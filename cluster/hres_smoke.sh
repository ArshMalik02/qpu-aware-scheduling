#!/usr/bin/env bash
# HRES smoke test on the Slurm 26.11 cluster. SIMULATED QPUs.
#
# The vendor HRES plugin (qrmi_hres.lua, unmodified) reads qpu0's state from our
# simulated feed through the qrmi stand-in (config/26.11/hres/qrmi.lua). Steps:
#   1. qpu0 up:   a QPU job (--resources=qpu0:1) runs
#   2. qpu0 down (feed override: paused): a second QPU job stays pending, with a reason;
#      a classical job on c1 (qpu0's node) still runs
#   3. qpu0 up again (override cleared): the pending QPU job starts
# Prints squeue / scontrol / sacct output for each state, with wall-clock UTC times.
#
# Usage, from cluster/, with the 26.11 cluster up (see README "Slurm 26.11 + HRES"):
#   ./hres_smoke.sh 2>&1 | tee ../results/hres/smoke_26.11.0.log
set -uo pipefail
cd "$(dirname "$0")"
ENVF=.env.26.11
ctl() { docker exec slurmctld "$@"; }
ts() { date -u +%Y-%m-%dT%H:%M:%SZ; }
say() { echo; echo "[$(ts)] == $*"; }
run() { echo "[$(ts)] \$ $*"; "$@" 2>&1 | sed 's/^/    /'; }
feed() {  # feed <PUT|DELETE> [json]: the feed's test-only override for qpu0
    ctl python3 -I -c '
import json, sys, urllib.request
m, body = sys.argv[1], (sys.argv[2].encode() if len(sys.argv) > 2 else None)
r = urllib.request.Request("http://feed:8787/qpus/qpu0/override", data=body, method=m)
print(json.load(urllib.request.urlopen(r, timeout=5)))' "$@"
}
qstate() { ctl python3 -I -c '
import json, urllib.request
s = json.load(urllib.request.urlopen("http://feed:8787/qpus/qpu0/state", timeout=5))
print({k: s.get(k) for k in ("status", "status_reason", "healthy", "status_override", "updated_at")})'; }
cache() { ctl cat /var/spool/slurmctld/hres_qrmi/status/qpu0 2>/dev/null | tr '\n' ' '; echo; }
jstate() { ctl squeue -h -j "$1" -o "%T|%r" 2>/dev/null; }
wait_for() {  # wait_for <seconds> <desc> <cmd...>
    local t=$1 d=$2; shift 2
    for _ in $(seq 1 "$t"); do "$@" >/dev/null 2>&1 && { echo "[$(ts)]    ok: $d"; return 0; }; sleep 1; done
    echo "[$(ts)]    TIMEOUT: $d"; return 1
}
cache_status() { cache | grep -q "status=$1 "; }
show_job() {  # the job fields that show state and reason
    echo "[$(ts)] \$ scontrol show job $1 (selected fields)"
    ctl scontrol show job "$1" | tr ' ' '\n' | grep -E '^(JobId|JobName|JobState|Reason|Licenses|LicensesAlloc|Resources|NodeList|SubmitTime|StartTime|EndTime)=' | sed 's/^/    /'
}

say "Versions"
run ctl scontrol --version
run ctl sinfo -N -o "%N %T %G"
run docker exec mysql mariadb --version
say "HRES plugin loaded (slurmctld.log)"
run ctl grep -E "hres_qrmi: qpu[01]: QRMI resource" /var/log/slurm/slurmctld.log
run ctl scontrol show license   # HRES resources and layers (26.11.0 has no 'show hres')

say "Step 1: qpu0 up"
feed DELETE >/dev/null 2>&1 || true
run qstate
wait_for 40 "plugin status cache: qpu0 online" cache_status online
echo "[$(ts)]    cache: $(cache)"
A=$(ctl sbatch --parsable -J hres-up --resources=qpu0:1 -o /dev/null --wrap "hostname; sleep 15")
echo "[$(ts)]    submitted job A=$A (--resources=qpu0:1)"
wait_for 60 "job A running" bash -c "[ \"\$(docker exec slurmctld squeue -h -j $A -o %T)\" = RUNNING ]"
run ctl squeue -o "%.6i %.10j %.10T %.20r %.6N %.30e"
show_job "$A"
wait_for 60 "job A finished" bash -c "[ -z \"\$(docker exec slurmctld squeue -h -j $A)\" ]"

say "Step 2: mark qpu0 down via the feed (override: paused)"
echo "[$(ts)] \$ PUT http://feed:8787/qpus/qpu0/override"
feed PUT '{"status": "paused", "status_reason": "recalibration (smoke test, simulated)"}' | sed 's/^/    /'
run qstate
wait_for 40 "plugin status cache: qpu0 paused" cache_status paused
echo "[$(ts)]    cache: $(cache)"
wait_for 30 "layer qpu0_c1 DisableLayer=true" bash -c "docker exec slurmctld scontrol show license qpu0 | grep -q 'DisableLayer=true'"
run ctl scontrol show license qpu0
B=$(ctl sbatch --parsable -J hres-down --resources=qpu0:1 -o /dev/null --wrap "hostname; sleep 10")
echo "[$(ts)]    submitted job B=$B (--resources=qpu0:1)"
C=$(ctl sbatch --parsable -J classical -w c1 -o /dev/null --wrap "hostname; sleep 5")
echo "[$(ts)]    submitted job C=$C (classical, -w c1, no --resources)"
sleep 25
run ctl squeue -o "%.6i %.10j %.10T %.20r %.6N %.30e"
show_job "$B"
echo "[$(ts)]    job B: $(jstate "$B")"
wait_for 60 "classical job C finished" bash -c "[ -z \"\$(docker exec slurmctld squeue -h -j $C)\" ]"
run ctl grep -E "hres_qrmi: qpu0" /var/log/slurm/slurmctld.log

say "Step 3: mark qpu0 up (override cleared)"
echo "[$(ts)] \$ DELETE http://feed:8787/qpus/qpu0/override"
feed DELETE | sed 's/^/    /'
run qstate
wait_for 40 "plugin status cache: qpu0 online" cache_status online
wait_for 30 "layer qpu0_c1 DisableLayer=false" bash -c "docker exec slurmctld scontrol show license qpu0 | grep -q 'DisableLayer=false'"
run ctl scontrol show license qpu0
wait_for 90 "job B started" bash -c "docker exec slurmctld squeue -h -j $B -o %T | grep -q RUNNING || [ -z \"\$(docker exec slurmctld squeue -h -j $B)\" ]"
run ctl squeue -o "%.6i %.10j %.10T %.20r %.6N %.30e"
show_job "$B"
wait_for 60 "job B finished" bash -c "[ -z \"\$(docker exec slurmctld squeue -h -j $B)\" ]"

say "sacct"
sleep 3
run ctl sacct -X -P -j "$A,$B,$C" -o JobID,JobName,State,ExitCode,Submit,Start,End,NodeList
run ctl grep -E "hres_qrmi: qpu0" /var/log/slurm/slurmctld.log

say "Result"
sa=$(ctl sacct -X -n -P -j "$A" -o State); sb=$(ctl sacct -X -n -P -j "$B" -o State); sc=$(ctl sacct -X -n -P -j "$C" -o State)
echo "    A (qpu0 up): $sa   B (submitted while qpu0 down): $sb   C (classical): $sc"
[ "$sa" = COMPLETED ] && [ "$sb" = COMPLETED ] && [ "$sc" = COMPLETED ] && echo "    all three COMPLETED (simulated)" || echo "    NOT all COMPLETED"
