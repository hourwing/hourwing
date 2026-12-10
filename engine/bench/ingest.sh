#!/usr/bin/env bash
# ingest.sh SYSTEM DATASET CONCURRENCY RUN_ID
#
# One ingest run: fresh data dir -> start -> replay DATASET at max rate -> wait until idle ->
# graceful stop -> restart -> du (bytes/sample) -> verify series count and exported samples ->
# (VM) force merge -> du again -> stop. Writes one JSON result to
# engine/bench/results/<date>/<system>-<dataset>-c<conc>-run<id>.json and keeps raw logs/CSVs in
# $HOURWING_BENCH_DIR/runs/<date>/<same name>/.
#
# Env: ORDER (series|shards|none, default series), PROGRESS_INTERVAL_S (1), SETTLE_S (60) fixed settle after the system is idle; SAMPLE_INTERVAL_S (1) memory sampler;
# CLIENT_THREADS (4) replayer threads; VERIFY_SERIES (20); FORCE_MERGE (1, VM only);
# RESULTS_DIR (engine/bench/results/<date>); KEEP_DATA (0: delete the data dir at the end).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

[[ $# == 4 ]] || die "usage: ingest.sh vm|hourwing DATASET CONCURRENCY RUN_ID"
SYSTEM="$(bench_system "$1")"
DATASET=$2
CONC=$3
RUN_ID=$4
SETTLE_S="${SETTLE_S:-60}"
SAMPLE_INTERVAL_S="${SAMPLE_INTERVAL_S:-1}"
CLIENT_THREADS="${CLIENT_THREADS:-4}"
VERIFY_SERIES="${VERIFY_SERIES:-20}"
FORCE_MERGE="${FORCE_MERGE:-1}"
KEEP_DATA="${KEEP_DATA:-0}"
DAY="$(date +%Y-%m-%d)"
RESULTS_DIR="${RESULTS_DIR:-$BENCH_ROOT/results/$DAY}"

bench_init
DS="$(dataset_dir "$DATASET")"
DSNAME="$(basename "$DS")"
NAME="$SYSTEM-$DSNAME-c$CONC-run$RUN_ID"
RUN="$HOURWING_BENCH_DIR/runs/$DAY/$NAME"
DATA="$HOURWING_BENCH_DIR/data/$SYSTEM-ingest"
RESULT="$RESULTS_DIR/$NAME.json"
mkdir -p "$RUN" "$RESULTS_DIR"
rm -f "$RUN"/*.csv "$RUN"/*.log "$RUN"/*.json "$RUN"/*.prom "$RESULT"
prepare_loadgen "$DS" "$RUN"
peak_replay_settings "$CONC"
if [[ $G2 == true ]]; then
  g2 manifest "$DS" ingest
  g2 sink-proof "$RESULTS_DIR/sink-$DSNAME-c$CONC.json" "$LOADGEN_PROOF" "$DS/manifest.json" \
    "$REPLAY_SETTINGS" >"$RUN/sink-evidence.json" || die "G2 sink admission failed for $NAME"
fi
if [[ -z $LOADGEN_PROOF ]]; then require_loadgen; fi
sys_check_binary "$SYSTEM"
check_disk_budget
fresh_dir "$DATA"
BASE="$(sys_base_url "$SYSTEM")"
SYSLOG="$RUN/$SYSTEM.log"
PHASE="$RUN/phase"
MEM="$RUN/memory.csv"
ROUNDS="$(manifest_get "$DS" rounds)"
TOTAL_SAMPLES="$(manifest_get "$DS" total_samples)"
UNIQUE_SERIES="$(manifest_get "$DS" unique_series)"
log "run $NAME: dataset $DS ($UNIQUE_SERIES series, $ROUNDS rounds, $TOTAL_SAMPLES samples), data $DATA"

R="$RESULT"
sys_cmd "$SYSTEM" "$DATA"
bu put "$R" kind~=ingest system~="$SYSTEM" run_id~="$RUN_ID" dataset~="$DSNAME" dataset_dir~="$DS" \
  concurrency="$CONC" client_threads="$CLIENT_THREADS" \
  g2="$G2" loadgen="$LOADGEN_PROVENANCE" "dataset_manifest@=$DS/manifest.json" \
  system_command="$(json_argv "${SYS_CMD[@]}")" system_version~="$(sys_version "$SYSTEM")" \
  host="$(host_info_json)" host_memory_at_start="$(host_mem_json)" started_at~="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  settle_s="$SETTLE_S" sample_interval_s="$SAMPLE_INTERVAL_S" raw_dir~="$RUN" \
  harness_command="$(json_argv "$0" "$@")" \
  harness_git_rev~="$(git -C "$ENGINE_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
if [[ $G2 == true ]]; then
  bu put "$R" replay_settings="$REPLAY_SETTINGS" "sink_evidence@=$RUN/sink-evidence.json"
fi

# ---------------------------------------------------------------- 1. start + replay at max rate
echo startup >"$PHASE"
sys_start "$SYSTEM" "$DATA" "$SYSLOG"
bu put "$R" first_start.ready_s="$SYS_READY_S" first_start.pid="$SYS_PID"
sampler_start "$SYS_PID" "$MEM" "$SAMPLE_INTERVAL_S" "$PHASE"
sleep 2
echo replay >"$PHASE"
log "replay at max rate, concurrency $CONC"
loadgen_client replay "$BASE" "$DS" "$RUN/replay.json" "$RUN/replay-progress.csv" \
  "${REPLAY_ARGS[@]}" >/dev/null 2>"$RUN/replay.log" || {
    if [[ -n $LOADGEN_PROOF ]]; then die "remote replay failed; see $RUN/replay.log"; fi
    log "replay exited non-zero (see $RUN/replay.log)"
  }
bu put "$R" "replay@=$RUN/replay.json" host_memory_after_replay="$(host_mem_json)"
CPU_AFTER_REPLAY="$(ps -o time= -p "$SYS_PID" | tr -d ' ')"
bu put "$R" system_cpu_time_after_replay~="$CPU_AFTER_REPLAY"

# ---------------------------------------------------------------- 2. wait until idle, settle
echo settle >"$PHASE"
IDLE_WAIT=null
if [[ $SYSTEM == vm ]]; then
  IDLE_WAIT="$(vm_wait_pending_zero 900 5 || echo null)"
  [[ $IDLE_WAIT != null ]] || log "WARNING: VM pending rows did not reach 0 within 900 s"
  log "VM pending rows 0 after ${IDLE_WAIT}s; settling ${SETTLE_S}s"
else
  log "settling ${SETTLE_S}s"
fi
sleep "$SETTLE_S"
bu put "$R" idle_wait_s="$IDLE_WAIT"
if [[ $SYSTEM == vm ]]; then
  vm_metrics "$RUN/vm-metrics-before-stop.prom"
  bu vm-metrics "$RUN/vm-metrics-before-stop.prom" >"$RUN/vm-metrics-before-stop.json"
  bu put "$R" "vm_metrics_before_stop@=$RUN/vm-metrics-before-stop.json"
fi
DU_BEFORE_STOP="$(du_kib "$DATA")"
bu put "$R" du.before_stop_kib="$DU_BEFORE_STOP" \
  du.before_stop_breakdown_kib="$(du_breakdown_json "$DATA")"

# ---------------------------------------------------------------- 3. graceful stop, restart
echo stop >"$PHASE"
if [[ $G2 == true ]] && ! pid_alive "$SYS_PID"; then
  die "G2 database exited before first_stop; see $SYSLOG"
fi
sys_stop
sampler_stop
DU_AFTER_STOP="$(du_kib "$DATA")"
bu put "$R" first_stop.seconds="$SYS_STOP_S" first_stop.forced_kill="$SYS_STOP_FORCED" \
  first_stop.exit_code="$SYS_EXIT_CODE" du.after_stop_kib="$DU_AFTER_STOP" \
  du.after_stop_breakdown_kib="$(du_breakdown_json "$DATA")"
if [[ $G2 == true && ( $SYS_STOP_FORCED != 0 || $SYS_EXIT_CODE != 0 ) ]]; then
  die "G2 first_stop was not graceful (forced_kill=$SYS_STOP_FORCED, exit_code=$SYS_EXIT_CODE); see $RESULT"
fi

echo restart >"$PHASE"
sys_start "$SYSTEM" "$DATA" "$SYSLOG"
bu put "$R" restart.ready_s="$SYS_READY_S" restart.pid="$SYS_PID"
sampler_start "$SYS_PID" "$MEM" "$SAMPLE_INTERVAL_S" "$PHASE"
if [[ $SYSTEM == vm ]]; then vm_wait_pending_zero 300 3 >/dev/null || true; fi
DU_RESTART="$(du_kib "$DATA")"
APPARENT_RESTART="$(du_apparent_bytes "$DATA")"
bu put "$R" du.after_restart_kib="$DU_RESTART" du.after_restart_apparent_bytes="$APPARENT_RESTART" \
  du.after_restart_breakdown_kib="$(du_breakdown_json "$DATA")"

# ---------------------------------------------------------------- 4. verify data after restart
echo verify >"$PHASE"
COUNT="$(sys_series_count "$SYSTEM")"
log "series count after restart: ${COUNT:-n/a} (expected $UNIQUE_SERIES)"
VERIFY_OK=false
if loadgen_client verify "$BASE" "$DS" "$RUN/verify.json" - --series "$VERIFY_SERIES" --seed "$RUN_ID" \
  >/dev/null 2>"$RUN/verify.log"; then
  VERIFY_OK=true
elif [[ -n $LOADGEN_PROOF ]]; then
  die "remote verification failed; see $RUN/verify.log"
fi
# An unavailable /api/v1/series/count (non-200) is recorded as not checked (null), not as a pass.
if [[ -z $COUNT ]]; then COUNT_OK=null; elif [[ $COUNT == "$UNIQUE_SERIES" ]]; then COUNT_OK=true; else COUNT_OK=false; fi
bu put "$R" verify.series_count="${COUNT:-null}" verify.series_count_expected="$UNIQUE_SERIES" \
  verify.series_count_ok="$COUNT_OK" \
  verify.export_ok="$VERIFY_OK" "verify.export@=$RUN/verify.json"

# ---------------------------------------------------------------- 5. VM: force merge, du again
if [[ $SYSTEM == vm && $FORCE_MERGE == 1 ]]; then
  echo force_merge >"$PHASE"
  log "VM force merge"
  FM="$(vm_force_merge "$SYSLOG" 3600)"
  FM_WAIT="$(vm_wait_merges_zero 1800 3 || echo null)"
  DU_FM="$(du_kib "$DATA")"
  log "force merge: ${FM% *} in ${FM#* }s (VM log); merges idle after ${FM_WAIT}s; du ${DU_FM} KiB"
  vm_metrics "$RUN/vm-metrics-after-force-merge.prom"
  bu vm-metrics "$RUN/vm-metrics-after-force-merge.prom" >"$RUN/vm-metrics-after-force-merge.json"
  bu put "$R" force_merge.status~="${FM% *}" force_merge.vm_reported_s="${FM#* }" \
    force_merge.merges_idle_wait_s="$FM_WAIT" du.after_force_merge_kib="$DU_FM" \
    du.after_force_merge_apparent_bytes="$(du_apparent_bytes "$DATA")" \
    du.after_force_merge_breakdown_kib="$(du_breakdown_json "$DATA")" \
    "vm_metrics_after_force_merge@=$RUN/vm-metrics-after-force-merge.json"
fi
if [[ $SYSTEM == hourwing && $FORCE_MERGE == 1 ]]; then
  echo force_merge >"$PHASE"
  log "hourwing force merge"
  T_FM0=$(now_ms)
  FM_BODY="$(bench_curl -s -X POST --max-time 3600 "$BASE/internal/force_merge")"
  FM_S=$(awk -v a="$T_FM0" -v b="$(now_ms)" 'BEGIN{printf "%.3f", (b-a)/1000}')
  DU_FM="$(du_kib "$DATA")"
  log "force merge: $FM_BODY in ${FM_S}s; du ${DU_FM} KiB"
  bu put "$R" force_merge.status~="$FM_BODY" force_merge.seconds="$FM_S" du.after_force_merge_kib="$DU_FM" \
    du.after_force_merge_apparent_bytes="$(du_apparent_bytes "$DATA")" \
    du.after_force_merge_breakdown_kib="$(du_breakdown_json "$DATA")"
fi

# ---------------------------------------------------------------- 6. stop, summarize
echo final_stop >"$PHASE"
sys_stop
sampler_stop
bu put "$R" final_stop.seconds="$SYS_STOP_S" final_stop.forced_kill="$SYS_STOP_FORCED" final_stop.exit_code="$SYS_EXIT_CODE" \
  "memory@=/dev/stdin" <<<"$(bu rss-stats "$MEM")"

if [[ $G2 == true ]]; then
  g2 headroom "$R" >"$RUN/headroom.json" || die "G2 sink comparison failed; see $RESULT"
  bu put "$R" "headroom@=$RUN/headroom.json"
fi

python3 -I - "$R" <<'PY'
import json, sys
p = sys.argv[1]
r = json.load(open(p))
rep = r.get("replay") or {}
acked = rep.get("acked_samples") or 0
series = r["dataset_manifest"]["active_series"]
mem = (r.get("memory") or {}).get("phases", {})
def ph(name, key):
    x = (mem.get(name) or {}).get(key) or {}
    return x
s = {
    "acked_samples": acked,
    "acked_samples_per_s": rep.get("acked_samples_per_s"),
    "replay_complete": rep.get("complete"),
    "replay_wall_s": rep.get("wall_seconds"),
    "requests_err": rep.get("requests_err"),
    "rss_peak_replay_kib": ph("replay", "rss_kib").get("max"),
    "rss_end_replay_kib": ph("replay", "rss_kib").get("last"),
    "rss_end_settle_kib": ph("settle", "rss_kib").get("last"),
    "phys_footprint_peak_replay_bytes": ph("replay", "phys_footprint_bytes").get("max"),
    "phys_footprint_end_settle_bytes": ph("settle", "phys_footprint_bytes").get("last"),
}
for k in ("rss_peak_replay_kib", "rss_end_settle_kib"):
    if s[k]:
        s[k.replace("_kib", "_bytes_per_active_series")] = round(s[k] * 1024 / series, 1)
du = r.get("du", {})
for k in ("before_stop_kib", "after_stop_kib", "after_restart_kib", "after_force_merge_kib"):
    if du.get(k) is not None and acked:
        s["bytes_per_sample_" + k.replace("_kib", "")] = round(du[k] * 1024 / acked, 4)
v = r.get("verify", {})
count_ok = v.get("series_count_ok")
s["series_count_checked"] = count_ok is not None
allow_missing_count = count_ok is None and not r.get("g2")
s["verify_ok"] = bool(v.get("export_ok")) and (count_ok is True or allow_missing_count)
hm = r.get("host_memory_at_start") or {}
s["host_swap_used_mib_at_start"] = hm.get("swap_used_mib")
s["host_compressor_mib_at_start"] = hm.get("compressor_occupied_mib")
vm = r.get("vm_metrics_before_stop")
if vm:
    s["vm_rows_added_to_storage"] = vm.get("vm_rows_added_to_storage_total")
    s["vm_rows_ignored"] = vm.get("vm_rows_ignored_sum")
    s["vm_all_rows_added"] = vm.get("vm_rows_added_to_storage_total") == acked
s.update(r.get("headroom", {}))
r["summary"] = s
json.dump(r, open(p, "w"), indent=2)
print(json.dumps(s, indent=2))
PY

if [[ $G2 == true ]]; then g2 check-run "$R"; fi
if [[ $KEEP_DATA != 1 ]]; then
  rm -rf "$DATA"
fi
log "result: $RESULT"
