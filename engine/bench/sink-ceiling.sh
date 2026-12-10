#!/usr/bin/env bash
# sink-ceiling.sh DATASET [CONCURRENCY...]
#
# Generator ceiling: replays DATASET into the null sink (`hourwing-loadgen sink`, snappy-decompresses
# every body and replies 204) at each concurrency (default 8 32 64) and reports acked samples/s.
# A formal ingest replay consumes the matching sink evidence and reports its measured headroom.
#
# Env: SINK_THREADS (default: all cores), SINK_DECODE (0: also decode protobuf when 1),
# CLIENT_THREADS (4), RESULTS_DIR.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

[[ $# -ge 1 ]] || die "usage: sink-ceiling.sh DATASET [CONCURRENCY...]"
DATASET=$1
shift
CONCS=("$@")
[[ ${#CONCS[@]} -gt 0 ]] || CONCS=(8 32 64)
CLIENT_THREADS="${CLIENT_THREADS:-4}"
SINK_THREADS="${SINK_THREADS:-$(getconf _NPROCESSORS_ONLN)}"
DAY="$(date +%Y-%m-%d)"
RESULTS_DIR="${RESULTS_DIR:-$BENCH_ROOT/results/$DAY}"

bench_init
require_loadgen
DS="$(dataset_dir "$DATASET")"
DSNAME="$(basename "$DS")"
RUN="$HOURWING_BENCH_DIR/runs/$DAY/sink-$DSNAME"
mkdir -p "$RUN" "$RESULTS_DIR"
prepare_loadgen "$DS" "$RUN"
if [[ $G2 == true ]]; then g2 manifest "$DS" ingest; fi
port_busy "$SINK_PORT" && die "port $SINK_PORT already in use"

SINK_ARGS=(sink --listen "$BENCH_LISTEN_IP:$SINK_PORT" --threads "$SINK_THREADS")
[[ ${SINK_DECODE:-0} == 1 ]] && SINK_ARGS+=(--decode)
log "start sink: $LOADGEN ${SINK_ARGS[*]}"
"$LOADGEN" "${SINK_ARGS[@]}" >"$RUN/sink.log" 2>&1 &
SINK_PID=$!
track_pid "$SINK_PID"
BASE="http://$BENCH_LISTEN_IP:$SINK_PORT"
deadline=$(( $(date +%s) + ${READY_TIMEOUT:-300} ))
until [[ "$(bench_curl -s --max-time 1 "$BASE/health" || true)" == OK ]]; do
  pid_alive "$SINK_PID" || die "sink exited; see $RUN/sink.log"
  (( $(date +%s) < deadline )) || die "sink readiness timed out; see $RUN/sink.log"
  sleep 0.1
done

for c in "${CONCS[@]}"; do
  out="$RESULTS_DIR/sink-$DSNAME-c$c.json"
  log "replay into sink, concurrency $c"
  raw="$RUN/sink-c$c.json"
  rm -f "$out" "$raw" "$RUN/progress-c$c.csv"
  peak_replay_settings "$c"
  loadgen_client replay "$BASE" "$DS" "$raw" "$RUN/progress-c$c.csv" "${REPLAY_ARGS[@]}" \
    >/dev/null 2>"$RUN/replay-c$c.log" || die "sink replay failed; see $RUN/replay-c$c.log"
  bu put "$raw" g2="$G2" loadgen="$LOADGEN_PROVENANCE" sink_command="$(json_argv "$LOADGEN" "${SINK_ARGS[@]}")" host="$(host_info_json)"
  if [[ $G2 == true ]]; then
    bu put "$raw" replay_settings="$REPLAY_SETTINGS" "dataset_manifest@=$DS/manifest.json"
    g2 sink-result "$raw" || die "G2 sink result did not qualify; see $raw"
  fi
  cp "$raw" "$out"
  python3 -I -c '
import json, sys
r = json.load(open(sys.argv[1]))
print("sink c=%-3d acked %d samples in %.3f s = %.0f samples/s; p50 %.3f ms p99 %.3f ms; client cpu user %.2f s sys %.2f s; nonresident-at-send %d" % (
  r["concurrency"], r["acked_samples"], r["wall_seconds"], r["acked_samples_per_s"], r["latency_ms"]["p50"], r["latency_ms"]["p99"],
  r["client_cpu_seconds"]["user"], r["client_cpu_seconds"]["sys"], r["disk_checks"]["requests_with_nonresident_pages_at_send"]))
' "$out"
done
bench_curl -s "$BASE/metrics" >"$RUN/sink-metrics.txt" || true
stop_pid "$SINK_PID" 10
log "results in $RESULTS_DIR/sink-$DSNAME-c*.json"
