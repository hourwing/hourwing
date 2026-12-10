#!/usr/bin/env bash
# Shared helpers for the phase-1 bench scripts. Source it; do not execute it.
# bash 3.2 compatible (macOS /bin/bash): no associative arrays, no mapfile.
#
# Every process started here is recorded in TRACKED_PIDS and stopped by cleanup_tracked (installed
# as an EXIT trap by bench_init). Nothing else is ever killed: no pkill, no killall.

BENCH_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENGINE_ROOT="$(cd "$BENCH_ROOT/.." && pwd)"
# Prefer the Hourwing settings and accept the previous names as fallbacks.
HOURWING_BENCH_DIR="${HOURWING_BENCH_DIR:-${CDB_BENCH_DIR:-/tmp/hourwing-bench}}"
LOADGEN="${HOURWING_LOADGEN:-${LOADGEN:-$ENGINE_ROOT/target/release/hourwing-loadgen}}"
VM_BIN="${VM_BIN:-$BENCH_ROOT/.cache/victoria-metrics-prod}"
# Pinned VM v1.155.0 binary hashes (see fetch-vm.sh).
BENCH_OS="$(uname -s)"
case "$BENCH_OS-$(uname -m)" in
  Darwin-arm64) VM_BINARY_SHA256=d5bb8869bfe53a3832e7f826a2090ce6c1832afc59d1ab1b66b2d22b13d9dfc6 ;;
  Linux-x86_64) VM_BINARY_SHA256=aca3c49816db88c0e48012772fcf2a94eb66aaccd925b35d397b8b6f7f40fb43 ;;
  Linux-aarch64) VM_BINARY_SHA256=5024a2a13237fbfbf7b276e60b7942cf0efb3bea5f53b5ca4b690e4d0719ca58 ;;
  *) VM_BINARY_SHA256=unknown ;;
esac
sha256_file() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'; }
HOURWING_BIN="${HOURWING_BIN:-${CDB_BIN:-$ENGINE_ROOT/target/release/hourwing}}"
BENCH_LISTEN_IP=127.0.0.1
LOADGEN_PROOF=
LOADGEN_PROVENANCE='{"mode":"local"}'
HOURWING_BENCH_REQUIRE_SPLIT="${HOURWING_BENCH_REQUIRE_SPLIT:-${CDB_BENCH_REQUIRE_SPLIT:-0}}"
HOURWING_BENCH_BIND="${HOURWING_BENCH_BIND:-${CDB_BENCH_BIND:-}}"
HOURWING_LOADGEN_HOST="${HOURWING_LOADGEN_HOST:-${CDB_LOADGEN_HOST:-}}"
HOURWING_LOADGEN_BIN="${HOURWING_LOADGEN_BIN:-${CDB_LOADGEN_BIN:-}}"
HOURWING_LOADGEN_DATASETS="${HOURWING_LOADGEN_DATASETS:-${CDB_LOADGEN_DATASETS:-}}"
G2=false
if [[ $HOURWING_BENCH_REQUIRE_SPLIT == 1 ]]; then G2=true; fi
VM_PORT="${VM_PORT:-8428}"
HOURWING_PORT="${HOURWING_PORT:-${CDB_PORT:-9201}}"
SINK_PORT="${SINK_PORT:-9301}"
# Large, only so verification queries over all series are not rejected; does not affect ingest.
VM_MAX_UNIQUE_TIMESERIES="${VM_MAX_UNIQUE_TIMESERIES:-1000000000}"
FOOTPRINT="${FOOTPRINT:-1}"
DISK_BUDGET_KIB="${DISK_BUDGET_KIB:-$((60 * 1024 * 1024))}"

TRACKED_PIDS=()

log() { echo "[$(date '+%H:%M:%S')] $*" >&2; }
die() { log "FATAL: $*"; exit 1; }
now_ms() { /usr/bin/perl -MTime::HiRes=time -e 'printf "%d\n", time*1000'; }
bu() { python3 -I "$BENCH_ROOT/benchutil.py" "$@"; }
g2() { python3 -B -I "$BENCH_ROOT/g2_acceptance.py" "$@"; }

# Shared settings for an unpaced replay against either a database or the sink.
peak_replay_settings() {
  local concurrency=$1
  REPLAY_ORDER="${ORDER:-series}"
  if [[ $G2 == true ]]; then
    REPLAY_ORDER="${ORDER:-shards}"
    [[ $REPLAY_ORDER == shards ]] || die "G2 throughput and sink require ORDER=shards"
  fi
  REPLAY_ARGS=(--concurrency "$concurrency" --threads "$CLIENT_THREADS" --order "$REPLAY_ORDER"
               --preload "${PRELOAD:-auto}" --progress-interval "${PROGRESS_INTERVAL_S:-1}")
  if [[ $G2 == true ]]; then
    REPLAY_SETTINGS="$(g2 settings "$concurrency" "$CLIENT_THREADS" "$REPLAY_ORDER" \
                      "${PRELOAD:-auto}" "${PROGRESS_INTERVAL_S:-1}")"
  fi
}

track_pid() { TRACKED_PIDS+=("$1"); }

untrack_pid() {
  local p keep=()
  for p in "${TRACKED_PIDS[@]:-}"; do
    [[ -n $p && $p != "$1" ]] && keep+=("$p")
  done
  TRACKED_PIDS=("${keep[@]:-}")
}

pid_alive() {
  local st
  kill -0 "$1" 2>/dev/null || return 1
  st="$(ps -o stat= -p "$1" 2>/dev/null | tr -d ' ')"
  [[ -n $st && $st != Z* ]]
}

ms_to_s() { echo "$(( $1 / 1000 )).$(printf '%03d' $(( $1 % 1000 )))"; }

# stop_pid PID TIMEOUT_S: SIGTERM, wait up to TIMEOUT_S, then SIGKILL. Must run in the shell that
# started PID (not in $(...)), so `wait` can reap it. Sets STOP_S, STOP_FORCED (0|1), STOP_RC.
stop_pid() {
  local pid=$1 timeout=${2:-120} t0 deadline
  STOP_FORCED=0
  STOP_RC=0
  t0=$(now_ms)
  if pid_alive "$pid"; then
    kill -TERM "$pid" 2>/dev/null || true
    deadline=$(( $(date +%s) + timeout ))
    while pid_alive "$pid"; do
      if (( $(date +%s) >= deadline )); then
        log "pid $pid did not exit within ${timeout}s after SIGTERM; sending SIGKILL"
        kill -KILL "$pid" 2>/dev/null || true
        STOP_FORCED=1
        break
      fi
      sleep 0.2
    done
  fi
  wait "$pid" 2>/dev/null || STOP_RC=$?
  untrack_pid "$pid"
  STOP_S="$(ms_to_s $(( $(now_ms) - t0 )))"
}

cleanup_tracked() {
  local p
  for p in "${TRACKED_PIDS[@]:-}"; do
    [[ -n $p ]] || continue
    if pid_alive "$p"; then
      log "cleanup: stopping tracked pid $p"
      stop_pid "$p" 120 || true
    fi
  done
  TRACKED_PIDS=()
}

bench_init() {
  [[ -n $HOURWING_BENCH_DIR && $HOURWING_BENCH_DIR != / ]] || die "bad HOURWING_BENCH_DIR"
  mkdir -p "$HOURWING_BENCH_DIR"/{datasets,data,runs}
  trap 'cleanup_tracked' EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

# Resolves a dataset name (under $HOURWING_BENCH_DIR/datasets) or path to an absolute directory.
dataset_dir() {
  local d=$1
  [[ $d == /* ]] || d="$HOURWING_BENCH_DIR/datasets/$d"
  [[ -f $d/manifest.json && -f $d/payloads.bin ]] || die "dataset $1 not found (no manifest.json/payloads.bin in $d)"
  (cd "$d" && pwd)
}

manifest_get() { bu get "$1/manifest.json" "$2"; }

# fresh_dir DIR: removes and recreates a directory, only below $HOURWING_BENCH_DIR/data/.
fresh_dir() {
  local d=$1
  case "$d" in
    "$HOURWING_BENCH_DIR"/data/?*) ;;
    *) die "refusing to wipe $d (not below $HOURWING_BENCH_DIR/data/)" ;;
  esac
  rm -rf "$d"
  mkdir -p "$d"
}

du_kib() { du -sk "$1" | awk '{print $1}'; }
# Apparent size in bytes (sum of file lengths), for comparison with allocated blocks.
du_apparent_bytes() { python3 -I "$BENCH_ROOT/host_metrics.py" apparent-bytes "$1"; }
# JSON object {subdir: KiB} for the immediate children of a directory.
du_breakdown_json() {
  local d=$1 first=1 out="{" e n k
  for e in "$d"/* "$d"/.[!.]*; do
    [[ -e $e ]] || continue
    n="$(basename "$e")"
    k="$(du -sk "$e" | awk '{print $1}')"
    [[ $first == 1 ]] || out+=","
    out+="\"$n\":$k"
    first=0
  done
  echo "$out}"
}

check_disk_budget() {
  local used free
  used=$(du_kib "$HOURWING_BENCH_DIR")
  free=$(df -k "$HOURWING_BENCH_DIR" | awk 'NR==2 {print $4}')
  log "disk: $HOURWING_BENCH_DIR uses $((used / 1024)) MiB (budget $((DISK_BUDGET_KIB / 1024)) MiB), $((free / 1024 / 1024)) GiB free"
  (( used < DISK_BUDGET_KIB )) || die "$HOURWING_BENCH_DIR exceeds the disk budget"
  (( free > 20 * 1024 * 1024 )) || die "less than 20 GiB free on the bench volume"
}

port_busy() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }

require_loadgen() {
  [[ -x $LOADGEN ]] || die "$LOADGEN missing; run: cargo build --release -p hourwing-loadgen (in $ENGINE_ROOT)"
}

# prepare_loadgen DATASET LOG_DIR: verify split configuration before any server starts.
# An empty dataset does a host-only preflight for the Linux gate.
prepare_loadgen() {
  local ds=$1 logs=$2 port
  for port in "$VM_PORT" "$HOURWING_PORT" "$SINK_PORT"; do
    [[ $port =~ ^[1-9][0-9]{0,4}$ ]] && (( port <= 65535 )) ||
      die "benchmark listen ports must be integers from 1 to 65535"
  done
  if [[ -z $HOURWING_LOADGEN_HOST && -z $HOURWING_BENCH_BIND && -z $HOURWING_LOADGEN_BIN &&
        -z $HOURWING_LOADGEN_DATASETS && $HOURWING_BENCH_REQUIRE_SPLIT != 1 ]]; then
    return 0
  fi
  local args=(check)
  if [[ -n $ds ]]; then args+=("$ds"); fi
  LOADGEN_PROOF="$logs/loadgen-preflight.json"
  python3 -B -I "$BENCH_ROOT/split-loadgen.py" "${args[@]}" >"$LOADGEN_PROOF" 2>"$logs/loadgen-preflight.log" ||
    die "split loadgen preflight failed; see $logs/loadgen-preflight.log"
  BENCH_LISTEN_IP="$(bu get "$LOADGEN_PROOF" provenance.database.ip)"
  LOADGEN_PROVENANCE="$(bu get "$LOADGEN_PROOF" provenance)"
}

# loadgen_client ACTION BASE DATASET RESULT PROGRESS_OR_DASH ARGS...
loadgen_client() {
  local action=$1 base=$2 ds=$3 result=$4 progress=$5
  shift 5
  if [[ -n $LOADGEN_PROOF ]]; then
    python3 -B -I "$BENCH_ROOT/split-loadgen.py" run "$LOADGEN_PROOF" "$action" "$base" "$result" "$progress" "$@"
  else
    local url=$base
    if [[ $action == replay ]]; then url="$base/api/v1/write"; fi
    if [[ $progress != - ]]; then set -- "$@" --progress "$progress"; fi
    "$LOADGEN" "$action" --url "$url" --dir "$ds" --result "$result" "$@"
  fi
}

bench_curl() { curl --noproxy '*' "$@"; }

# ----------------------------------------------------------------------------- systems

bench_system() {
  case $1 in
    vm|hourwing) printf '%s\n' "$1" ;;
    cdb) printf '%s\n' hourwing ;;
    *) die "unknown SYSTEM $1 (vm|hourwing)" ;;
  esac
}

sys_port() {
  case $1 in
    vm) echo "$VM_PORT" ;;
    hourwing) echo "$HOURWING_PORT" ;;
    *) die "unknown SYSTEM $1 (vm|hourwing)" ;;
  esac
}

# Sets SYS_CMD (array) for SYSTEM and DATA_DIR.
sys_cmd() {
  local sys=$1 data=$2
  case $sys in
    vm)
      SYS_CMD=("$VM_BIN" "-storageDataPath=$data" "-httpListenAddr=$BENCH_LISTEN_IP:$VM_PORT"
        "-retentionPeriod=100y" "-search.maxUniqueTimeseries=$VM_MAX_UNIQUE_TIMESERIES")
      ;;
    hourwing)
      SYS_CMD=("$HOURWING_BIN" --data-dir "$data" --listen "$BENCH_LISTEN_IP:$HOURWING_PORT")
      ;;
    *) die "unknown SYSTEM $sys" ;;
  esac
}

sys_check_binary() {
  case $1 in
    vm)
      [[ -x $VM_BIN ]] || die "$VM_BIN missing; run bench/fetch-vm.sh"
      local got; got="$(sha256_file "$VM_BIN")"
      [[ $got == "$VM_BINARY_SHA256" ]] || die "$VM_BIN sha256 $got != $VM_BINARY_SHA256"
      ;;
    hourwing)
      [[ -x $HOURWING_BIN ]] || die "$HOURWING_BIN missing; run: cargo build --release (in $ENGINE_ROOT)"
      ;;
  esac
}

sys_version() {
  case $1 in
    vm) "$VM_BIN" -version 2>/dev/null | head -1 ;;
    hourwing)
      local rev; rev="$(git -C "$ENGINE_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
      local dirty; dirty="$(git -C "$ENGINE_ROOT" status --porcelain 2>/dev/null | head -1)"
      echo "hourwing git:$rev${dirty:+ (dirty tree)} bin-sha256:$(sha256_file "$HOURWING_BIN")"
      ;;
  esac
}

sys_base_url() { echo "http://$BENCH_LISTEN_IP:$(sys_port "$1")"; }

sys_is_ready() {
  local base; base="$(sys_base_url "$1")"
  case $1 in
    vm) [[ "$(bench_curl -s --max-time 2 "$base/health" 2>/dev/null)" == "OK" ]] ;;
    hourwing) [[ "$(bench_curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$base/health" 2>/dev/null)" == "200" ]] ;;
  esac
}

# sys_start SYSTEM DATA_DIR LOGFILE -> sets SYS_PID, SYS_READY_S
sys_start() {
  local sys=$1 data=$2 logf=$3 port t0
  port="$(sys_port "$sys")"
  port_busy "$port" && die "port $port is already in use by another process; not starting $sys"
  sys_cmd "$sys" "$data"
  log "start $sys: ${SYS_CMD[*]}"
  t0=$(now_ms)
  "${SYS_CMD[@]}" >>"$logf" 2>&1 &
  SYS_PID=$!
  track_pid "$SYS_PID"
  local deadline=$(( $(date +%s) + ${READY_TIMEOUT:-300} ))
  until sys_is_ready "$sys"; do
    pid_alive "$SYS_PID" || die "$sys exited during startup; see $logf"
    (( $(date +%s) < deadline )) || die "$sys not ready after ${READY_TIMEOUT:-300}s; see $logf"
    sleep 0.1
  done
  SYS_READY_S="$(ms_to_s $(( $(now_ms) - t0 )))"
  if [[ $BENCH_OS == Linux ]]; then
    # Linux truncates comm to 15 bytes. Compare executable inodes, including symlinked binaries.
    [[ /proc/$SYS_PID/exe -ef ${SYS_CMD[0]} ]] || die "pid $SYS_PID does not run ${SYS_CMD[0]}"
  else
    local comm; comm="$(ps -o comm= -p "$SYS_PID")"
    [[ $comm == "${SYS_CMD[0]}" || $comm == *"$(basename "${SYS_CMD[0]}")"* ]] || die "pid $SYS_PID is $comm, not ${SYS_CMD[0]}"
  fi
  log "$sys ready (pid $SYS_PID) after ${SYS_READY_S}s"
}

# sys_stop -> sets SYS_STOP_S, SYS_STOP_FORCED, SYS_EXIT_CODE
sys_stop() {
  stop_pid "$SYS_PID" "${STOP_TIMEOUT:-600}"
  SYS_STOP_S=$STOP_S
  SYS_STOP_FORCED=$STOP_FORCED
  SYS_EXIT_CODE=$STOP_RC
  log "stopped pid $SYS_PID in ${SYS_STOP_S}s (forced=$SYS_STOP_FORCED exit=$SYS_EXIT_CODE)"
  SYS_PID=
}

# ----------------------------------------------------------------------------- memory sampler

# sampler_loop PID CSV INTERVAL_S PHASE_FILE: appends one row per interval until PID exits.
# Columns: unix_ms,phase,rss_kib,phys_footprint_bytes,phys_footprint_peak_bytes,footprint_ms
sampler_loop() {
  local pid=$1 csv=$2 iv=$3 pf=$4 t0 t1 rss fp fpk out phase
  [[ -s $csv ]] || echo "unix_ms,phase,rss_kib,phys_footprint_bytes,phys_footprint_peak_bytes,footprint_ms" >"$csv"
  local next elapsed footprint_ms use_footprint=0
  if [[ $BENCH_OS == Darwin && $FOOTPRINT == 1 ]] && command -v footprint >/dev/null; then
    use_footprint=1
  fi
  next=$(now_ms)
  while pid_alive "$pid"; do
    # Phase first, so a sample is attributed to the phase it was taken in.
    phase="$(cat "$pf" 2>/dev/null || echo unknown)"
    t0=$(now_ms)
    rss="$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ')" || break
    [[ -n $rss && $rss != 0 ]] || break   # gone or exiting
    fp=
    fpk=
    footprint_ms=
    if (( use_footprint )); then
      out="$(footprint -p "$pid" -f bytes --noCategories 2>/dev/null || true)"
      fp="$(awk '/phys_footprint:/ && $2 ~ /^[0-9]+$/ {print $2; exit}' <<<"$out")"
      fpk="$(awk '/phys_footprint_peak:/ && $2 ~ /^[0-9]+$/ {print $2; exit}' <<<"$out")"
      if [[ -n $fp || -n $fpk ]]; then
        t1=$(now_ms)
        footprint_ms=$((t1 - t0))
      fi
    fi
    echo "$t0,$phase,$rss,$fp,$fpk,$footprint_ms" >>"$csv"
    # Fixed-rate schedule: sleep until the next tick instead of a full interval after the work.
    next=$((next + ${iv%.*} * 1000))
    elapsed=$(( next - $(now_ms) ))
    if (( elapsed > 0 )); then sleep "$(awk -v ms="$elapsed" 'BEGIN{printf "%.3f", ms/1000}')"; else next=$(now_ms); fi
  done
}

# sampler_start PID CSV INTERVAL PHASE_FILE -> sets SAMPLER_PID
sampler_start() {
  sampler_loop "$@" &
  SAMPLER_PID=$!
  track_pid "$SAMPLER_PID"
}

sampler_stop() {
  [[ -n ${SAMPLER_PID:-} ]] || return 0
  stop_pid "$SAMPLER_PID" 10 || true
  SAMPLER_PID=
}

# ----------------------------------------------------------------------------- VictoriaMetrics

# vm_metrics FILE: saves /metrics to FILE.
vm_metrics() { bench_curl -fsS --max-time 30 "$(sys_base_url vm)/metrics" -o "$1"; }

# vm_wait_pending_zero TIMEOUT_S STABLE_POLLS: waits until both vm_pending_rows gauges are 0 for
# STABLE_POLLS consecutive 1 s polls. Prints the seconds waited.
vm_wait_pending_zero() {
  local timeout=${1:-600} need=${2:-5} stable=0 tmp t0 sr ir
  tmp="$(mktemp "$HOURWING_BENCH_DIR/runs/.metrics.XXXXXX")"
  t0=$(date +%s)
  while (( $(date +%s) - t0 < timeout )); do
    if vm_metrics "$tmp" 2>/dev/null; then
      sr="$(bu prom "$tmp" 'vm_pending_rows{type="storage"}')"
      ir="$(bu prom "$tmp" 'vm_pending_rows{type="indexdb"}')"
      if [[ $sr == 0 && $ir == 0 ]]; then stable=$((stable + 1)); else stable=0; fi
      if (( stable >= need )); then
        rm -f "$tmp"
        echo $(( $(date +%s) - t0 ))
        return 0
      fi
    fi
    sleep 1
  done
  rm -f "$tmp"
  return 1
}

# vm_wait_merges_zero TIMEOUT_S STABLE_POLLS: waits until vm_active_merges (all types) and
# vm_active_force_merges are 0 for STABLE_POLLS consecutive polls.
vm_wait_merges_zero() {
  local timeout=${1:-1800} need=${2:-3} stable=0 tmp t0 am fm
  tmp="$(mktemp "$HOURWING_BENCH_DIR/runs/.metrics.XXXXXX")"
  t0=$(date +%s)
  while (( $(date +%s) - t0 < timeout )); do
    if vm_metrics "$tmp" 2>/dev/null; then
      am="$(bu vm-metrics "$tmp" | python3 -I -c 'import json,sys; print(int(json.load(sys.stdin)["vm_active_merges_sum"]))')"
      fm="$(bu prom "$tmp" vm_active_force_merges)"
      if [[ $am == 0 && ${fm:-0} == 0 ]]; then stable=$((stable + 1)); else stable=0; fi
      if (( stable >= need )); then
        rm -f "$tmp"
        echo $(( $(date +%s) - t0 ))
        return 0
      fi
    fi
    sleep 1
  done
  rm -f "$tmp"
  return 1
}

# vm_force_merge LOGFILE TIMEOUT_S: triggers /internal/force_merge and waits for VM to log the
# result. Prints "<status> <vm reported seconds>"; status is ok|skipped_no_space|error|timeout.
vm_force_merge() {
  local logf=$1 timeout=${2:-3600} lines0 t0 tail_out secs
  lines0=$(wc -l <"$logf" | tr -d ' ')
  bench_curl -fsS --max-time 30 "$(sys_base_url vm)/internal/force_merge" >/dev/null
  t0=$(date +%s)
  while (( $(date +%s) - t0 < timeout )); do
    tail_out="$(tail -n +"$((lines0 + 1))" "$logf")"
    if grep -q 'cannot initiate force merge' <<<"$tail_out"; then
      echo "skipped_no_space 0"
      return 0
    fi
    if grep -q 'error in forced merge' <<<"$tail_out"; then
      echo "error 0"
      return 0
    fi
    secs="$(grep -o 'has been successfully finished in [0-9.]* seconds' <<<"$tail_out" | head -1 | awk '{print $6}')"
    if [[ -n $secs ]]; then
      echo "ok $secs"
      return 0
    fi
    sleep 1
  done
  echo "timeout 0"
}

# vm_series_count -> prints the number from /api/v1/series/count (empty on failure).
sys_series_count() {
  local tmp code
  tmp="$(mktemp "$HOURWING_BENCH_DIR/runs/.count.XXXXXX")"
  code="$(bench_curl -s -o "$tmp" -w '%{http_code}' --max-time 120 "$(sys_base_url "$1")/api/v1/series/count" || true)"
  if [[ $code == 200 ]]; then bu series-count "$tmp"; else echo ""; fi
  rm -f "$tmp"
}

host_info_json() { python3 -I "$BENCH_ROOT/host_metrics.py" host; }
host_mem_json() { python3 -I "$BENCH_ROOT/host_metrics.py" memory; }

# json_str TEXT: JSON-encodes a string.
json_str() { python3 -I -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$1"; }

# json_argv ARGS...: JSON array of strings.
json_argv() { python3 -I -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@"; }
