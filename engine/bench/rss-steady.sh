#!/usr/bin/env bash
# rss-steady.sh SYSTEM DATASET [RUN_ID]
#
# Steady-state memory per active series: fresh data dir -> start -> replay DATASET paced at the
# real-time rate (active_series / 15 samples per second, i.e. one scrape round per 15 s) for
# DURATION_S -> sample RSS and phys_footprint every SAMPLE_INTERVAL_S -> report the median over the
# second half of the paced run divided by active series, plus memory after a POST_S idle period.
#
# The data set must have at least DURATION_S / 15 rounds (replaying data twice would duplicate
# timestamps), e.g. 40 rounds for the default 10 minutes.
#
# Env: DURATION_S (600), SAMPLE_INTERVAL_S (5), POST_S (60), CONC (32), CLIENT_THREADS (4),
# RESULTS_DIR (engine/bench/results/<date>), KEEP_DATA (0).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

[[ $# == 2 || $# == 3 ]] || die "usage: rss-steady.sh vm|hourwing DATASET [RUN_ID]"
SYSTEM="$(bench_system "$1")"
DATASET=$2
RUN_ID="${3:-1}"
DURATION_S="${DURATION_S:-600}"
SAMPLE_INTERVAL_S="${SAMPLE_INTERVAL_S:-5}"
POST_S="${POST_S:-60}"
CONC="${CONC:-32}"
CLIENT_THREADS="${CLIENT_THREADS:-4}"
KEEP_DATA="${KEEP_DATA:-0}"
DAY="$(date +%Y-%m-%d)"
RESULTS_DIR="${RESULTS_DIR:-$BENCH_ROOT/results/$DAY}"

bench_init
DS="$(dataset_dir "$DATASET")"
DSNAME="$(basename "$DS")"
NAME="$SYSTEM-$DSNAME-rss-run$RUN_ID"
RUN="$HOURWING_BENCH_DIR/runs/$DAY/$NAME"
DATA="$HOURWING_BENCH_DIR/data/$SYSTEM-rss"
RESULT="$RESULTS_DIR/$NAME.json"
mkdir -p "$RUN" "$RESULTS_DIR"
rm -f "$RUN"/*.csv "$RUN"/*.log "$RUN"/*.json "$RUN"/*.prom "$RESULT"
prepare_loadgen "$DS" "$RUN"
if [[ $G2 == true ]]; then
  g2 manifest "$DS" rss-steady
  [[ $DURATION_S == 1800 && $SAMPLE_INTERVAL_S =~ ^[1-5]$ ]] ||
    die "G2 RSS requires DURATION_S=1800 and SAMPLE_INTERVAL_S from 1 to 5 seconds"
fi
if [[ -z $LOADGEN_PROOF ]]; then require_loadgen; fi
sys_check_binary "$SYSTEM"
check_disk_budget
fresh_dir "$DATA"

ACTIVE="$(manifest_get "$DS" active_series)"
ROUNDS="$(manifest_get "$DS" rounds)"
RATE="$(python3 -I -c 'import sys; print(int(sys.argv[1]) / 15.0)' "$ACTIVE")"
DATA_S=$(( ROUNDS * 15 ))
if (( DURATION_S > DATA_S )); then
  die "dataset covers only ${DATA_S}s of real time ($ROUNDS rounds); generate >= $(( (DURATION_S + 14) / 15 )) rounds"
fi
BASE="$(sys_base_url "$SYSTEM")"
SYSLOG="$RUN/$SYSTEM.log"
PHASE="$RUN/phase"
MEM="$RUN/memory.csv"

R="$RESULT"
sys_cmd "$SYSTEM" "$DATA"
bu put "$R" kind~=rss-steady system~="$SYSTEM" run_id~="$RUN_ID" dataset~="$DSNAME" dataset_dir~="$DS" \
  g2="$G2" loadgen="$LOADGEN_PROVENANCE" "dataset_manifest@=$DS/manifest.json" active_series="$ACTIVE" rate_samples_per_s="$RATE" \
  duration_s="$DURATION_S" post_s="$POST_S" sample_interval_s="$SAMPLE_INTERVAL_S" concurrency="$CONC" \
  system_command="$(json_argv "${SYS_CMD[@]}")" system_version~="$(sys_version "$SYSTEM")" \
  host="$(host_info_json)" host_memory_at_start="$(host_mem_json)" started_at~="$(date -u +%Y-%m-%dT%H:%M:%SZ)" raw_dir~="$RUN" \
  harness_command="$(json_argv "$0" "$@")"

echo startup >"$PHASE"
sys_start "$SYSTEM" "$DATA" "$SYSLOG"
sampler_start "$SYS_PID" "$MEM" "$SAMPLE_INTERVAL_S" "$PHASE"
sleep 2
if [[ $G2 == true ]]; then echo client >"$PHASE"; else echo paced >"$PHASE"; fi
log "paced replay at $RATE samples/s for ${DURATION_S}s"
loadgen_client replay "$BASE" "$DS" "$RUN/replay.json" "$RUN/replay-progress.csv" \
  --concurrency "$CONC" --threads "$CLIENT_THREADS" \
  --rate "$RATE" --duration "$DURATION_S" --preload "${PRELOAD:-auto}" \
  >/dev/null 2>"$RUN/replay.log" || {
    if [[ -n $LOADGEN_PROOF ]]; then die "remote replay failed; see $RUN/replay.log"; fi
    log "replay exited non-zero (see $RUN/replay.log)"
  }
bu put "$R" "replay@=$RUN/replay.json" host_memory_after_paced="$(host_mem_json)"
echo post >"$PHASE"
log "idle ${POST_S}s after the paced run"
sleep "$POST_S"
if [[ $SYSTEM == vm ]]; then
  vm_metrics "$RUN/vm-metrics-end.prom"
  bu vm-metrics "$RUN/vm-metrics-end.prom" >"$RUN/vm-metrics-end.json"
  bu put "$R" "vm_metrics_end@=$RUN/vm-metrics-end.json"
fi
COUNT="$(sys_series_count "$SYSTEM")"
echo final_stop >"$PHASE"
sys_stop
sampler_stop
bu put "$R" series_count="${COUNT:-null}" du_kib="$(du_kib "$DATA")" \
  stop.seconds="$SYS_STOP_S" stop.forced_kill="$SYS_STOP_FORCED" stop.exit_code="$SYS_EXIT_CODE" \
  "memory@=/dev/stdin" <<<"$(bu rss-stats "$MEM")"

if [[ $G2 == true ]]; then
  if ! g2 rss-window "$R" "$MEM" >"$RUN/rss-window.json"; then
    bu put "$R" "rss_window@=$RUN/rss-window.json"
    die "G2 RSS window did not qualify; see $RUN/rss-window.json and $RUN/replay.json"
  fi
  bu put "$R" "rss_window@=$RUN/rss-window.json"
fi

python3 -I - "$R" <<'PY'
import json, sys
p = sys.argv[1]
r = json.load(open(p))
n = r["active_series"]
ph = r["memory"]["phases"]
paced = ph.get("paced") or {}
post = ph.get("post") or {}
rep = r.get("replay") or {}
def per(x, scale):
    return None if x is None else round(x * scale / n, 1)
s = {
    "achieved_samples_per_s": rep.get("acked_samples_per_s"),
    "target_samples_per_s": r["rate_samples_per_s"],
    "max_pacing_lag_ms": rep.get("max_pacing_lag_ms"),
    "requests_err": rep.get("requests_err"),
    "rss_median_last_half_kib": paced.get("last_half", {}).get("rss_kib_median"),
    "phys_footprint_median_last_half_bytes": paced.get("last_half", {}).get("phys_footprint_bytes_median"),
    "rss_after_run_kib": (post.get("rss_kib") or {}).get("last"),
    "phys_footprint_after_run_bytes": (post.get("phys_footprint_bytes") or {}).get("last"),
    "rss_peak_kib": ((r["memory"].get("all") or {}).get("rss_kib") or {}).get("max"),
}
if r.get("g2"):
    window = r["rss_window"]
    for key in ("rss_median_last_half_kib", "rss_peak_kib", "acked_samples", "expected_samples",
                "actual_send_s", "target_duration_s", "target_samples_per_s", "achieved_samples_per_s"):
        s[key] = window[key]
    s["rss_window_samples"] = window["samples"]
    s["rss_window_max_gap_ms"] = window["max_gap_ms"]
    s["phys_footprint_median_last_half_bytes"] = None
s["rss_bytes_per_active_series"] = per(s["rss_median_last_half_kib"], 1024)
s["phys_footprint_bytes_per_active_series"] = per(s["phys_footprint_median_last_half_bytes"], 1)
s["rss_after_run_bytes_per_active_series"] = per(s["rss_after_run_kib"], 1024)
hm = r.get("host_memory_at_start") or {}
s["host_swap_used_mib_at_start"] = hm.get("swap_used_mib")
s["host_compressor_mib_at_start"] = hm.get("compressor_occupied_mib")
r["summary"] = s
json.dump(r, open(p, "w"), indent=2)
print(json.dumps(s, indent=2))
PY

if [[ $G2 == true ]]; then g2 check-run "$R"; fi
[[ $KEEP_DATA == 1 ]] || rm -rf "$DATA"
log "result: $RESULT"
