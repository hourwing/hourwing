#!/usr/bin/env bash
# Exercise the same shell functions and JSON/CSV readers as ingest.sh and rss-steady.sh.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/data/nested"
[[ $(du_apparent_bytes "$tmp/data") == 0 ]]
[[ $(du_apparent_bytes "$tmp/missing" 2>/dev/null) == null ]]
printf abc >"$tmp/data/.hidden"
ln -s .hidden "$tmp/data/link"
ln -s .. "$tmp/data/nested/cycle"
python3 -I -c 'import sys; open(sys.argv[1], "wb").truncate(2**32 + 1)' "$tmp/data/nested/sparse file"

echo paced >"$tmp/phase"
sleep 2 &
pid=$!
sampler_loop "$pid" "$tmp/mem.csv" 1 "$tmp/phase"
wait "$pid"
bu put "$tmp/run.json" host="$(host_info_json)" host_memory_at_start="$(host_mem_json)" \
  du.after_restart_kib="$(du_kib "$tmp/data")" du.after_restart_apparent_bytes="$(du_apparent_bytes "$tmp/data")" \
  memory="$(bu rss-stats "$tmp/mem.csv")"
python3 -I - "$tmp/run.json" "$tmp/mem.csv" <<'PY'
import csv
import hashlib
import json
import os
import subprocess
import sys

with open(sys.argv[1]) as f:
    run = json.load(f)
with open(sys.argv[2]) as f:
    samples = list(csv.DictReader(f))
host = run["host"]
mem = run["host_memory_at_start"]
disk = run["du"]
stats = run["memory"]["phases"]["paced"]
assert host["kernel"] == os.uname().release and host["cpu"]
assert host["hostname_hash"] == hashlib.sha256(subprocess.check_output(["hostname"])).hexdigest()[:12]
assert disk["after_restart_apparent_bytes"] == 2**32 + 4
assert 0 < disk["after_restart_kib"] * 1024 < disk["after_restart_apparent_bytes"]
assert stats["rss_kib"]["min"] > 0
if sys.platform == "linux":
    assert mem["page_size"] == os.sysconf("SC_PAGE_SIZE")
    with open("/proc/meminfo") as f:
        total = next(line.split()[1] for line in f if line.startswith("MemTotal:"))
    assert host["os"].startswith("Linux") and host["mem_bytes"] == int(total) * 1024
    assert host["cores"] == int(subprocess.check_output(["getconf", "_NPROCESSORS_ONLN"]))
    assert mem["free_mib"] >= 0 and mem["swap_used_mib"] >= 0
    assert all(mem[key] is None for key in ("compressor_stored_mib", "compressor_occupied_mib", "wired_mib"))
    assert all(row[key] == "" for row in samples for key in
               ("phys_footprint_bytes", "phys_footprint_peak_bytes", "footprint_ms"))
    assert stats["phys_footprint_bytes"] is None and stats["phys_footprint_peak_bytes_max"] is None
elif sys.platform == "darwin":
    header = subprocess.check_output(["vm_stat"], text=True).splitlines()[0]
    assert "page size of {} bytes".format(mem["page_size"]) in header
    assert host["os"] == "macOS " + subprocess.check_output(["sw_vers", "-productVersion"], text=True).strip()
    for field, key in (("mem_bytes", "hw.memsize"), ("cores", "hw.ncpu")):
        assert host[field] == int(subprocess.check_output(["sysctl", "-n", key]))
    assert mem["compressor_occupied_mib"] >= 0 and mem["wired_mib"] >= 0
print(json.dumps(dict(host=host, host_memory=mem, disk=disk, sample=samples[0])))
PY
