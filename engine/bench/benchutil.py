#!/usr/bin/env python3
"""Small stdlib-only helpers for the bench shell scripts. Always run as `python3 -I benchutil.py`.

Commands:
  put FILE ASSIGN...      update a JSON object file (created if missing). ASSIGN is one of
                          key=JSON  (value parsed as JSON)
                          key~=TEXT (value is the literal string)
                          key@=PATH (value is the JSON in PATH; for JSON-lines, the last line)
                          Dotted keys create nested objects.
  get FILE KEY            print a value (dotted key) from a JSON file; strings unquoted.
  rss-stats CSV           memory statistics from a sampler CSV, as JSON.
  vm-metrics FILE         selected VictoriaMetrics /metrics values, as JSON.
  prom FILE NAME          one value from a Prometheus text exposition file (exact series name).
  series-count FILE       data[0] of a VM /api/v1/series/count response.
  now-ms                  current unix time in milliseconds.
"""

import json
import os
import statistics
import sys
import time


def load_json(path):
    with open(path, encoding="utf-8") as f:
        text = f.read().strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        lines = [ln for ln in text.splitlines() if ln.strip()]
        return json.loads(lines[-1])


def set_dotted(obj, key, value):
    parts = key.split(".")
    for p in parts[:-1]:
        if not isinstance(obj.get(p), dict):
            obj[p] = {}
        obj = obj[p]
    obj[parts[-1]] = value


def get_dotted(obj, key):
    for p in key.split("."):
        if not isinstance(obj, dict) or p not in obj:
            return None
        obj = obj[p]
    return obj


def cmd_put(path, assigns):
    try:
        obj = load_json(path) or {}
    except FileNotFoundError:
        obj = {}
    for a in assigns:
        i = a.find("=")
        if i <= 0:
            sys.exit(f"benchutil put: bad assignment {a!r}")
        op, rest = a[i - 1], a[i + 1 :]
        if op == "@":
            k = a[: i - 1]
            try:
                val = load_json(rest)
            except (FileNotFoundError, json.JSONDecodeError):
                val = None
        elif op == "~":
            k, val = a[: i - 1], rest
        else:
            k = a[:i]
            try:
                val = json.loads(rest)
            except json.JSONDecodeError:
                sys.exit(f"benchutil put: value for {k!r} is not valid JSON: {rest!r} (use {k}~=TEXT)")
        set_dotted(obj, k, val)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, sort_keys=False)
        f.write("\n")
    os.replace(tmp, path)


def cmd_get(path, key):
    v = get_dotted(load_json(path), key)
    if v is None:
        print("")
    elif isinstance(v, str):
        print(v)
    else:
        print(json.dumps(v))


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def stats(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return {
        "count": len(vals),
        "min": min(vals),
        "max": max(vals),
        "median": statistics.median(vals),
        "first": vals[0],
        "last": vals[-1],
    }


def cmd_rss_stats(path):
    """CSV columns: unix_ms,phase,rss_kib,phys_footprint_bytes. Reports per phase and overall;
    `last_half` is the second half (by time) of all samples of the phase."""
    rows = []
    with open(path, encoding="utf-8") as f:
        header = f.readline().strip().split(",")
        for line in f:
            cells = line.rstrip("\n").split(",")
            if len(cells) != len(header):
                continue
            r = dict(zip(header, cells))
            rows.append((int(r["unix_ms"]), r["phase"], num(r["rss_kib"]), num(r["phys_footprint_bytes"]), num(r.get("phys_footprint_peak_bytes", ""))))

    def summarize(rs):
        if not rs:
            return None
        # Second half by time, not by row count (sampling intervals can vary).
        mid = (rs[0][0] + rs[-1][0]) / 2
        half = [r for r in rs if r[0] >= mid]
        peaks = [r[4] for r in rs if r[4] is not None]
        return {
            "samples": len(rs),
            "from_unix_ms": rs[0][0],
            "to_unix_ms": rs[-1][0],
            "rss_kib": stats([r[2] for r in rs]),
            "phys_footprint_bytes": stats([r[3] for r in rs]),
            # The kernel's own lifetime peak (footprint -f), which catches peaks between samples.
            "phys_footprint_peak_bytes_max": max(peaks) if peaks else None,
            "last_half": {
                "samples": len(half),
                "rss_kib_median": (stats([r[2] for r in half]) or {}).get("median"),
                "phys_footprint_bytes_median": (stats([r[3] for r in half]) or {}).get("median"),
            },
        }

    phases = []
    for r in rows:
        if r[1] not in phases:
            phases.append(r[1])
    out = {"csv": path, "all": summarize(rows), "phases": {p: summarize([r for r in rows if r[1] == p]) for p in phases}}
    print(json.dumps(out))


def parse_prom(path):
    vals = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line or line.startswith("#"):
                continue
            parts = line.rsplit(" ", 1)
            if len(parts) != 2:
                continue
            name, v = parts
            # "name{labels} value [timestamp]" -- VM never emits timestamps here.
            try:
                vals[name.strip()] = float(v)
            except ValueError:
                pass
    return vals


VM_KEYS_EXACT = [
    'vm_rows_inserted_total{type="promremotewrite"}',
    "vm_rows_received_by_storage_total",
    "vm_rows_added_to_storage_total",
    "vm_new_timeseries_created_total",
    "vm_slow_row_inserts_total",
    "vm_slow_per_day_index_inserts_total",
    'vm_pending_rows{type="storage"}',
    'vm_pending_rows{type="indexdb"}',
    "vm_active_force_merges",
    'vm_cache_size_bytes{type="storage/tsid"}',
    "process_resident_memory_bytes",
]
VM_PREFIXES = ["vm_rows_ignored_total{", "vm_active_merges{", "vm_parts{", "vm_data_size_bytes{", "vm_rows{", "vm_http_request_errors_total{"]


def cmd_vm_metrics(path):
    vals = parse_prom(path)
    out = {}
    for k in VM_KEYS_EXACT:
        if k in vals:
            out[k] = vals[k]
    for k, v in vals.items():
        if any(k.startswith(p) for p in VM_PREFIXES):
            if k.startswith("vm_http_request_errors_total{") and v == 0:
                continue
            out[k] = v
    out["vm_active_merges_sum"] = sum(v for k, v in vals.items() if k.startswith("vm_active_merges{"))
    out["vm_rows_ignored_sum"] = sum(v for k, v in vals.items() if k.startswith("vm_rows_ignored_total{"))
    print(json.dumps(out, sort_keys=True))


def cmd_prom(path, name):
    v = parse_prom(path).get(name)
    print("" if v is None else (int(v) if v == int(v) else v))


def cmd_series_count(path):
    response = load_json(path)
    data = response.get("data") if isinstance(response, dict) else None
    value = data[0] if isinstance(data, list) and len(data) == 1 else None
    if type(value) is int and value >= 0:
        print(value)
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        print(value.lstrip("0") or "0")
    else:
        print("")


def main(argv):
    if len(argv) < 2:
        sys.exit(__doc__)
    c, a = argv[1], argv[2:]
    if c == "put" and len(a) >= 1:
        cmd_put(a[0], a[1:])
    elif c == "get" and len(a) == 2:
        cmd_get(a[0], a[1])
    elif c == "rss-stats" and len(a) == 1:
        cmd_rss_stats(a[0])
    elif c == "vm-metrics" and len(a) == 1:
        cmd_vm_metrics(a[0])
    elif c == "prom" and len(a) == 2:
        cmd_prom(a[0], a[1])
    elif c == "series-count" and len(a) == 1:
        cmd_series_count(a[0])
    elif c == "now-ms":
        print(int(time.time() * 1000))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv)
