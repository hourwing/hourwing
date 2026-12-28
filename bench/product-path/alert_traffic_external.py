#!/usr/bin/env python3
"""Independent-host W3(a) read-only probe. No server lifecycle, ingestion or gate.

  plan --start-s S --release R --binary-sha256 B --config-sha256 C [--trials 10] --out P
  measure --plan P --endpoint http://IP:PORT --cluster NAME --tenant ROUTE
          --preloaded-sha256 DATA --isolation-sha256 RECORD
          --confirm-isolated-test-cluster --allow-external-read --out RECEIPT
  compare --plan P --receipt RECEIPT --out REPORT

Only measure connects. Use one authorized direct coordinator of three independent,
identical all-role hosts with RF=2, 16 shared tablets, shared_k=16 and self-monitoring
off. The sole active tenant must already contain exactly churn-alerts.py bytes'
default 10 fixed scrapes at S. DATA is dataset.rows_sha256 from the preload record
(SHA256 of concatenated compact, key-sorted JSON tick arrays). RECORD identifies
the operator's isolation record covering all hosts and the full observation, including
no other clients, discovery, remote reads, writes or administrative changes.

Build/config hashes, physical isolation and preload provenance are declarations.
Status reports release/protocol, placement, hardware, process and PromQL activity,
but cannot attest binaries or attribute every read RPC. Preserve the external records.
The caller-side counters in peer_rpc.rs count request PLUS reply bodies on successful
RPCs, including discarded work. They cannot measure receive-only or wire traffic.

Measure saves the raw receipt and a derived report. Compare ignores that report
and rebuilds it offline. Both return nonzero on missing evidence. The instant
subtotal matches the W3(a) scope. Range calls are reported separately as well.
"""
from __future__ import annotations

import argparse
from functools import lru_cache
import hashlib
import http.client
import importlib.util
import ipaddress
import json
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode, urlsplit

from query_external import Invalid, decode, digest, is_digest, labels, natural, point, require, target

_spec = importlib.util.spec_from_file_location("w3_alerts", Path(__file__).with_name("churn-alerts.py"))
alerts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(alerts)

ARMS = ("pushdown", "ordinary")
KINDS = ("partial", "raw", "verify")
PEER = {kind: alerts.PEER_BYTE_KEYS[i] for i, kind in enumerate(KINDS)}
ACTIVITY = ("query_requests", "query_errors", "pushdown_queries_executed", "fallback_queries_executed",
            "write_requests", "write_errors", "write_rejected", "samples_ingested")
EXTRA = ("storage_rate_queries_total", "storage_window_queries_total", "window_declines_total",
         "window_node_batches_total", "promql_cancelled_total", "promql_tenant_rejections_total")
COUNTERS = tuple(PEER.values()) + tuple("hourwing_" + k for k in ACTIVITY + EXTRA)
FINISHED = 'hourwing_operation_seconds_count{stage="query"}'
UPTIME = "hourwing_uptime_seconds"
GAUGES = (UPTIME, "hourwing_cluster_nodes", "hourwing_cluster_tablets")
NODE_INFO = re.compile(r'hourwing_node_info\{role="all",allocator="([\w-]+)",node="([1-3])"\}')
BAD_INPUT = (ValueError, KeyError, IndexError, TypeError, AttributeError, ArithmeticError, RecursionError)
SCOPE = ("One coordinator's successful peer read RPC request + reply bodies. "
         "Excludes framing, TLS and other network traffic. Isolation and binary hashes are operator-supplied.")


@lru_cache(maxsize=1)
def corpus(start_s):
    """Rebuild the fixed W3(a) ledger locally. No encoded writes or live data are needed."""
    require(natural(start_s) and start_s < 10**10, "invalid_start_seconds")
    workload = alerts.AlertWorkload(counter_slots=6000, hist_pods=1000, gauge_slots=4000, churn_pct=0.0)
    ledger = alerts.AlertLedger()
    sha = hashlib.sha256()
    for tick in range(10):
        at = start_s + tick * alerts.SCRAPE_S
        rows = workload.generate_tick(tick, at, allow_churn=False, allow_reset=True)
        sha.update(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode())
        ledger.record(rows)
    dataset = dict(start_s=start_s, eval_s=at, scrapes=10, scrape_s=alerts.SCRAPE_S, counter_series=6000,
                   hist_pods=1000, gauge_series=4000, active_series=14000, rows_sha256=sha.hexdigest())
    grid = list(range(at - 3 * alerts.SCRAPE_S, at + 1, alerts.SCRAPE_S))
    suites = {t: {q["name"]: q for q in alerts.alert_query_suite(t, ledger)} for t in grid}
    queries = []
    for name, q in suites[at].items():
        queries.append(dict(name=name, kind="instant", times=[at], expr=q["expr"], raw_expr=q["raw_expr"],
                            expected={(k, at): v for k, v in q["expected"].items()}))
    for name, source in (("Q1_rate_range", "Q1_rate_multi"), ("Q3_hist_range", "Q3_hist_p99")):
        q = suites[at][source]
        expected = {(k, t): v for t in grid for k, v in suites[t][source]["expected"].items()}
        queries.append(dict(name=name, kind="range", times=grid, expr=q["expr"],
                            raw_expr=q["raw_expr"], expected=expected))
    return dataset, queries


def freeze(start_s, release, binary_sha256, config_sha256, trials):
    require(natural(start_s) and natural(trials) and trials <= 100, "invalid_schedule")
    require(is_digest(binary_sha256) and is_digest(config_sha256)
            and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+[a-zA-Z0-9.+-]*", release), "invalid_build")
    dataset, suite = corpus(start_s)
    queries = []
    for q in suite:
        expected = [(k, str(v)) for k, v in sorted(q["expected"].items())]
        count = trials if q["kind"] == "instant" else max(2, trials // 2)
        queries.append(dict(name=q["name"], kind=q["kind"], times=list(q["times"]), expr=q["expr"],
                            raw_expr=q["raw_expr"], trials=count, expected_sha256=digest(expected)))
    plan = dict(format="hourwing-alert-traffic-plan/1", dataset=dict(dataset), release=release,
                binary_sha256=binary_sha256, config_sha256=config_sha256, trials=trials, queries=queries)
    return {**plan, "sha256": digest(plan)}


def checked_plan(raw):
    plan = freeze(raw["dataset"]["start_s"], raw["release"], raw["binary_sha256"],
                  raw["config_sha256"], raw["trials"])
    require(digest(raw) == digest(plan), "plan_does_not_match_alert_suite")
    return plan


def schedule(plan):
    # Adjacent pairs share a boundary snapshot. Alternate which arm goes first.
    for q in plan["queries"]:
        for trial in range(1, q["trials"] + 1):
            for arm in ARMS if trial % 2 else reversed(ARMS):
                times = q["times"]
                params = dict(query=q["expr" if arm == "pushdown" else "raw_expr"])
                if q["kind"] == "instant":
                    params.update(time=times[0])
                    path = "/api/v1/query"
                else:
                    params.update(start=times[0], end=times[-1], step=alerts.SCRAPE_S)
                    path = "/api/v1/query_range"
                yield q, trial, arm, path + "?" + urlencode(params)


def answer(data, q):
    """Normalize successful samples only. Do not persist arbitrary HTTP or error bodies."""
    instant = q["kind"] == "instant"
    require(data["status"] == "success" and not data.get("warnings") and not data.get("infos")
            and data["data"]["resultType"] == ("vector" if instant else "matrix"), "unexpected_response")
    result = data["data"]["result"]
    require(isinstance(result, list) and result, "empty_result")
    rows = []
    seen = set()
    for row in result:
        key = labels(row["metric"])
        require(key not in seen and set(row) == {"metric", "value" if instant else "values"},
                "duplicate_or_malformed_series")
        seen.add(key)
        values = [row["value"]] if instant else row["values"]
        require(isinstance(values, list) and len(values) == len(q["times"]), "wrong_point_count")
        for i, at in enumerate(q["times"]):
            pair = values[i]
            point(pair, at)
            rows.append([dict(key), at, pair[1]])
    return rows


def ledger_map(rows, q):
    actual = {}
    require(isinstance(rows, list), "missing_result")
    for metric, at, raw in rows:
        key = (labels(metric), at)
        require(natural(at) and at in q["times"] and key not in actual, "duplicate_or_wrong_point")
        actual[key] = point([at, raw], at)[1]
    require(alerts.check_map_close(actual, q["expected"], q["name"])[0], "ledger_mismatch")
    return actual


def host_id(endpoint, tenant):
    authority, prefix = target("hourwing", endpoint, tenant)
    host = ipaddress.ip_address(urlsplit(endpoint).hostname)
    host = getattr(host, "ipv4_mapped", None) or host
    require(not host.is_reserved and not (host.version == 4 and host.packed[0] == 0), "invalid_host")
    return authority, prefix, digest(str(host))


def binding(args, plan):
    require(args.allow_external_read and args.confirm_isolated_test_cluster, "read_not_authorized")
    authority, prefix, host = host_id(args.endpoint, args.tenant)
    require(args.cluster.strip() and is_digest(args.isolation_sha256)
            and args.preloaded_sha256 == plan["dataset"]["rows_sha256"], "missing_isolation_or_wrong_corpus")
    info = dict(cluster=digest(args.cluster), tenant=digest(args.tenant), host=host,
                endpoint=digest(authority), isolation=args.isolation_sha256, preload=args.preloaded_sha256)
    return authority, prefix, info


def cluster_view(body, tenant):
    """Project the product status response without publishing addresses, paths or other tenants."""
    doc = decode(body)
    data = doc["data"]
    me, raft, summary = data["self"], data["raft"], data["summary"]
    require(doc["status"] == "success" and data["mode"] == "product" and data["replication_factor"] == 2
            and me["role"] == "all" and me["healthy"] is True and me["storage_poisoned"] is False
            and me["self_monitoring"]["enabled"] is False, "unhealthy_or_wrong_coordinator")
    require(raft["members"] == raft["storage_nodes"] == [1, 2, 3] and raft["learners"] == []
            and raft["expansion"] is None and raft["draining_nodes"] == raft["pending_removals"] == []
            and raft["pending_handoff"] is False and raft["blocked_reason"] is None, "unstable_membership")
    scopes = [r["scope_id"] for r in data["routes"] if r["route_key"] == tenant]
    counts = summary["active_series_by_route"]
    require(len(scopes) == len(counts) == 1 and natural(scopes[0], 2)
            and sum(r["scope_id"] == scopes[0] for r in data["routes"]) == 1
            and counts[0]["route_key"] == tenant and counts[0]["scope_id"] == scopes[0]
            and counts[0]["active_series"] == summary["total_active_series"] == 14000
            and sum(n["active_series"] for n in data["nodes"]) == 14000, "wrong_preloaded_tenant")
    tablets = data["tablets"]
    require(len(tablets) == 16, "wrong_tablet_count")
    for i, t in enumerate(tablets):
        p, s = t["primary_node"], t["secondary_node"]
        require((t["scope_group"], t["tablet_id"], t["slot_start"], t["slot_end"])
                == (0, i + 1, 256 * i, 256 * i + 255) and natural(t["epoch"])
                and p in (1, 2, 3) and s in (1, 2, 3) and p != s
                and all(t[k] is True for k in ("primary_healthy", "secondary_healthy", "primary_caught_up",
                                               "primary_lease_valid", "secondary_caught_up")), "bad_placement")
    nodes, activity, uptimes = [], [], []
    for n in data["nodes"]:
        require(n["role"] == "all" and n["reachable"] is True and n["healthy"] is True
                and n["poisoned"] is False and n["draining"] is False, "unhealthy_peer")
        host = n["host"]
        require(natural(host["vcpus"]) and natural(host["memory_total_bytes"]) and host["arch"]
                and natural(n["active_series"], 0),
                "missing_hardware")
        _, _, ip = host_id("http://" + n["peer_addr"], tenant)
        nodes.append(dict(id=n["node_id"], pid=n["pid"], ip=ip, peer=digest(n["peer_addr"]),
                          hardware=digest(host), build=n["build"]))
        activity.append({k: n["metrics"][k] for k in ACTIVITY})
        uptimes.append(n["uptime_seconds"])
    require(natural(me["node_id"]) and me["node_id"] <= 3 and me["pid"] == nodes[me["node_id"] - 1]["pid"]
            and all(me["metrics"][k] == activity[me["node_id"] - 1][k] for k in ACTIVITY),
            "inconsistent_coordinator")
    identity = dict(cluster=digest(data["cluster"]), tenant=digest(tenant), scope=scopes[0],
                    coordinator=me["node_id"], allocator=data["allocator"], nodes=nodes,
                    leader=raft["leader"], term=raft["term"], version=raft["cluster_version"],
                    placement=digest(tablets))
    return dict(identity=identity, activity=activity, uptimes=uptimes)


def parse_metrics(body):
    # Keep integers exact even above 2**53. A malformed or duplicated series is never zero.
    values, node = {}, None
    for line in body.decode().splitlines():
        if not line or line.startswith("#"):
            continue
        key, _, raw = line.rpartition(" ")
        if key.startswith("hourwing_node_info"):
            match = NODE_INFO.fullmatch(key)
            require(match and raw == "1" and node is None, "ambiguous_node_info")
            node = dict(allocator=match[1], coordinator=int(match[2]))
        elif key in COUNTERS + GAUGES + (FINISHED,):
            require(key not in values and re.fullmatch(r"[0-9]{1,20}", raw)
                    and int(raw) < 2**64, "invalid_or_duplicate_counter")
            values[key] = int(raw)
        elif key.split("{", 1)[0] in COUNTERS + GAUGES or line.startswith("hourwing_peer_read_body_bytes_total"):
            raise Invalid("unexpected_counter_labels")
    return dict(node=node, metrics=values)


def diagnostic(value):
    return value if isinstance(value, str) and re.fullmatch("[a-z0-9_]{1,80}", value) else "invalid_response"


def check_snapshot(snap, plan, info):
    if "error" in snap:
        raise Invalid("snapshot_unavailable:" + diagnostic(snap["error"]))
    identity, values = snap["identity"], snap["metrics"]
    ids = [1, 2, 3]
    c = identity["coordinator"]
    require(natural(c) and c in ids and snap["node"] == dict(coordinator=c, allocator=identity["allocator"])
            and identity["cluster"] == info["cluster"] and identity["tenant"] == info["tenant"]
            and natural(identity["scope"], 2) and natural(identity["version"]) and natural(identity["term"])
            and natural(identity["leader"]) and identity["leader"] in ids and is_digest(identity["placement"]),
            "counter_identity_mismatch")
    nodes = identity["nodes"]
    require([n["id"] for n in nodes] == ids and nodes[c - 1]["ip"] == info["host"]
            and len({n["ip"] for n in nodes}) == 3 and len({n["peer"] for n in nodes}) == 3
            and len({n["hardware"] for n in nodes}) == 1, "host_or_topology_mismatch")
    for n in nodes:
        build = n["build"]
        supported, protocol = build["cluster_versions"], build["peer_protocol"]
        require(natural(n["id"]) and natural(n["pid"]) and all(is_digest(n[k]) for k in ("ip", "peer", "hardware"))
                and build == nodes[0]["build"] and build["release"] == plan["release"]
                and all(natural(r[k]) for r in (supported, protocol) for k in ("min", "max"))
                and supported["min"] <= identity["version"] <= supported["max"]
                and protocol["min"] <= protocol["max"], "build_or_process_mismatch")
    require(len(snap["uptimes"]) == len(snap["activity"]) == 3
            and all(natural(u, 0) for u in snap["uptimes"])
            and all(set(a) == set(ACTIVITY) and all(natural(v, 0) for v in a.values())
                    for a in snap["activity"]), "missing_peer_activity")
    for key in COUNTERS + GAUGES:
        require(key in values, "missing_counter:" + key)
    require(set(values) <= set(COUNTERS + GAUGES + (FINISHED,))
            and all(natural(v, 0) and v < 2**64 for v in values.values()), "invalid_counter")
    require(natural(snap["begin_ns"], 0) and natural(snap["elapsed_ns"]) and snap["elapsed_ns"] >= snap["begin_ns"],
            "missing_observation_interval")
    duration = (snap["elapsed_ns"] - snap["begin_ns"]) // 10**9
    require(values["hourwing_cluster_nodes"] == 3 and values["hourwing_cluster_tablets"] == 16
            and 0 <= values[UPTIME] - snap["uptimes"][c - 1] <= duration + 1, "inconsistent_metrics_source")
    require(all(values["hourwing_" + k] == v for k, v in snap["activity"][c - 1].items()),
            "activity_during_snapshot")
    # latency.rs omits this histogram before the very first completed request.
    requests = values["hourwing_query_requests"]
    require((requests == 0 and FINISHED not in values) or values.get(FINISHED) == requests,
            "missing_completion_counter_or_active_query")


def check_window(before, after, plan, info, *, idle=False):
    check_snapshot(before, plan, info)
    check_snapshot(after, plan, info)
    require(before["identity"] == after["identity"], "identity_or_placement_changed")
    # Integer uptime readings can straddle a second boundary during either scrape.
    shortest = (after["begin_ns"] - before["elapsed_ns"]) // 10**9
    longest = (after["elapsed_ns"] - before["begin_ns"]) // 10**9 + 1
    uptimes = (u - before["uptimes"][i] for i, u in enumerate(after["uptimes"]))
    require(shortest >= 0 and after["elapsed_ns"] > before["elapsed_ns"]
            and all(shortest <= delta <= longest for delta in uptimes), "restart_or_bad_order")
    old, new = before["metrics"], after["metrics"]
    for key in (*COUNTERS, UPTIME):
        require(old[key] <= new[key], "counter_reset:" + key)
    c = before["identity"]["coordinator"]
    for i, activity in enumerate(before["activity"]):
        if idle or i + 1 != c:
            require(activity == after["activity"][i], "unexpected_cluster_activity")
    if idle:
        require(all(old[k] == new[k] for k in COUNTERS), "traffic_in_idle_window")
        return
    require(new["hourwing_query_requests"] - old["hourwing_query_requests"] == 1, "unexpected_query_count")
    for name in ACTIVITY + EXTRA:
        if name.startswith(("write_", "samples_", "promql_")) or name == "query_errors":
            key = "hourwing_" + name
            require(new[key] == old[key], "unexpected_activity:" + key)


def issue(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except Invalid as exc:
        return str(exc)
    except BAD_INPUT:
        return "malformed_evidence"
    return None


def get(authority, path):
    # No ambient proxies, redirects, retries, auth headers, or hosts from the plan/status.
    conn = http.client.HTTPConnection(authority, timeout=30)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        require(response.status == 200, "http_" + str(response.status))
        body = response.read(4 * 1024 * 1024 + 1)
        require(len(body) <= 4 * 1024 * 1024, "oversized_response")
        return body
    except (OSError, http.client.HTTPException):
        raise Invalid("transport_error") from None
    finally:
        conn.close()


def snapshot(authority, tenant, started):
    snap = dict(begin_ns=time.monotonic_ns() - started)
    try:
        snap.update(cluster_view(get(authority, "/api/v1/status/cluster"), tenant))
        snap.update(parse_metrics(get(authority, "/metrics")))
    except Invalid as exc:
        snap["error"] = str(exc)
    except BAD_INPUT:
        snap["error"] = "malformed_snapshot"
    snap["elapsed_ns"] = time.monotonic_ns() - started
    return snap


def request_id(run, q, trial, arm, path):
    return dict(name=q["name"], trial=trial, arm=arm, request_sha256=digest([run, q["name"], trial, arm, path]))


def _collect(plan, authority, prefix, tenant, info):
    suite = {q["name"]: q for q in corpus(plan["dataset"]["start_s"])[1]}
    started = time.monotonic_ns()
    header = dict(format="hourwing-alert-traffic-receipt/1", plan_sha256=plan["sha256"],
                  started_unix_ns=time.time_ns(), target=info)
    run = digest(header)
    receipt = dict(header=header, scope=SCOPE, events=[])
    first = receipt["first"] = snapshot(authority, tenant, started)
    if issue(check_snapshot, first, plan, info):
        return receipt
    before = receipt["baseline"] = snapshot(authority, tenant, started)
    if issue(check_window, first, before, plan, info, idle=True):
        return receipt
    for q, trial, arm, path in schedule(plan):
        event = dict(request=request_id(run, q, trial, arm, path))
        receipt["events"].append(event)
        try:
            event["rows"] = answer(decode(get(authority, prefix + path)), q)
        except Invalid as exc:
            event["error"] = str(exc)
        except BAD_INPUT:
            event["error"] = "malformed_response"
        # The end of each interval is also the start of the next. No gaps or retries.
        after = event["after"] = snapshot(authority, tenant, started)
        if ("error" in event or issue(check_window, before, after, plan, info)
                or issue(ledger_map, event["rows"], suite[q["name"]])):
            return receipt
        before = after
    receipt["last"] = snapshot(authority, tenant, started)
    return receipt


def deltas(before, after):
    """Keep all measurable components even when one series is missing or has reset."""
    old, new = mapping(before.get("metrics")), mapping(after.get("metrics"))
    result = {}
    for key in COUNTERS:
        a, b = old.get(key), new.get(key)
        result[key] = b - a if natural(a, 0) and natural(b, 0) and a <= b < 2**64 else None
    return result


def path_for(delta, q, arm):
    partial, raw, verify = (delta[k] for k in alerts.PEER_BYTE_KEYS)
    pushed, fallback, rate, window, declines, batches = (
        delta["hourwing_" + key] for key in ("pushdown_queries_executed", "fallback_queries_executed",
                                            "storage_rate_queries_total", "storage_window_queries_total",
                                            "window_declines_total", "window_node_batches_total"))
    if None in (partial, raw, verify, pushed, fallback, rate, window, declines, batches):
        return "unknown"
    if declines or (partial and raw) or (arm == "pushdown" and (fallback or raw)):
        return "fallback"
    if not verify or pushed + fallback != 1:
        return "unknown"
    # runtime.rs can increment pushdown_queries_executed for a local aggregate
    # AFTER fetching raw series. Only the storage completions prove remote reduction.
    if raw and not partial and rate == window == batches == 0:
        return "ordinary"
    expected = (1, 0) if "rate(" in q["expr"] else (0, 1)
    if partial and not raw and pushed == 1 and batches and (rate, window) == expected:
        return "pushdown"
    return "unknown"


def body_bytes(delta):
    result = {k: delta[PEER[k]] for k in KINDS}
    result["total"] = None if None in result.values() else sum(result.values())
    return result


def comparison(pairs):
    if not pairs or any(pair["reasons"] for pair in pairs):
        return None
    totals = {arm: {key: sum(p[arm]["bytes"][key] for p in pairs) for key in (*KINDS, "total")}
              for arm in ARMS}
    return dict(pairs=len(pairs), bytes=totals,
                reduction_pct=100 * (1 - totals["pushdown"]["total"] / totals["ordinary"]["total"]))


def mapping(value):
    return value if isinstance(value, dict) else {}


def compare(plan, receipt):
    """Recheck every scheduled request, result and counter boundary from the raw receipt."""
    header, events = receipt["header"], receipt["events"]
    require(header["format"] == "hourwing-alert-traffic-receipt/1" and natural(header["started_unix_ns"])
            and header["plan_sha256"] == plan["sha256"] and isinstance(events, list), "wrong_plan_or_receipt")
    info = header["target"]
    require(set(info) == {"cluster", "host", "tenant", "endpoint", "isolation", "preload"}
            and all(is_digest(v) for v in info.values())
            and info["preload"] == plan["dataset"]["rows_sha256"], "missing_or_wrong_target_evidence")
    run = digest(header)
    suite = {q["name"]: q for q in corpus(plan["dataset"]["start_s"])[1]}
    report = dict(format="hourwing-alert-traffic-report/1", scope=SCOPE, header=header,
                  reasons=[], queries={}, fallback_requests=[])
    first, before = mapping(receipt.get("first")), mapping(receipt.get("baseline"))
    problem = issue(check_window, first, before, plan, info, idle=True)
    if problem:
        report["reasons"].append("preflight:" + problem)
    pairs = []
    for index, (q, trial, arm, path) in enumerate(schedule(plan)):
        name = q["name"]
        group = report["queries"].setdefault(name, dict(kind=q["kind"], times=q["times"], trials=[]))
        if trial > len(group["trials"]):
            pair = dict(trial=trial, reasons=[])
            pairs.append(pair)
            group["trials"].append(pair)
            answers = {}
        reasons = pair["reasons"]
        if index >= len(events):
            reasons.append(arm + ":missing_request")
            continue
        event = mapping(events[index])
        after = mapping(event.get("after"))
        delta = deltas(before, after)
        observed = path_for(delta, q, arm)
        pair[arm] = dict(index=index, path=observed, bytes=body_bytes(delta),
                         fallback_queries_executed=delta["hourwing_fallback_queries_executed"])
        if observed == "fallback":
            report["fallback_requests"].append(index)
        if observed != arm:
            reasons.append(arm + ":observed_" + observed)
        if event.get("request") != request_id(run, q, trial, arm, path):
            reasons.append(arm + ":request_mismatch")
        problem = issue(check_window, before, after, plan, info)
        if problem:
            reasons.append(arm + ":" + problem)
        if after.get("identity") != first.get("identity"):
            reasons.append(arm + ":wrong_run_identity")
        if "error" in event:
            reasons.append(arm + ":query_failed:" + diagnostic(event["error"]))
        else:
            try:
                answers[arm] = ledger_map(event["rows"], suite[name])
            except Invalid as exc:
                reasons.append(arm + ":" + str(exc))
            except BAD_INPUT:
                reasons.append(arm + ":malformed_result")
        if len(answers) == 2 and not alerts.check_map_close(answers["pushdown"], answers["ordinary"], name)[0]:
            reasons.append("pair_result_mismatch")
        before = after
    if len(events) != index + 1:
        report["reasons"].append("wrong_request_count")
    problem = issue(check_window, before, mapping(receipt.get("last")), plan, info, idle=True)
    if problem:
        report["reasons"].append("postflight:" + problem)
    for group in report["queries"].values():
        group["comparison"] = None if report["reasons"] else comparison(group["trials"])
    if any(p["reasons"] for p in pairs):
        report["reasons"].append("incomplete_or_incomparable_pairs")
    report["comparison"] = None if report["reasons"] else comparison(pairs)
    report["by_kind"] = {kind: comparison([p for g in report["queries"].values()
                                           if g["kind"] == kind for p in g["trials"]])
                         for kind in ("instant", "range")} if report["comparison"] else None
    report["evidence"] = "missing" if report["reasons"] else "comparable_under_declared_isolation"
    return report


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("invalid arguments (see alert_traffic_external.py --help)")


def main(argv):
    parser = Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    sub = parser.add_subparsers(dest="action", required=True)
    plan_cmd = sub.add_parser("plan", allow_abbrev=False)
    plan_cmd.add_argument("--start-s", type=int, required=True)
    plan_cmd.add_argument("--trials", type=int, default=10)
    for flag in ("--release", "--binary-sha256", "--config-sha256"):
        plan_cmd.add_argument(flag, required=True)
    live = sub.add_parser("measure", allow_abbrev=False)
    live.add_argument("--allow-external-read", action="store_true", required=True)
    live.add_argument("--confirm-isolated-test-cluster", action="store_true", required=True)
    for flag in ("--endpoint", "--tenant", "--cluster", "--preloaded-sha256", "--isolation-sha256"):
        live.add_argument(flag, required=True)
    offline = sub.add_parser("compare", allow_abbrev=False)
    offline.add_argument("--receipt", type=Path, required=True)
    for cmd in (live, offline):
        cmd.add_argument("--plan", type=Path, required=True)
    for cmd in (plan_cmd, live, offline):
        cmd.add_argument("--out", type=Path, required=True)
    flags = [s.split("=", 1)[0] for s in argv if s.startswith("--")]
    if len(set(flags)) != len(flags):
        parser.error("duplicate option")
    args = parser.parse_args(argv)
    try:
        if args.action == "plan":
            result = freeze(args.start_s, args.release, args.binary_sha256, args.config_sha256, args.trials)
        else:
            plan = checked_plan(decode(args.plan.read_bytes()))
            if args.action == "compare":
                result = compare(plan, decode(args.receipt.read_bytes()))
            else:
                authority, prefix, info = binding(args, plan)
        with args.out.open("x", encoding="utf-8") as output:
            if args.action == "measure":
                result = _collect(plan, authority, prefix, args.tenant, info)
                result["report"] = compare(plan, result)
            json.dump(result, output, indent=2, allow_nan=False)
            output.write("\n")
    except Invalid as exc:
        raise SystemExit(str(exc)) from None
    except (OSError, *BAD_INPUT):
        raise SystemExit("invalid alert traffic input or local file error") from None
    if result.get("report", result).get("evidence") == "missing":
        raise SystemExit(1)


if __name__ == "__main__":
    main(sys.argv[1:])
