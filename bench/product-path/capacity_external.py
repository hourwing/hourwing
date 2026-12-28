"""Live RF=2 capacity preflight for an existing, isolated three-host test cluster.

Use a fresh /r/large route (configure shared_k=32 and quotas before bootstrap).
Writes remain on the cluster, even after failure. No server lifecycle operations,
credentials, redirects, or local fallback. HTTP only, as supported by loadgen.
The live receipt cannot certify a restart, independent hosts or a formal gate.
"""
import argparse
from collections import Counter
import http.client
import importlib.util
import ipaddress
import json
import math
from pathlib import Path
import re
import subprocess
import tempfile
from types import SimpleNamespace
from urllib.parse import urlsplit


NODES = (1, 2, 3)  # Founding voters, also the default capacity topology.


class Failure(Exception):
    """Only fixed diagnostic text may be included in a receipt."""


def require(condition, reason):
    if not condition:
        raise Failure(reason)


def storage_ids(count):
    require(count in (3, 6), "expected three or six nodes")
    return list(range(1, count + 1))


def endpoints(items, count=3):
    ids = storage_ids(count)
    urls = {}
    hosts = set()
    for item in items:
        key, _, url = item.partition("=")
        require(key in map(str, ids) and int(key) not in urls, "invalid or repeated node ID")
        try:
            parsed = urlsplit(url)
            host = ipaddress.ip_address(parsed.hostname)
            port = parsed.port
        except (TypeError, ValueError):
            raise Failure("expected an explicit HTTP IP and port") from None
        # Rebuild from the parsed IP. Neither client should ever see a second
        # authority, credentials, or text following a bracketed IPv6 address.
        address = f"[{parsed.hostname}]" if host.version == 6 else parsed.hostname
        origin = f"http://{address}:{port}"
        require(port and "%" not in url and url.lower() in (origin, origin + "/"), "invalid HTTP origin")
        host = getattr(host, "ipv4_mapped", None) or host
        require(not (host.is_loopback or host.is_unspecified or host.is_multicast or host.is_link_local),
                "expected a remote unicast address")
        require(host not in hosts, "repeated host")
        hosts.add(host)
        urls[int(key)] = origin
    require(len(urls) == count, "expected exactly three nodes" if count == 3 else "expected exactly six nodes")
    return {node: urls[node] for node in ids}


def get(origin, path, timeout=10):
    conn = http.client.HTTPConnection(urlsplit(origin).netloc, timeout=timeout)
    try:
        conn.request("GET", path)
        reply = conn.getresponse()
        if reply.status != 200:
            raise Failure(f"HTTP {reply.status:d}")
        return reply.status, reply.read()
    finally:
        conn.close()


# churn-bench loads its own private query-latency module. Bind only that copy
# to explicit origins for its /metrics and point-by-point W1 export readers.
spec = importlib.util.spec_from_file_location("capacity_w1", Path(__file__).with_name("churn-bench.py"))
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)
bench.ql.get = get


def positive(n):
    return type(n) is int and n > 0


def topology(data, node, args, expected_active, count=3):
    ids = storage_ids(count)
    me, raft = data["self"], data["raft"]
    require(data["mode"] == "product" and data["cluster"] == args.cluster
            and data["replication_factor"] == 2, "wrong cluster or replication factor")
    require(positive(me["node_id"]) and me["node_id"] == node and me["role"] == "all"
            and me["healthy"] is True and me["storage_poisoned"] is False, "wrong or unhealthy endpoint")
    # Expanded storage nodes 4..6 are learners, not additional Raft voters.
    require(bench.cap.online.ready(data, count) and positive(raft["leader"]) and raft["leader"] in NODES
            and positive(raft["term"]) and raft["applied_voter_configs"] == [list(NODES)]
            and raft["draining_nodes"] == raft["pending_removals"] == []
            and raft["pending_handoff"] is False and raft["blocked_reason"] is None,
            "cluster not ready or membership changing")
    version = raft["cluster_version"]
    require(positive(version), "missing cluster version")
    nodes = data["nodes"]
    require([n["node_id"] for n in nodes] == ids, "wrong storage membership")
    peers = []
    for n in nodes:
        build = n["build"]
        supported, protocol = build["cluster_versions"], build["peer_protocol"]
        require(build["release"] == args.release and build == nodes[0]["build"]
                and all(positive(v[k]) for v in (supported, protocol) for k in ("min", "max"))
                and supported["min"] <= version <= supported["max"]
                and protocol["min"] <= protocol["max"], "incompatible node build")
        require(positive(n["node_id"]) and positive(n["pid"]) and n["role"] == "all"
                and n["healthy"] is True and n["reachable"] is True and n["poisoned"] is False
                and n["draining"] is False and n["peer_addr"], "unhealthy storage peer")
        require(n["disk"]["state"] == "ok" and positive(n["disk"]["available_bytes"]),
                "disk pressure or missing disk telemetry")
        peers.append((n["peer_addr"], n["pid"]))
    require(me["pid"] == peers[node - 1][1] and len({p[0] for p in peers}) == count,
            "peer identity mismatch")
    layout = {}
    for t in data["tablets"]:
        primary, secondary = t["primary_node"], t["secondary_node"]
        require(positive(t["tablet_id"]) and positive(t["epoch"]) and positive(primary)
                and positive(secondary) and primary in ids and secondary in ids
                and all(t[k] is True for k in ("primary_healthy", "secondary_healthy",
                        "primary_lease_valid", "primary_caught_up", "secondary_caught_up")),
                "invalid RF=2 placement")
        # build_uniform_shared_specs assigns 4096 slots to 64 numbered tablets.
        start = (t["tablet_id"] - 1) * 64
        require((t["scope_group"], t["slot_start"], t["slot_end"]) == (0, start, start + 63),
                "wrong shared slot range")
        layout[t["tablet_id"]] = (primary, secondary, t["epoch"])
    require(set(layout) == set(range(1, 65)), "incomplete tablet layout")
    for role in ("primary", "secondary"):
        counts = Counter(t[role + "_node"] for t in data["tablets"])
        require(all(n[role + "_tablets"] == counts[n["node_id"]] for n in nodes),
                "replica counts disagree with placement")
    routes = [r["scope_id"] for r in data["routes"] if r["route_key"] == "large"]
    counts = [r for r in data["summary"]["active_series_by_route"] if r["route_key"] == "large"]
    if expected_active is None:
        require(not routes and not counts, "benchmark route already exists")
    else:
        require(len(routes) == len(counts) == 1 and positive(routes[0]) and counts[0]["scope_id"] == routes[0]
                and positive(counts[0]["active_series"]) and counts[0]["active_series"] == expected_active,
                "incorrect active series count")
    return (version, nodes[0]["build"], raft["leader"], raft["term"], peers, layout), routes


def inspect_cluster(args, urls, report, expected_active=None, *, observe=None):
    snapshots = []
    baseline = None
    for node, url in urls.items():
        report["node"] = node
        get(url, "/-/ready")
        _, body = get(url, "/api/v1/status/cluster")
        status = json.loads(body, object_pairs_hook=bench.unique_keys)
        require(status["status"] == "success", "cluster status failed")
        view = topology(status["data"], node, args, expected_active, len(urls))
        if baseline is None:
            baseline = view
        require(view == baseline, "nodes disagree on cluster identity or topology")
        snapshots.append(bench.ql.metrics(url))
        if observe is not None:
            observe(status["data"], snapshots[-1])
    del report["node"]
    metrics = {}
    bench.cap.check_metrics(metrics, SimpleNamespace(http=urls), snapshots, report["stage"])
    require(not metrics and all(s["hourwing_memory_target_bytes"] > 0 for s in snapshots),
            "missing or unhealthy storage metrics")
    return baseline[0]


def check_dimensions(m):
    # The existing exhaustive W1 export reader covers one fixed 15s workload.
    require(all(positive(m[k]) for k in ("targets", "gauges", "series_per_metric", "rounds", "batch"))
            and type(m["counters"]) is int and m["counters"] >= 0 and m.get("round_offset", 0) == 0
            and type(m["seed"]) is int and m["seed"] >= 0 and positive(m["start_ms"]),
            "invalid workload dimensions")
    series = m["targets"] * (m["gauges"] + m["counters"]) * m["series_per_metric"]
    width = (series + m["batch"] - 1) // m["batch"]
    require(width >= 3, "need at least three requests per round")
    step = bench.offset_step_ms(m["targets"])
    bench.require_fields(m, {
        "format": "hourwing-loadgen/1", "workload": "avalanche-v0.7.0-scraped",
        "churn": None, "scrape_interval_ms": bench.SCRAPE_MS, "target_offset_step_ms": step,
        "active_series": series, "unique_series": series, "requests_per_round": width,
        "requests": width * m["rounds"], "total_samples": series * m["rounds"],
        "end_ms": m["start_ms"] + (m["rounds"] - 1) * bench.SCRAPE_MS + (m["targets"] - 1) * step,
    }, "dataset")


def dataset(path):
    m = json.loads((path / "manifest.json").read_text(), object_pairs_hook=bench.unique_keys)
    check_dimensions(m)
    bench.check_payload(path, m)
    return m


def loadgen(args, command, *flags, timeout):
    # Both commands emit one JSON line. Keep unredacted URLs, argv, labels and
    # server errors out of files, console output and exception messages.
    proc = subprocess.run([str(args.loadgen), command, *flags], timeout=timeout, capture_output=True)
    if proc.returncode:
        raise Failure(f"loadgen exited {proc.returncode:d}")
    return json.loads(proc.stdout, object_pairs_hook=bench.unique_keys)


def p99(result):
    value = result["latency_ms"]["p99"]
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0, "invalid latency")
    return value


def replay(args, urls, m):
    targets = [url + bench.HW_API + "/write" for url in urls.values()]
    result = loadgen(args, "replay", "--dir", str(args.dataset), "--urls", ",".join(targets),
                     "--order", "shards", "--concurrency", str(args.writers), "--max-retries", "0",
                     "--rate", str(args.rate), timeout=120 + math.ceil(m["total_samples"] / args.rate))
    return check_replay(result, m, targets, args.writers, args.rate, 0, m["requests"])


def check_replay(result, m, targets, writers, rate, first, requests):
    bench.validate_replay(result, m, first, requests, vm=False)
    bench.require_fields(result, {"kind": "replay", "urls": targets, "url": targets[0],
                          "order": "shards", "concurrency": writers, "first_errors": [],
                          "rate_target_samples_per_s": float(rate)}, "replay")
    require(result["latency_ms"]["count"] == requests, "incomplete per-endpoint results")
    by_node = check_route_acks(result["route_acks"], targets, m, requests)
    ack_rate = result["acked_samples_per_s"]
    require(type(ack_rate) in (int, float) and math.isfinite(ack_rate) and ack_rate > 0, "invalid ACK rate")
    return dict(acked_samples=result["acked_samples"], acked_samples_per_s=ack_rate,
                p99_ms=p99(result), nodes=by_node)


def check_route_acks(acks, targets, m, requests):
    require(set(acks) == set(targets), "incomplete per-endpoint results")
    # Every slice covers whole rounds. Routing restarts at node one each round.
    width, batch = m["requests_per_round"], m["batch"]
    rounds, size = requests // width, len(targets)
    by_node = {}
    for i, target in enumerate(targets):
        batches = len(range(i, width, size))
        short = width * batch - m["active_series"] if (width - 1) % size == i else 0
        entry = dict(requests_ok=batches * rounds, acked_samples=(batches * batch - short) * rounds)
        bench.require_fields(acks[target], entry, "route ACK")
        by_node[str(i + 1)] = entry
    return by_node


def count_query(m, tip):
    name, expr = bench.w1_representative_queries(m["gauges"], 0)[0]
    return dict(name=name, path=bench.HW_API + "/query", params=dict(query=expr, time=f"{tip:.3f}"))


def check_query(result, url, m, tip, qps, duration):
    name = count_query(m, tip)["name"]
    requests = qps * duration
    bench.require_fields(result, {"tool": "hourwing-loadgen query", "url": url,
                         "check_results": "exact", "qps_target": float(qps),
                         "warmup_s": 0.0, "duration_s": float(duration)}, "query")
    require(set(result["queries"]) == {name}, "missing dashboard query")
    entry = result["queries"][name]
    for cell in (result["overall"], entry):
        bench.require_fields(cell, {"requests": requests, "results_checked": requests,
                             "statuses": {"200": requests}, "errors": []}, "query")
    snapshot = entry["reference"]
    require(snapshot["resultType"] == "vector" and len(snapshot["result"]) == 1
            and snapshot["result"][0]["metric"] == {},
            "missing or inconsistent query result")
    bench.require_fields(entry["first_result"], {"result_type": "vector", "entries": 1,
                         "sha256": bench.result_digest(snapshot)}, "query digest")
    ts, value = snapshot["result"][0]["value"]
    require(ts == tip and isinstance(value, str) and float(value) == m["series_per_metric"],
            "wrong query count or timestamp")
    return dict(results_checked=requests, p99_ms=p99(entry))


def queries(args, urls, m, report):
    tip = m["end_ms"] / 1000
    spec = count_query(m, tip)
    stats = {}
    with tempfile.TemporaryDirectory(prefix="hw-capacity-query-") as tmp:
        path = Path(tmp) / "count.jsonl"
        path.write_text(json.dumps(spec) + "\n")
        for node, url in urls.items():
            report["node"] = node
            result = loadgen(args, "query", "--url", url, "--queries", str(path), "--check-results",
                             "exact", "--qps", "2", "--warmup", "0", "--duration", "5", timeout=60)
            stats[str(node)] = check_query(result, url, m, tip, 2, 5)
    del report["node"]
    return stats


def run(args, report):
    urls = endpoints(args.endpoint)
    require(args.writers > 0 and args.rate > 0 and args.cluster.strip()
            and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.release), "invalid workload or version")
    report["stage"] = "dataset"
    args.loadgen = args.loadgen.resolve(strict=True)
    m = dataset(args.dataset)
    report.update(loadgen_sha256=bench.sha256_file(args.loadgen), payloads_sha256=m["payloads_sha256"],
                  series=m["active_series"], rounds=m["rounds"], batch=m["batch"],
                  expected_points=m["total_samples"], writers=args.writers, rate=args.rate)
    report["stage"] = "preflight"
    before = inspect_cluster(args, urls, report)
    report.update(node_ids=list(urls), release=args.release, cluster_version=before[0],
                  replication_factor=2, tablets=len(before[-1]), durable_watermarks_audited=False)
    report["stage"] = "replay"
    report["write"] = replay(args, urls, m)
    report["stage"] = "query"
    report["read"] = queries(args, urls, m, report)
    report["stage"] = "export"
    count = bench.verify_chunk_export(urls[1], m)
    require(count == m["total_samples"], "incomplete point audit")
    report["verified_points"] = count
    report["stage"] = "postflight"
    after = inspect_cluster(args, urls, report, m["active_series"])
    require(before == after, "cluster changed during replay")
    report.update(stage="done", completed=True)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes invalid values, including credential-bearing URLs.
        super().error("invalid external arguments (see --external --help)")


def main(argv):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--external", action="store_true", required=True)
    parser.add_argument("--endpoint", metavar="ID=http://IP:PORT", action="append", required=True,
                        help="repeat once per all-role node (IDs 1, 2, 3 on distinct hosts)")
    parser.add_argument("--cluster", required=True, help="expected cluster name")
    parser.add_argument("--release", required=True, help="expected release on every node, e.g. 0.1.0")
    parser.add_argument("--loadgen", required=True, type=Path, help="hourwing-loadgen executable")
    parser.add_argument("--dataset", required=True, type=Path,
                        help="existing loadgen gen directory (15s, no churn, >=3 batches/round)")
    parser.add_argument("--rate", type=int, required=True, help="target samples per second")
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--out", type=Path, required=True, help="new local preflight receipt")
    args = parser.parse_args(argv)
    report = dict(environment="external", scope="live-preflight", gate_evaluated=False,
                  restart_tested=False, completed=False, stage="configuration")
    try:
        with args.out.open("x") as output:
            try:
                run(args, report)
            except Failure as error:
                report["error"] = str(error)
            except (TimeoutError, subprocess.TimeoutExpired):
                report["error"] = "timeout"
            except (RuntimeError, ValueError, KeyError, IndexError, TypeError):
                report["error"] = "incomplete or inconsistent data"
            except (Exception, KeyboardInterrupt) as error:
                report["error"] = type(error).__name__
            output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    except OSError:
        raise SystemExit("cannot create or write a new local receipt") from None
    if not report["completed"]:
        raise SystemExit(f"external {report['stage']} failed: {report['error']}")
    print("external live preflight verified", report["verified_points"], "points")
