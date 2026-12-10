"""Measure the RF=2 product entry on three loopback TCP processes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import struct
import subprocess
import sys
import threading
import time

from cluster import Cluster, NODES, http_request, poll, require, save
from telemetry import POOL_LOCK_BOUNDS_US, parse_metrics, usage


LOCK = re.compile(r'^hourwing_r02_pool_lock_(wait|held)_us_bucket\{le="([^"]+)"\}$')
ALLOCATOR_JSON = re.compile(r'\{\s*"jemalloc"\s*:')
LOCK_BOUNDS = tuple(map(str, POOL_LOCK_BOUNDS_US)) + ("+Inf",)
WINDOW_NS = 15_000_000_000


def sha(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def command(args, logfile, *, timeout):
    with logfile.open("xb") as output:
        completed = subprocess.run(args, check=False, stdout=output, stderr=output, timeout=timeout)
    return completed.returncode


def series_dataset(binary, location, active):
    start_ms = time.time_ns() // 15_000_000_000 * 15000 - 75_000
    result = command([binary, "gen", "--series", str(active), "--rounds", "5",
                      "--batch", "2000", "--start-ms", str(start_ms), "--threads", "2",
                      "--churn-every", "4", "--churn", "0.10", "--out", location],
                     location.parent/"generate.log", timeout=240)
    require(result == 0, "Avalanche-shaped corpus generation failed")
    manifest = json.loads((location/"manifest.json").read_text())
    require(manifest["active_series"] == active and manifest["rounds"] == 5
            and manifest["requests_per_round"] == (active+1999)//2000
            and manifest["unique_series"] == active+active//10
            and sha(location/"payloads.bin") == manifest["payloads_sha256"], "dataset receipt is inconsistent")
    return manifest


def corpus_index(location, manifest):
    entries = list(struct.iter_unpack("<QII", (location/"index.bin").read_bytes()))
    metrics = manifest["targets"]*(manifest["gauges"]+manifest["counters"])
    require(len(entries) == manifest["requests"] == manifest["requests_per_round"]*5
            and metrics*manifest["series_per_metric"] == manifest["active_series"]
            and manifest["churn"]["every_rounds"] == 4
            and manifest["churn"]["cycles"] == 2
            and metrics*manifest["churn"]["churning_series_per_metric"] == manifest["active_series"]//10,
            "inconsistent corpus shape and index")
    cursor = 0
    for offset, size, samples in entries:
        require(offset == cursor and size > 0 and samples == manifest["batch"], "invalid corpus index row")
        cursor = offset+4+size
    require(cursor == manifest["payload_file_bytes"], "corpus index and data size differ")
    return entries


def verify_rf2(cluster, path):
    states = cluster.ready(NODES)
    placements = {}
    for node, state in states.items():
        for row in state["storage"]["tablets"]:
            require(row["durable"] >= row["committed"], "commit waterline exceeds durable storage")
            placements.setdefault(row["tablet"], []).append((node, row))
    require(len(placements) == 32, "expected 32 tablets")
    for replicas in placements.values():
        require({row["role"] for _, row in replicas} == {"Primary", "Secondary"}
                and len({node for node, _ in replicas}) == len(replicas) == 2, "tablet is not independently RF=2")
        primary = next(row for _, row in replicas if row["role"] == "Primary")
        require(all(row["durable"] >= primary["committed"] for _, row in replicas),
                "replica durability is behind the acknowledged primary waterline")
    save(path, {"sampled_monotonic_ns": time.monotonic_ns(), "nodes": states})
    return {tablet: next((node, row["committed"]) for node, row in replicas if row["role"] == "Primary")
            for tablet, replicas in placements.items()}


def register_routes(cluster, routes):
    for route in routes:
        def register():
            status, response = http_request(cluster.http_ports[NODES[0]], "POST",
                                            f"/r/{route}/api/v1/write", b"\x00")
            if status == 503:
                return False
            require(status == 204, f"could not register {route}: HTTP {status} {response!r}")
            return True
        poll(f"write registration of {route}", register)


def advanced_tablets(before, after):
    require(before.keys() == after.keys() and all(
        node == before[tablet][0] and seq >= before[tablet][1]
        for tablet, (node, seq) in after.items()
    ), "tablet roles or watermarks changed")
    return [{"tablet": tablet, "primary": node, "committed_sequences": seq - before[tablet][1]}
            for tablet, (node, seq) in sorted(after.items()) if seq > before[tablet][1]]


def lock_snapshot(cluster, path):
    counts = {}
    raw = {}
    for node in NODES:
        started = time.monotonic_ns()
        status, data = http_request(cluster.http_ports[node], "GET", "/metrics", timeout=12)
        require(status == 200, "cannot read node metrics")
        metrics = data.decode()
        raw[node] = {"start_monotonic_ns": started, "end_monotonic_ns": time.monotonic_ns(), "metrics": metrics}
        pool_metrics = "\n".join(line for line in metrics.splitlines() if line.startswith("hourwing_r02_pool_lock_"))
        parsed = {key:int(value) for key, value in parse_metrics(pool_metrics).items() if LOCK.fullmatch(key)}
        for kind in ("wait", "held"):
            buckets = [parsed[f'hourwing_r02_pool_lock_{kind}_us_bucket{{le="{bound}"}}'] for bound in LOCK_BOUNDS]
            require(buckets == sorted(buckets) and buckets[0] >= 0, "non-monotonic pool histogram")
            for bound, value in zip(LOCK_BOUNDS,buckets):
                counts[f"{node}/{kind}/{bound}"] = value
    save(path, raw)
    return counts


def alloc_snapshot(cluster):
    measurements = {}
    for node in NODES:
        path = cluster.root/f"node-{node}.boot.log"
        contents = path.read_text(errors="replace")
        result = []
        for matched in ALLOCATOR_JSON.finditer(contents):
            try:
                row, _ = json.JSONDecoder().raw_decode(contents[matched.start():])
                stats = row["jemalloc"]["stats"]
                result.append({key:stats[key] for key in ("allocated", "resident")})
            except (ValueError, KeyError):
                continue
        if result:
            measurements[str(node)] = {"last":result[-1],"snapshots":len(result),
                                       "read_monotonic_ns":time.monotonic_ns()}
    return measurements


def resources(cluster):
    sizes = {str(n):usage(cluster.children[n].pid) for n in NODES}
    return {n:{k:v for k,v in row.items() if k in ("pid","VmRSS","VmHWM","RssAnon","VmSwap","Threads","io")}
            for n,row in sizes.items()}


def disk(cluster):
    paths = [str(cluster.disk(n)) for n in NODES]
    def collect(extra):
        command = ["du","-s","-B1",*extra,*paths]
        env = {**os.environ,"LC_ALL":"C"}
        for backoff in (0.0,0.25,0.5,1.0,2.0,3.0):
            time.sleep(backoff)
            result = subprocess.run(command, text=True, capture_output=True, timeout=70, env=env)
            if result.returncode == 0:
                sizes = [int(row.split()[0]) for row in result.stdout.splitlines()]
                require(len(sizes) == len(paths), "du did not cover every replica data directory")
                return sizes
            if "No such file or directory" not in result.stderr or not all(Path(p).is_dir() for p in paths):
                break
        raise RuntimeError(f"cannot measure full replica disk usage: {result.stderr.strip()}")
    return {"allocated_bytes":collect([]),"apparent_bytes":collect(["--apparent-size"])}


def sample(cluster, stop, rows):
    while not stop.is_set():
        try:
            snapshot = resources(cluster)
            rows.append({"monotonic":time.monotonic(),"rss":sum(row["VmRSS"] for row in snapshot.values())})
        except (OSError, KeyError):
            break
        stop.wait(.40)


def confirmations(receipt, manifest, entries, number):
    requests = manifest["requests_per_round"]
    first = number*requests
    require(receipt["first_request"] == first and receipt["requests_planned"] == requests,
            "sender receipt has the wrong corpus interval")
    times = receipt["r02_ack_ns_by_request"]
    require(len(times) == requests and sum(value > 0 for value in times) == receipt["requests_ok"],
            "wrong number of per-request ACK timestamps")
    cohort = entries[first:first+requests]
    acked = sum(samples for (_, _, samples), clock in zip(cohort,times) if clock > 0)
    require(acked == receipt["acked_samples"], "per-request ACKs do not reconcile with HTTP totals")
    timely = sum(samples for (_, _, samples), clock in zip(cohort,times) if 0 < clock < WINDOW_NS)
    new_acked = 0
    if number == 4:
        per_metric = manifest["series_per_metric"]
        new_per_metric = manifest["churn"]["churning_series_per_metric"]
        prefix_new = lambda pos: (pos//per_metric)*new_per_metric+min(pos%per_metric,new_per_metric)
        for shard, ((_, _, samples), clock) in enumerate(zip(cohort,times)):
            if clock > 0:
                pos = shard*manifest["batch"]
                new_acked += prefix_new(pos+samples)-prefix_new(pos)
    return timely, new_acked


def replay(cluster, loadgen, dataset, manifest, entries, directory, number, previous, routes,
           *, allocator_stats, lock_timing):
    measured = number > 0
    directory.mkdir()
    before = resources(cluster)
    metrics_before = lock_snapshot(cluster,directory/"lock-before.json") if lock_timing else {}
    alloc_before = alloc_snapshot(cluster) if allocator_stats else {}
    point_count = manifest["active_series"]
    requests = manifest["requests_per_round"]
    stop = threading.Event()
    samples = []
    reader = threading.Thread(target=sample,args=(cluster,stop,samples))
    progress = directory/"progress.csv"
    result = directory/"replay.json"
    entrance = f"http://127.0.0.1:{cluster.http_ports[(number % 3)+1]}"
    cmd = [loadgen,"replay","--url",f"{entrance}/r/{routes[0]}/api/v1/write",
           "--dir",dataset,"--first-request",str(number*requests),"--requests",str(requests),
           "--preload","true","--concurrency","64" if measured else "8","--threads","2",
           "--rate",str(point_count/15*1.03 if measured else 20000),
           "--timeout","10","--max-retries","0" if measured else "2",
           "--order","shards","--progress-interval","0.1" if measured else "1.0",
           "--result",result,"--progress",progress]
    if len(routes) == 2:
        cmd += ["--alternate-url", f"{entrance}/r/{routes[1]}/api/v1/write"]
    if measured:
        cmd += ["--duration","15"]
    reader.start()
    try:
        status = command(cmd,directory/"replay.log",timeout=100 if measured else 300)
    finally:
        stop.set()
        reader.join()
    require(result.is_file(),f"sender exited {status} without a result")
    receipt = json.loads(result.read_text())
    require(receipt["manifest_sha256"] == manifest["payloads_sha256"]
            and receipt["samples_planned"] == point_count and receipt["status_counts"].get("204",0) == receipt["requests_ok"],
            "sender result does not correspond to the exact HTTP 204 cohort")
    if not measured:
        require(receipt["acked_samples"] == point_count, "priming did not ACK the complete active cohort")
    acks = receipt["acked_samples"]
    timely, new_acked = confirmations(receipt,manifest,entries,number)
    if measured:
        require(receipt["retries"] == 0, "unexpected retries in a measured window")
    after = resources(cluster)
    lock_after = lock_snapshot(cluster,directory/"lock-after.json") if lock_timing else {}
    lock_delta = {key:value-metrics_before[key] for key,value in lock_after.items()}
    require(all(value >= 0 for value in lock_delta.values()), "pool histogram counter decreased during replay")
    alloc_after = alloc_snapshot(cluster) if allocator_stats else {}
    time.sleep(3)
    settled = resources(cluster)
    footprint = disk(cluster)
    aggregate = lambda data: sum(row["VmRSS"] for row in data.values())
    return {"round":number,"kind":"prime" if not measured else ("churn" if number==4 else "steady"),
            "active_series":point_count,"ack_204_samples":acks,
            "ack_204_by_15s":timely if measured else None,"ack_204_after_15s":acks-timely if measured else None,
            "ack_204_samples_per_s_15s":timely/15 if measured else None,
            "churn_new_series_acked":new_acked if number == 4 else None,
            "client_wall_seconds":receipt["wall_seconds"],"requests_by_status":receipt["status_counts"],
            "retries":receipt["retries"],"peak_inflight":receipt["peak_in_flight_requests"],
            "p99_ms":receipt["latency_ms"]["p99"],"cumulative_ack_samples":previous+acks,
            "rss_before_bytes":aggregate(before),"rss_window_peak_bytes":max([aggregate(before),aggregate(after),
                                                                             *[row["rss"] for row in samples]]),
            "rss_after_bytes":aggregate(settled),
            "rss_after_by_node_bytes":{node:row["VmRSS"] for node,row in settled.items()},
            "disk":footprint,
            "allocated_disk_bytes_per_ack":sum(footprint["allocated_bytes"])/max(previous+acks,1),
            "rss_bytes_per_active_series":aggregate(settled)/point_count,
            "rss_samples":samples,"allocator_before":alloc_before,"allocator_after":alloc_after,
            "pool_histogram_replay_deltas_us":lock_delta}


def lock_p99(buckets, kind):
    total = sum(buckets[f"{node}/{kind}/+Inf"] for node in NODES)
    require(total > 0, f"no {kind} pool lock samples")
    rank = (99 * total + 99) // 100
    return next(
        bound for bound in LOCK_BOUNDS
        if sum(buckets[f"{node}/{kind}/{bound}"] for node in NODES) >= rank
    )


def summary(rows):
    steady = [row for row in rows if row["kind"]=="steady"]
    require(len(steady)==3,"expected three timed repetitions")
    fields = ("ack_204_samples_per_s_15s","rss_bytes_per_active_series",
              "allocated_disk_bytes_per_ack","rss_window_peak_bytes","p99_ms")
    churn = next((row for row in rows if row["kind"] == "churn"), None)
    meters = {}
    for row in steady:
        for bucket,count in row["pool_histogram_replay_deltas_us"].items():
            meters[bucket] = meters.get(bucket,0)+count
    fresh_alloc = []
    for row in steady:
        after,before = row["allocator_after"],row["allocator_before"]
        if all(str(n) in after and after[str(n)]["snapshots"] > before.get(str(n),{}).get("snapshots",0)
               for n in NODES):
            fresh_alloc.append({field:sum(p["last"][field] for p in after.values())
                                for field in ("allocated","resident")})
    allocator = {field:statistics.median(row[field] for row in fresh_alloc)
                 for field in ("allocated","resident")} if fresh_alloc else {}
    lock_medians = {}
    if meters:
        for kind in ("wait", "held"):
            p99s = [lock_p99(row["pool_histogram_replay_deltas_us"], kind) for row in steady]
            lock_medians[kind] = sorted(p99s, key=LOCK_BOUNDS.index)[1]
    result = {"active_series":steady[0]["active_series"],"steady_windows":len(steady),
            "steady_medians":{field:statistics.median(row[field] for row in steady) for field in fields},
            "steady_windows_fully_acked_under_15s":sum(row["ack_204_by_15s"]==row["active_series"] for row in steady),
            "steady_allocator_fresh_windows":len(fresh_alloc),"steady_allocator_median_bytes":allocator,
            "steady_pool_lock_p99_upper_us_median":lock_medians,
            "steady_histogram_bucket_totals_by_node":meters,
            "allocator_nodes_with_samples":sorted({node for row in rows for node in row["allocator_after"]}),
            "histogram_nodes":sorted({key.split("/")[0] for row in rows for key in row["pool_histogram_replay_deltas_us"]})}
    if churn is not None:
        result.update(
            churn_offered_fraction=0.10,
            churn_acked_fraction=churn["ack_204_samples"] / churn["active_series"],
            churn_samples_acked_by_15s=churn["ack_204_by_15s"],
            churn_new_series_acked=churn["churn_new_series_acked"],
            churn_rss_settled_change_bytes=churn["rss_after_bytes"] - churn["rss_before_bytes"],
        )
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary",type=Path,required=True)
    parser.add_argument("--loadgen",type=Path,required=True)
    parser.add_argument("--dataset-root",type=Path)
    parser.add_argument("--out",type=Path,required=True)
    parser.add_argument("--diagnostic",action="store_true")
    parser.add_argument("--lock-timing", action="store_true", help="collect lock histograms without allocator dumps")
    parser.add_argument("--steady-only", action="store_true", help="run cold prewrite and steady windows")
    parser.add_argument("--route-key", dest="routes", action="append", help="one or two RouteKeys, split by corpus shard")
    parser.add_argument("--shared-k", type=int, choices=range(1, 33), metavar="1..32",
                        help="write explicit widths into the product manifest")
    parser.add_argument("--series",type=int,nargs="+",default=[1000000,2000000])
    args=parser.parse_args()
    if sys.platform != "linux":
        parser.error("run on Linux to capture process and disk receipts")
    if any(n <= 0 or n % 50_000 for n in args.series) or len(set(args.series)) != len(args.series):
        parser.error("--series requires distinct positive multiples of 50,000")
    routes = args.routes or ["r02-baseline"]
    if len(routes) > 2 or len(set(routes)) != len(routes) or any(
        not re.fullmatch(r"[A-Za-z0-9_-]+(?::[A-Za-z0-9_-]+)?", route) for route in routes
    ):
        parser.error("supply at most two distinct RouteKeys")
    args.binary = args.binary.resolve(strict=True)
    args.loadgen = args.loadgen.resolve(strict=True)
    args.out = args.out.resolve()
    if args.dataset_root is not None:
        args.dataset_root = args.dataset_root.resolve(strict=True)
    os.umask(0o077)
    args.out.mkdir()
    if args.diagnostic:
        os.environ["_RJEM_MALLOC_CONF"]="stats_interval:16777216,stats_interval_opts:Jgmdablx"
    result=[]
    for active in args.series:
        size=args.out/str(active)
        size.mkdir()
        dataset=(args.dataset_root/str(active)/"corpus") if args.dataset_root else size/"corpus"
        if args.dataset_root:
            manifest=json.loads((dataset/"manifest.json").read_text())
            require(manifest["active_series"]==active and sha(dataset/"payloads.bin")==manifest["payloads_sha256"],
                    "diagnostic corpus differs")
        else:
            manifest=series_dataset(args.loadgen,dataset,active)
        entries=corpus_index(dataset,manifest)
        rows=[]
        cluster = Cluster(size/"processes",str(args.binary),2,size/"lifecycle.jsonl")
        if args.shared_k is not None:
            config = json.loads(cluster.config.read_text())
            config["route_key_shared_k"] = dict.fromkeys(routes, args.shared_k)
            cluster.config.write_text(json.dumps(config) + "\n")
        with cluster:
            before = verify_rf2(cluster,size/"rf2-start.json")
            cluster.wait_empty_query()
            register_routes(cluster, routes)
            cumulative=0
            previous_watermarks = before
            for number in range(4 if args.steady_only else 5):
                out=size/f"window-{number}"
                row=replay(cluster,args.loadgen,dataset,manifest,entries,out,number,cumulative,routes,
                           allocator_stats=args.diagnostic,lock_timing=args.diagnostic or args.lock_timing)
                cumulative=row["cumulative_ack_samples"]
                watermarks = verify_rf2(cluster, out / "rf2-end.json")
                row["wal_advanced_tablets"] = [
                    entry["tablet"] for entry in advanced_tablets(previous_watermarks, watermarks)
                ]
                previous_watermarks = watermarks
                save(out/"resources-and-acks.json",row)
                rows.append(row)
                if args.diagnostic and number == 0:
                    require(len(row["allocator_after"]) == len(NODES), "allocator telemetry missing after priming")
                print(json.dumps({"series":active,"window":number,"acked":row["ack_204_samples"],
                                  "by_15s":row["ack_204_by_15s"],"rss_after_bytes":row["rss_after_bytes"]}),
                      flush=True)
            after = verify_rf2(cluster,size/"rf2-end.json")
            stats=summary(rows)
            stats["full_run_wal_advanced_tablets"] = advanced_tablets(before, after)
            save(size/"aggregate.json",stats)
            result.append(stats)
    save(args.out/"aggregate.json",{"diagnostic":args.diagnostic,"lock_timing":args.diagnostic or args.lock_timing,
                                   "route_keys":routes,"route_shared_k":args.shared_k or 4,
                                   "binary_sha256":sha(args.binary),"runs":result})


if __name__=="__main__":
    main()
