"""Measure a healthy scope while a second scope hits its configured active-series cap."""

import argparse
from collections import Counter
import concurrent.futures
import json
import math
import os
from pathlib import Path
import statistics
import sys
import threading
import time
from urllib.parse import urlencode

from cluster import Cluster, NODES, http_request, poll, require, save, sha256
from wire import write_payload


CASES = ("review-quota-full", "review-quota-healthy")
METRIC = "r01_independent_isolation"
REQUESTS = 120


def payload(label, timestamp, value):
    return write_payload([({"__name__": METRIC, "id": label}, timestamp, value)])


def write(cluster, node, case, body):
    return http_request(cluster.http_ports[node], "POST", f"/r/{case}/api/v1/write", body, timeout=6)


def expect(reply, code, case):
    actual, body = reply
    require(actual == code, f"{case} expected HTTP {code}, got {actual}: {body.decode(errors='replace')}")
    return body


def wait_routes(cluster, timestamp):
    for case in CASES:
        def ready():
            status, body = write(cluster, 1, case, b"\0")
            if status == 503:
                return False
            expect((status,body),204,case)
            path = f"/r/{case}/api/v1/query?"+urlencode({"query":METRIC,"time":timestamp})
            for node in NODES:
                status, body = http_request(cluster.http_ports[node], "GET", path, timeout=5)
                if status == 503:
                    return False
                expect((status,body),200,case)
                require(json.loads(body)["data"]["result"] == [], "route already has test data")
            return True
        poll(f"register and prepare {case}", ready)


def primary_watermarks(cluster):
    return {(node,table["tablet"]):table["committed"] for node in NODES
            for table in cluster.status(node)["storage"]["tablets"] if table["role"]=="Primary"}


def seeded_primary(cluster, case, label, timestamp):
    before = primary_watermarks(cluster)
    expect(write(cluster,1,case,payload(label,timestamp,1)),204,case)
    after = primary_watermarks(cluster)
    advanced = [placement for placement, watermark in after.items() if watermark>before[placement]]
    require(len(advanced)==1,"one series did not advance exactly one primary tablet")
    return advanced[0]


def place_both_scopes(cluster, timestamp):
    healthy = {}
    for index in range(1,25):
        label=f"healthy-{index}"
        node, tablet=seeded_primary(cluster,CASES[1],label,timestamp-1)
        healthy.setdefault(node,(tablet,label))
        if len(healthy)==len(NODES):
            break
    for index in range(1,25):
        label=f"historical-{index}"
        # A can create a historical identity without occupying an active slot. A later
        # sample for these same labels routes to the same primary and would reactivate it.
        node, tablet=seeded_primary(cluster,CASES[0],label,timestamp-3*3600)
        if node in healthy:
            b_tablet, b_label=healthy[node]
            return {"node":node,"a_tablet":tablet,"b_tablet":b_tablet,"a_label":label,"b_label":b_label}
    raise RuntimeError("could not put both scopes on the same primary through normal writes")


def sample_burst(cluster, corpus, contend, blocked):
    started, stop = threading.Event(), threading.Event()
    observations = Counter()

    def pressure():
        started_at = time.monotonic_ns()
        while not stop.is_set():
            status, body = write(cluster, NODES[sum(observations.values()) % len(NODES)], CASES[0], blocked)
            observations[str(status)] += 1
            expect((status,body),429,CASES[0])
            require(b"active_series" in body,"unexpected 429 dimension")
            started.set()
            stop.wait(.01)
        return time.monotonic_ns()-started_at

    acknowledgements = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as worker:
        task = worker.submit(pressure) if contend else None
        try:
            if task:
                require(started.wait(8), "A did not start receiving 429 before B committed")
            for index, wire in enumerate(corpus):
                began = time.monotonic_ns()
                reply = write(cluster, NODES[index%len(NODES)], CASES[1], wire)
                acknowledgements.append(time.monotonic_ns()-began)
                expect(reply,204,CASES[1])
        finally:
            stop.set()
        if task:
            worker_ns = task.result()
            require(observations["429"] >= 2, "A did not sustain rejected requests during B window")
        else:
            worker_ns = None
    p99 = sorted(acknowledgements)[math.ceil(len(acknowledgements)*.99)-1]/1e6
    return {"contended":contend,"p99_ms":p99,"b_204":len(acknowledgements),"b_elapsed_ns":acknowledgements,
            "a_status_counts":dict(observations),"a_worker_elapsed_ns":worker_ns}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("output",type=Path)
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("run on Linux to verify the product processes")
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    os.umask(0o077)
    args.output.mkdir()
    cluster = Cluster(args.output/"cluster", str(args.binary), 2, args.output/"lifecycle.jsonl")
    config = json.loads(cluster.config.read_text())
    config["cardinality_quotas"] = {"scopes":{CASES[0]:{"max_active_series":0}}}
    cluster.config.write_text(json.dumps(config))
    sample_start = int(time.time())-1800
    with cluster:
        wait_routes(cluster,sample_start)
        placement = place_both_scopes(cluster,sample_start)
        blocked = payload(placement["a_label"], sample_start, 0)
        before = primary_watermarks(cluster)
        results = []
        for pair in range(3):
            for arm, contend in enumerate((False,True) if pair%2 == 0 else (True,False)):
                start = sample_start+1+(2*pair+arm)*REQUESTS
                cohort = [payload(placement["b_label"],start+offset,offset) for offset in range(REQUESTS)]
                results.append({"pair":pair+1,**sample_burst(cluster,cohort,contend,blocked)})
        path = f"/r/{CASES[0]}/api/v1/query?"+urlencode({"query":METRIC,"time":sample_start})
        status, body = http_request(cluster.http_ports[3],"GET",path)
        expect((status,body),200,CASES[0])
        require(json.loads(body)["data"]["result"] == [], "rejected samples are queryable")
        save(args.output/"replica-end.json", cluster.ready(NODES))
        after = primary_watermarks(cluster)
        advances = {place:after[place]-seq for place,seq in before.items() if after[place]!=seq}
        require(advances == {(placement["node"],placement["b_tablet"]):REQUESTS*6},
                f"unexpected measured WAL advances: {advances}")
    rates = {str(contend):statistics.median(row["p99_ms"] for row in results if row["contended"]==contend)
             for contend in (False,True)}
    summary = {"binary_sha256":sha256(args.binary),"requests_per_arm":REQUESTS,"pairs":3,
               "steady_p99_ms":rates,"p99_ratio":rates["True"]/rates["False"],"windows":results,
               "placement":placement}
    save(args.output/"isolation.json",summary)
    print(json.dumps({key:value for key,value in summary.items() if key!="windows"}))


if __name__ == "__main__":
    main()
