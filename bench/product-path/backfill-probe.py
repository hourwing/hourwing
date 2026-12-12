"""Exercise multi-page repair and failover with more than 96 MiB at one timestamp."""

import argparse
import importlib.util
import json
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import urlencode

spec = importlib.util.spec_from_file_location("latency", Path(__file__).with_name("query-latency.py"))
latency = importlib.util.module_from_spec(spec)
spec.loader.exec_module(latency)


def wait_for(label, check):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.1)
    raise TimeoutError(label)


def tablets(port):
    code, body = latency.get(port, "/api/v1/status/cluster")
    if code != 200:
        return []
    return json.loads(body)["data"]["tablets"]


def exercise(cluster, root, label_bytes):
    path = "/r/demo/api/v1"
    timestamp = int(time.time())
    for base in range(0, 52_000, 2_000):
        payload = latency.write_payload(
            ({"__name__": "test_volume", "id": str(index), "device": "g" * label_bytes},
             timestamp, 1.0) for index in range(base, base + 2_000)
        )
        code, body = latency.post(cluster.http[1], path + "/write", payload, timeout=25)
        if code != 204:
            raise RuntimeError((base, code, body[:200]))
    wait_for("published write watermark", lambda: any(
        row["primary_committed_seq"] == 26 for row in tablets(cluster.http[1])))
    [tablet] = [row for row in tablets(cluster.http[1]) if row["primary_committed_seq"]]
    primary, secondary = tablet["primary_node"], tablet["secondary_node"]
    [spare] = set(cluster.http) - {primary, secondary}
    observer = cluster.http[spare]
    previous = cluster.procs[secondary]
    previous.terminate()
    previous.wait(timeout=35)
    observed = []

    def repaired():
        for row in tablets(observer):
            if row["tablet_id"] == tablet["tablet_id"] and row["secondary_node"] == spare:
                state = (row["secondary_caught_up"], row["secondary_backfill_started"])
                if not observed or state != observed[-1]:
                    observed.append(state)
                return state[0]
        return False

    wait_for("verified history on replacement", repaired)
    counters = latency.metrics(observer)
    pages = counters["hourwing_repair_backfill_slices_total"]
    copied = counters["hourwing_repair_backfill_rows_total"]
    expected_pages = 2 if label_bytes >= 1856 else 1
    if not any(not ready for ready, _ in observed) or copied != 52_000 or pages != expected_pages:
        raise RuntimeError((observed, pages, copied))
    with (root / "restart.log").open("wb") as log:
        command = [arg for arg in previous.args if arg != "--tablet-bootstrap"]
        cluster.procs[secondary] = subprocess.Popen(command, stdout=log, stderr=log)
    cluster.wait_ready(timeout_s=45)
    cluster.procs[primary].terminate()
    cluster.procs[primary].wait(timeout=35)
    def promoted():
        return any(row["tablet_id"] == tablet["tablet_id"] and row["primary_node"] == spare
                   and row["primary_lease_valid"] and row["primary_caught_up"]
                   for row in tablets(observer))

    wait_for("replacement promoted", promoted)
    retries = []
    deadline = time.monotonic() + 60
    verified = 0
    for digit in range(10):
        expression = f'count(test_volume{{id=~".*{digit}"}})'
        query = urlencode({"query": expression, "time": timestamp})
        while True:
            code, body = latency.get(observer, f"{path}/query?{query}", timeout=30)
            if code != 503 or time.monotonic() >= deadline:
                break
            retries.append(json.loads(body)["error"])
            time.sleep(0.25)
        if code != 200 or json.loads(body)["data"]["result"][0]["value"][1] != "5200":
            raise RuntimeError((expression, code, body[:250]))
        verified += 5_200
    if not promoted():
        raise RuntimeError("the replacement no longer owns the tablet")
    print(json.dumps({"label_bytes": label_bytes, "pages": pages, "observed": observed,
                      "promotion_read_retries": retries,
                      "bytes": counters["hourwing_repair_backfill_bytes_total"],
                      "rows": copied, "read_after_promotion": verified}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--label-bytes", type=int, choices=(1024, 1855, 1856, 2048), default=2048)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        latency.Cluster.create(root)
        manifest = root / "cluster.json"
        config = json.loads(manifest.read_text())
        config.update(dead_node_delay="2s", route_key_shared_k={"demo": 1})
        manifest.write_text(json.dumps(config))
        cluster = latency.Cluster(root, args.binary.resolve(), 2)
        try:
            cluster.launch(True, "fresh")
            cluster.wait_ready(timeout_s=45)
            exercise(cluster, root, args.label_bytes)
        finally:
            for child in cluster.procs.values():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=10)


if __name__ == "__main__":
    main()
