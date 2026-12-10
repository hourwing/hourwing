"""Reconcile synthetic remote writes before and after a clean process restart."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import time
import urllib.parse
import urllib.request

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--server", type=Path, required=True, help="Hourwing executable")
parser.add_argument("--ackcheck", type=Path, required=True, help="ackcheck executable")
parser.add_argument("out", type=Path, help="new run directory")
args = parser.parse_args()
if not __debug__:
    parser.error("checks must be enabled; run Python without -O")
db, client = (path.resolve(strict=True) for path in (args.server, args.ackcheck))
if not all(path.is_file() and os.access(path, os.X_OK) for path in (db, client)):
    parser.error("both binaries must be executable files")
out = args.out.resolve()
out.mkdir(exist_ok=False)
data = out / "db"
ledger = out / "samples.ledger"
start = 1795093200997
labels = {"__name__": "boundary", "job": "raw-export", "variant": '引号"和反斜杠\\'}
bits = ["0000000000000000", "8000000000000000", "3fb999999999999a", "3ff0000000000001",
        "0000000000000001", "0010000000000000", "7fefffffffffffff", "ffefffffffffffff"]
with socket.socket() as probe:
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
base = f"http://127.0.0.1:{port}"
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def save(name, payload):
    with (out / name).open("x") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())

def ack(name, args):
    cmd = [str(client), *args, "--url", base, "--ledger", str(ledger)]
    with (out / "commands.jsonl").open("a") as f:
        print(json.dumps(cmd), file=f)
    with (out / name).open("xb") as stdout:
        subprocess.run(cmd, stdout=stdout, check=True, timeout=40)

def varint(n):
    buf = bytearray()
    while n >= 128:
        buf.append((n & 127) | 128)
        n >>= 7
    buf.append(n)
    return bytes(buf)

def field(key, content):
    return varint(key << 3 | 2) + varint(len(content)) + content

def write_edges():
    # Prometheus WriteRequest with one TimeSeries; each value starts as exact IEEE bits.
    series = b"".join(field(1, field(1,k.encode()) + field(2,v.encode())) for k,v in sorted(labels.items()))
    for i, word in enumerate(bits):
        series += field(2, b"\x09" + bytes.fromhex(word)[::-1] + b"\x10" + varint(start+i))
    raw = field(1, series)
    # One Snappy block literal.
    n = len(raw)-1
    size = (n.bit_length()+7)//8
    tag = bytes([n<<2]) if n<60 else bytes([(59+size)<<2]) + n.to_bytes(size,"little")
    req = urllib.request.Request(base+"/api/v1/write", varint(len(raw))+tag+raw, headers={
        "Content-Encoding":"snappy", "Content-Type":"application/x-protobuf", "X-Prometheus-Remote-Write-Version":"0.1.0"})
    save("edge-prepare.json", {"labels":labels, "start_ms":start, "bits":bits})
    with http.open(req, timeout=5) as r:
        r.read()
        assert 200 <= r.status < 300
        save("edge-ack.json", {"status":r.status, "samples":len(bits)})

def read_edges(stage):
    params = urllib.parse.urlencode({"match[]":"boundary", "start":f"{start//1000}.{start%1000:03}", "end":f"{(start+7)//1000}.{(start+7)%1000:03}"})
    with http.open(base+"/api/v1/export?"+params,timeout=5) as r:
        raw = r.read()
    (out / (stage+"-edge.ndjson")).write_bytes(raw)
    rows = [json.loads(line, parse_int=lambda x: -0.0 if x=="-0" else int(x)) for line in raw.splitlines()]
    actual = []
    for row in rows:
        assert row["metric"] == labels and len(row["timestamps"]) == len(row["values"])
        actual.extend((t, struct.pack(">d", v).hex()) for t,v in zip(row["timestamps"],row["values"]))
    assert sorted(actual) == list(zip(range(start,start+len(bits)),bits)), actual

def run(stage):
    with (out/(stage+"-server.log")).open("xb") as log:
        proc = subprocess.Popen([str(db), "--data-dir", str(data), "--listen", "127.0.0.1:"+str(port), "--threads","1"], stdout=log, stderr=log)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("server exited during startup")
                if b"listening on" in (out/(stage+"-server.log")).read_bytes():
                    with http.open(base+"/health",timeout=2) as r:
                        assert r.status == 200
                    break
                time.sleep(0.025)
            else:
                raise RuntimeError("readiness timed out")
            if stage == "live":
                ack("write.json", ["write","--run","hourwing-reopen-synthetic","--seed","42","--series","16",
                    "--batch-series","4","--steps","4","--interval","1ms","--batches","12","--concurrency","1","--rate","0",
                    "--start-ms",str(start),"--labels",json.dumps({"tenant":"synthetic","region":"本地","tag":'a"b\\c'})])
                write_edges()
            ack(stage+"-verify.json", ["verify","--reader","export","--window","3ms"])
            report = json.loads((out/(stage+"-verify.json")).read_text())
            assert report["passed"] and report["acked_samples"] == report["returned_unique_samples"] == 192
            assert all(report[k] == 0 for k in ["wrong","missing_acked","extra","identical_duplicates","unacked_samples"])
            read_edges(stage)
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                code = proc.wait(15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if code:
                raise RuntimeError(f"server exit {code}")

save("provenance.json", {"binary_sha256":{"server":hashlib.sha256(db.read_bytes()).hexdigest(), "ackcheck":hashlib.sha256(client.read_bytes()).hexdigest()}, "restart":"SIGTERM, await clean exit, start fresh PID on same data", "address":base})
run("live")
run("reopened")
print("PASS: live and reopened, 192 ACKed samples plus 8 bit-exact boundary samples")
