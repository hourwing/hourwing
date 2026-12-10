#!/usr/bin/env python3
"""Run hourwing-loadgen on the explicitly bound Linux peer. SSH carries control and artifacts."""

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
from uuid import UUID


PRIVATE = tuple(ipaddress.ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
DATA_FILES = ("manifest.json", "payloads.bin", "index.bin")


def need(ok, message):
    if not ok:
        raise ValueError(message)


def private_ip(value, label):
    try:
        ip = ipaddress.IPv4Address(value)
    except ipaddress.AddressValueError:
        raise ValueError(f"{label} requires a literal RFC1918 IPv4 address") from None
    need(any(ip in subnet for subnet in PRIVATE), f"{label} requires a literal RFC1918 IPv4 address")
    return str(ip)


def command_json(*argv):
    return json.loads(subprocess.check_output(argv, text=True, timeout=10))


def host_identity(own_ip, peer_ip):
    addresses = {
        addr["local"]
        for interface in command_json("ip", "-j", "-4", "address", "show")
        for addr in interface["addr_info"]
    }
    need(own_ip in addresses, f"{own_ip} is not assigned on this host")
    need(peer_ip not in addresses, f"peer {peer_ip} is also assigned on this host")
    route, = command_json("ip", "-j", "-4", "route", "get", peer_ip)
    need(route.get("type") != "local" and route.get("prefsrc", route.get("src")) == own_ip,
         f"route to {peer_ip} does not use source address {own_ip}")
    boot = subprocess.check_output(["cat", "/proc/sys/kernel/random/boot_id"], text=True, timeout=5).strip()
    machine = subprocess.check_output(["cat", "/etc/machine-id"], text=True, timeout=5).strip()
    need(re.fullmatch(r"[0-9a-f]{32}", machine) and int(machine, 16), "invalid Linux machine-id")
    boot_id = UUID(boot)
    need(boot_id.int, "invalid Linux boot_id")
    return {"ip": own_ip, "boot_id": str(boot_id), "machine": hashlib.sha256(machine.encode()).hexdigest()}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def file_signature(path, readonly=False):
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode), f"expected a regular file at {path}")
    if readonly:
        need(not info.st_mode & 0o222 or os.statvfs(path).f_flag & os.ST_RDONLY,
             f"dataset file must be read-only: {path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def dataset_signature(directory):
    return {name: file_signature(directory / name, readonly=True) for name in DATA_FILES}


def inspect_dataset(directory):
    signature = dataset_signature(directory)
    digests = {name: sha256(directory / name) for name in DATA_FILES}
    manifest = json.loads((directory / "manifest.json").read_text())
    need(isinstance(manifest, dict), f"invalid JSON object in {directory}/manifest.json")
    need(manifest.get("payloads_sha256") == digests["payloads.bin"],
         f"payloads.bin SHA-256 does not match {directory}/manifest.json")
    need(manifest.get("payload_file_bytes") == signature["payloads.bin"][2],
         f"payloads.bin length does not match {directory}/manifest.json")
    need(signature == dataset_signature(directory), f"dataset changed while being checked: {directory}")
    return {"signature": signature, "digests": digests}


def bench_env(name, default=""):
    return os.environ.get(f"HOURWING_{name}") or os.environ.get(f"CDB_{name}") or default


def ssh_config():
    target = bench_env("LOADGEN_HOST")
    need(target, "split mode requires HOURWING_LOADGEN_HOST ([user@]private-IPv4)")
    user, sep, host = target.rpartition("@")
    need(not sep or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]*", user), "invalid HOURWING_LOADGEN_HOST user")
    client = private_ip(host, "HOURWING_LOADGEN_HOST")
    database = private_ip(bench_env("BENCH_BIND"), "HOURWING_BENCH_BIND")
    need(client != database, "the database and load generator addresses must differ")
    binary = Path(bench_env("LOADGEN_BIN"))
    datasets = Path(bench_env("LOADGEN_DATASETS"))
    need(binary.is_absolute() and datasets.is_absolute(),
         "split mode requires absolute HOURWING_LOADGEN_BIN and HOURWING_LOADGEN_DATASETS on the load host")
    timeout = int(bench_env("LOADGEN_TIMEOUT_S", "7200"))
    need(timeout > 0, "HOURWING_LOADGEN_TIMEOUT_S must be positive")
    argv = ["ssh", "-F", "/dev/null", "-T", "-a", "-x", "-b", database,
            "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ClearAllForwardings=yes",
            "-o", "ConnectTimeout=5", "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=3"]
    if key := bench_env("LOADGEN_SSH_KEY"):
        argv += ["-o", "IdentitiesOnly=yes", "-i", key]
    return argv + ["--", target], database, client, binary, datasets, timeout


def call_peer(ssh, request, timeout):
    remote = "python3 -I - _worker " + shlex.quote(json.dumps(request))
    reply = subprocess.run(ssh + [remote], input=Path(__file__).read_text(), text=True,
                           stdout=subprocess.PIPE, timeout=timeout)
    need(reply.returncode == 0, f"SSH load host command exited {reply.returncode}")
    try:
        return json.loads(reply.stdout)
    except json.JSONDecodeError as exc:
        raise ValueError("load host returned invalid control JSON") from exc


def check(dataset):
    ssh, database, client, binary, datasets, timeout = ssh_config()
    db_identity = host_identity(database, client)
    remote_path = None
    local_checks = None
    if dataset is not None:
        dataset = Path(dataset)
        remote_path = str(datasets / dataset.name)
        if bench_env("BENCH_REQUIRE_SPLIT") == "1":
            # Only the local controller has sibling scripts; the peer worker runs from stdin.
            sys.path.insert(0, str(Path(__file__).resolve().parent))
            from g2_acceptance import check_manifest
            check_manifest(dataset.name, json.loads((dataset / "manifest.json").read_text()))
        local_checks = inspect_dataset(dataset)
    request = {"database": database, "client": client, "binary": str(binary), "dataset": remote_path,
               "datasets": str(datasets), "operation": "check"}
    remote = call_peer(ssh, request, timeout if dataset is not None else 30)
    peer = remote["identity"]
    need(peer["ip"] == client and peer["boot_id"] != db_identity["boot_id"]
         and peer["machine"] != db_identity["machine"], "load generator must be a different Linux machine")
    if local_checks is not None:
        need(local_checks["digests"] == remote["dataset"]["digests"],
             f"dataset SHA-256 mismatch between {dataset} and {client}:{remote_path}")
    return {
        "request": request, "remote": remote,
        "provenance": {"mode": "split", "database": db_identity, "client": peer,
                       "binary_sha256": remote["binary_sha256"],
                       "dataset_sha256": None if local_checks is None else local_checks["digests"]},
    }


def validate_base(base, database):
    url = urlsplit(base)
    need(url.scheme == "http" and url.hostname == database and url.port is not None and url.port > 0
         and base == f"http://{database}:{url.port}", "client URL must target the bound database IPv4 and port")


def clock_mark():
    return [time.time_ns() // 1_000_000, time.monotonic_ns() // 1_000_000]


def worker(request):
    clock_before = clock_mark()
    database, client = request["database"], request["client"]
    connection = os.environ.get("SSH_CONNECTION", "").split()
    need(len(connection) == 4 and connection[0] == database and connection[2] == client,
         "SSH connection addresses do not match the bound private pair")
    identity = host_identity(client, database)
    binary = Path(request["binary"]).resolve(strict=True)
    need(os.access(binary, os.X_OK), f"loadgen is not executable: {binary}")
    signature = file_signature(binary)
    dataset = request["dataset"]
    if request["operation"] == "check":
        need(Path(request["datasets"]).is_dir(), f"missing load host dataset root {request['datasets']}")
        return {"identity": identity, "binary_signature": signature, "binary_sha256": sha256(binary),
                "dataset": inspect_dataset(Path(dataset)) if dataset is not None else None}

    proof = request["proof"]
    need(identity == proof["identity"], "load host identity changed since preflight")
    need(signature == proof["binary_signature"], "load host hourwing-loadgen changed since preflight")
    dataset = Path(dataset)
    need(dataset_signature(dataset) == proof["dataset"]["signature"], "load host dataset changed since preflight")
    action, base = request["action"], request["base"]
    validate_base(base, database)
    need(action in ("replay", "verify"), "unknown loadgen action")
    subprocess.run(["curl", "--noproxy", "*", "-fsS", "--max-time", "5", "-o", "/dev/null", base + "/health"],
                   stdin=subprocess.DEVNULL, check=True, timeout=8)
    url = base + "/api/v1/write" if action == "replay" else base

    # The timed phase sends only direct HTTP traffic. Keep a remote copy if the SSH connection drops.
    raw_dir = Path(tempfile.mkdtemp(prefix="hourwing-loadgen-"))
    print(f"load host diagnostics: {raw_dir}", file=sys.stderr, flush=True)
    progress = raw_dir / "progress.csv"
    stdout = raw_dir / "stdout.json"
    stderr = raw_dir / "client.log"
    cmd = [str(binary), action, "--url", url, "--dir", str(dataset), *request["args"]]
    if action == "replay":
        cmd += ["--progress", str(progress)]
    with stdout.open("w") as out, stderr.open("w") as err:
        try:
            rc = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                timeout=request["timeout"]).returncode
        except subprocess.TimeoutExpired:
            print(f"hourwing-loadgen timed out after {request['timeout']} s", file=err)
            rc = 124
    clock_after = clock_mark()
    if dataset_signature(dataset) != proof["dataset"]["signature"]:
        with stderr.open("a") as err:
            print("load host dataset changed during the run", file=err)
        rc = 1
    print(stderr.read_text(errors="replace"), file=sys.stderr, end="")
    if rc != 0:
        print(f"remote hourwing-loadgen {action} exited {rc}", file=sys.stderr)
    return {"rc": rc, "clocks": [clock_before, clock_after], "result": stdout.read_text(errors="replace"),
            "progress": progress.read_text(errors="replace") if progress.exists() else None}


def run(args):
    ssh, database, client, binary, datasets, timeout = ssh_config()
    proof = json.loads(Path(args.proof).read_text())
    request = proof["request"]
    need((request["database"], request["client"], request["binary"], request["datasets"])
         == (database, client, str(binary), str(datasets)), "split configuration changed since preflight")
    validate_base(args.base, database)
    request.update(operation="run", proof=proof["remote"], action=args.action,
                   base=args.base, args=args.client_args, timeout=timeout)
    clock_before = clock_mark()
    reply = call_peer(ssh, request, timeout + 60)
    clock_after = clock_mark()
    if args.progress != "-" and reply["progress"] is not None:
        Path(args.progress).write_text(reply["progress"])
    output = Path(args.result)
    expected_url = args.base + "/api/v1/write" if args.action == "replay" else args.base
    try:
        result = json.loads(reply["result"])
        need(isinstance(result, dict) and result.get("kind") == args.action
             and result.get("url") == expected_url and result.get("dir") == request["dataset"],
             "client JSON does not match the requested action, private URL and dataset")
        if args.action == "replay":
            need(result.get("manifest_sha256") == proof["provenance"]["dataset_sha256"]["payloads.bin"],
                 "replay JSON does not match the checked payload digest")
    except ValueError:
        if reply["result"]:
            output.with_suffix(output.suffix + ".stdout").write_text(reply["result"])
        raise
    if args.action == "replay":
        result["split_timing"] = {"database": [clock_before, clock_after], "client": reply["clocks"]}
    output.write_text(json.dumps(result) + "\n")
    need(reply["rc"] == 0, f"remote hourwing-loadgen {args.action} failed")
    if args.action == "verify":
        need(result.get("ok") is True, "remote verification did not pass")
    need(args.progress == "-" or reply["progress"] is not None, "remote replay produced no progress CSV")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check").add_argument("dataset", nargs="?")
    run_parser = sub.add_parser("run")
    for name in ("proof", "action", "base", "result", "progress"):
        run_parser.add_argument(name)
    run_parser.add_argument("client_args", nargs=argparse.REMAINDER)
    sub.add_parser("_worker").add_argument("request")
    args = parser.parse_args()
    try:
        if args.command == "run":
            run(args)
        elif args.command == "check":
            print(json.dumps(check(args.dataset)))
        else:
            print(json.dumps(worker(json.loads(args.request))))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        print(f"split-loadgen: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
