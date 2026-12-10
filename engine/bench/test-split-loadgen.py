#!/usr/bin/env python3
"""Exercise the real shell entries and SSH worker with two offline roles."""

import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest


BENCH = Path(__file__).resolve().parent
DB_IP, CLIENT_IP = "10.20.30.11", "10.20.30.12"
DB_BOOT, CLIENT_BOOT = "11111111-0000-4000-8000-000000000001", "22222222-0000-4000-8000-000000000002"

# All network and workload executables in PATH are fixtures. The fake SSH executes the real
# worker received on stdin, with a different interface, route, boot ID, and dataset tree.
STUB = r'''
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit

cmd = Path(sys.argv[0]).name
args = sys.argv[1:]
role = os.environ.get("FIXTURE_ROLE", "db")
db, client = os.environ["FIXTURE_DB"], os.environ["FIXTURE_CLIENT"]
db_ready = Path(os.environ["FIXTURE_DB_READY"])
ip = db if role == "db" else client
def record(*fields):
    with open(os.environ["FIXTURE_EVENTS"], "a") as out:
        out.write(json.dumps((role, cmd, *fields)) + "\n")

def loadgen_env(name):
    return os.environ.get(f"HOURWING_LOADGEN_{name}") or os.environ.get(f"CDB_LOADGEN_{name}")

if cmd == "ssh":
    record(args)
    assert args[args.index("-b") + 1] == db
    assert args[-2] == f"bench@{client}"
    assert "StrictHostKeyChecking=yes" in args and "ClearAllForwardings=yes" in args
    assert not any(flag in args for flag in ("-L", "-R", "-D", "-J"))
    if os.environ.get("FIXTURE_SSH_FAIL"):
        sys.exit("fixture SSH unavailable")
    connection = f"{db} 20000 {client} 22"
    if os.environ.get("FIXTURE_WRONG_SSH"):
        connection = f"10.9.9.9 20000 {client} 22"
    env = dict(os.environ, FIXTURE_ROLE="client", SSH_CONNECTION=connection)
    sys.exit(subprocess.run(shlex.split(args[-1]), input=sys.stdin.buffer.read(), env=env).returncode)
elif cmd == "ip":
    if args[2:4] == ["address", "show"]:
        local = [ip]
        if role == "db" and os.environ.get("FIXTURE_LOCAL_PEER"):
            local.append(client)
        print(json.dumps([{"addr_info": [{"local": x} for x in local]}]))
    else:
        assert args[2:4] == ["route", "get"] and args[4] == (client if role == "db" else db)
        source = "10.9.9.9" if role == "client" and os.environ.get("FIXTURE_WRONG_ROUTE") else ip
        print(json.dumps([{"prefsrc": source, "dev": "eth0"}]))
elif cmd == "cat":
    if args == ["/proc/sys/kernel/random/boot_id"]:
        print(os.environ["FIXTURE_CLIENT_BOOT"] if role == "client" and not os.environ.get("FIXTURE_SAME_BOOT")
              else os.environ["FIXTURE_DB_BOOT"])
    elif args == ["/etc/machine-id"]:
        print(("a" if role == "db" else "b") * 32)
    else:
        os.execv("/bin/cat", ["cat", *args])
elif cmd == "curl":
    url = next(a for a in args if a.startswith("http://"))
    record(url)
    assert args[args.index("--noproxy") + 1] == "*"
    assert url.startswith(f"http://{db}:") or (role == "db" and url.startswith("http://127.0.0.1:"))
    port = int(os.environ.get("HOURWING_PORT") or os.environ.get("CDB_PORT") or "9201")
    if url.endswith("/health") and urlsplit(url).port == port and not db_ready.exists():
        if "-w" in args:
            print(503)
        else:
            sys.exit(22)
        sys.exit(0)
    if "-o" in args and args[args.index("-o") + 1] != "/dev/null":
        count = int(os.environ.get("FIXTURE_SERIES_COUNT", "1"))
        Path(args[args.index("-o") + 1]).write_text(json.dumps({"data": [count]}))
    if "-w" in args:
        print(os.environ.get("FIXTURE_COUNT_HTTP", "200") if url.endswith("/series/count") else 200)
    elif "-o" not in args:
        print("OK")
elif cmd in ("loadgen", "local-loadgen"):
    action = args[0]
    record(action, args)
    if action == "sink":
        assert role == "db"
        time.sleep(12)
        sys.exit(0)
    def get(flag):
        return args[args.index(flag) + 1]
    dataset = Path(get("--dir"))
    manifest = json.loads((dataset / "manifest.json").read_text())
    if role == "client":
        assert cmd == "loadgen"
        assert str(dataset).startswith(loadgen_env("DATASETS") + "/")
        assert get("--url").startswith(f"http://{db}:")
    elif loadgen_env("HOST"):
        sys.exit("split invocation fell back to local client")
    result = dict(kind=action, url=get("--url"), dir=str(dataset), complete=True, ok=True,
                  manifest_sha256=manifest["payloads_sha256"], concurrency=1, acked_samples=2,
                  acked_samples_per_s=1, wall_seconds=2, max_pacing_lag_ms=0, requests_err=0,
                  latency_ms={"p50": 1, "p99": 2}, client_cpu_seconds={"user": 0, "sys": 0},
                  disk_checks={"requests_with_nonresident_pages_at_send": 0})
    if action == "replay" and manifest.get("format") in ("hourwing-loadgen/1", "cdb-loadgen/1"):
        sink = ":9301/" in get("--url")
        rate = int(os.environ.get("FIXTURE_SINK_RATE", "20000")) if sink else 10000
        result.update(concurrency=int(get("--concurrency")), client_threads=int(get("--threads")),
                      order=get("--order"), preload={"done": True, "sha256_ok": True},
                      command=[cmd, *args], acked_samples=manifest["total_samples"],
                      samples_planned=manifest["total_samples"], first_request=0,
                      requests_ok=manifest["requests"], requests_planned=manifest["requests"],
                      requests_failed_after_retries=0, requests_dropped_4xx=0,
                      acked_samples_per_s=rate, wall_seconds=manifest["total_samples"] / rate)
    if "--progress" in args:
        Path(get("--progress")).write_text("seconds,samples\n0,0\n")
    if "--result" in args:
        Path(get("--result")).write_text(json.dumps(result))
    print(json.dumps(result))
    if os.environ.get("FIXTURE_CLIENT_FAIL") == action:
        sys.exit(f"fixture {action} failed after writing diagnostics")
elif cmd == "fake-db":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(int(os.environ.get("FIXTURE_DB_EXIT", "0"))))
    record(args)
    try:
        db_ready.touch()
        time.sleep(12)
    finally:
        db_ready.unlink(missing_ok=True)
elif cmd == "ps":
    if args[:2] == ["-o", "comm="]:
        print(os.environ["FIXTURE_DB_INTERPRETER"])
    elif args[:2] == ["-o", "rss="]:
        print(2048)
    elif args[:2] == ["-o", "time="]:
        print("0:00.01")
    else:
        assert args[:2] == ["-o", "stat="]
        try:
            os.kill(int(args[-1]), 0)
        except ProcessLookupError:
            sys.exit(1)
        print("S")
elif cmd == "sleep":
    time.sleep(min(float(args[0]), 0.04))
elif cmd == "uname":
    if os.environ.get("FIXTURE_LINUX_DRIVER"):
        print("x86_64" if args == ["-m"] else "Linux")
    else:
        os.execv(os.environ["FIXTURE_REAL_UNAME"], ["uname", *args])
elif cmd == "df":
    print("Filesystem 1024-blocks Used Available Capacity Mounted on")
    print("stub 1000000000 1 999999999 1% /")
elif cmd == "lsof":
    sys.exit(1)
elif cmd == "git":
    if "rev-parse" in args:
        print("fixture-revision")
else:
    record(args)
    print("fixture " + cmd)
'''


class SplitBenchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.bench = self.root / "engine" / "bench"
        (self.bench / "tools").mkdir(parents=True)
        for file in ("linux-g2.sh", "lib.sh", "ingest.sh", "rss-steady.sh", "sink-ceiling.sh",
                     "medians.py", "benchutil.py", "host_metrics.py", "split-loadgen.py", "g2_acceptance.py"):
            shutil.copy2(BENCH / file, self.bench / file)
        # Production starts an ELF directly on Linux. Launch the Python mock through
        # its real executable so the copied sys_start still checks the kernel PID.
        lib = self.bench / "lib.sh"
        source = lib.read_text()
        db_argv = '      SYS_CMD=("$HOURWING_BIN" --data-dir "$data" --listen "$BENCH_LISTEN_IP:$HOURWING_PORT")\n'
        self.assertEqual(source.count(db_argv), 1)
        lib.write_text(source.replace(db_argv, db_argv + '''      if [[ -n $FIXTURE_DB_INTERPRETER ]]; then
        SYS_CMD=("$FIXTURE_DB_INTERPRETER" "${SYS_CMD[@]}")
      fi
'''))
        (self.bench / "tools/fsync_par.py").write_text('print("fixture fsync probe")\n')
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.local = self.root / "db" / "datasets" / "tiny"
        self.remote = self.root / "peer datasets" / "tiny"
        self.scratch = self.root / "scratch"
        self.scratch.mkdir()
        self.results = self.root / "results"
        self.events = self.root / "events.jsonl"
        self.events.touch()
        for cmd in ("ssh", "ip", "cat", "curl", "loadgen", "local-loadgen", "fake-db", "ps", "sleep",
                    "uname", "df", "lsof", "git", "cargo", "rustc", "findmnt", "lsblk", "free", "lscpu", "vm"):
            path = self.bin / cmd
            path.write_text(f"#!{sys.executable}\n" + STUB)
            path.chmod(0o700)
        payload = b"fixture payload"
        manifest = dict(active_series=1, unique_series=1, rounds=2, total_samples=2,
                        payload_file_bytes=len(payload), payloads_sha256=hashlib.sha256(payload).hexdigest())
        for directory in (self.local, self.remote):
            directory.mkdir(parents=True)
            for name, content in (("manifest.json", json.dumps(manifest).encode()), ("payloads.bin", payload),
                                  ("index.bin", b"index-fixture")):
                self.write_readonly(directory / name, content)
        self.env = os.environ.copy()
        for name in list(self.env):
            if name.startswith(("HOURWING_", "CDB_", "FIXTURE_")) or name == "LOADGEN":
                del self.env[name]
        self.env.update(
            PATH=str(self.bin) + os.pathsep + self.env["PATH"], TMPDIR=str(self.scratch),
            FIXTURE_EVENTS=str(self.events), FIXTURE_DB_READY=str(self.scratch / "database.ready"),
            FIXTURE_DB_INTERPRETER=str(Path(sys.executable).resolve()), FIXTURE_REAL_UNAME=shutil.which("uname"),
            FIXTURE_DB=DB_IP, FIXTURE_CLIENT=CLIENT_IP, FIXTURE_DB_BOOT=DB_BOOT, FIXTURE_CLIENT_BOOT=CLIENT_BOOT,
            HOURWING_BENCH_DIR=str(self.local.parents[1]), HOURWING_BIN=str(self.bin / "fake-db"),
            HOURWING_LOADGEN=str(self.bin / "local-loadgen"), VM_BIN=str(self.bin / "vm"),
            RESULTS_DIR=str(self.results), SETTLE_S="0", POST_S="0", DURATION_S="1", FORCE_MERGE="0",
            VERIFY_SERIES="1", FOOTPRINT="0", SINK_THREADS="1", READY_TIMEOUT="3",
        )
        self.split_env = dict(
            HOURWING_LOADGEN_HOST=f"bench@{CLIENT_IP}", HOURWING_BENCH_BIND=DB_IP,
            HOURWING_LOADGEN_DATASETS=str(self.remote.parent), HOURWING_LOADGEN_BIN=str(self.bin / "loadgen"),
            HOURWING_LOADGEN_TIMEOUT_S="5",
        )

    @staticmethod
    def write_readonly(path, content):
        if path.exists():
            path.chmod(0o600)
        path.write_bytes(content)
        path.chmod(0o444)

    def run_bench(self, file, *args, split=True, legacy_env=False, **env):
        argv = [str(self.bench / file), *args]
        if file.endswith(".py"):
            argv = [sys.executable, "-I", *argv]
        settings = dict(self.env, **(self.split_env if split else {}))
        if legacy_env:
            settings["LOADGEN"] = settings.pop("HOURWING_LOADGEN")
            settings = {name.replace("HOURWING_", "CDB_", 1) if name.startswith("HOURWING_") else name: value
                        for name, value in settings.items()}
        if file == "linux-g2.sh":
            settings["FIXTURE_LINUX_DRIVER"] = "1"
        settings.update(env)
        return subprocess.run(argv, cwd=self.root, env=settings, capture_output=True, text=True, timeout=35)

    def read_events(self):
        return [json.loads(line) for line in self.events.read_text().splitlines()]

    def read_log(self, name):
        return "\n".join(p.read_text() for p in self.root.rglob(name))

    def test_split_ingest_rss_and_sink_use_remote_client(self):
        for file, args in (("ingest.sh", ("cdb", "tiny", "1", "1")),
                           ("rss-steady.sh", ("hourwing", "tiny", "1")),
                           ("sink-ceiling.sh", ("tiny", "1"))):
            with self.subTest(file=file):
                result = self.run_bench(file, *args, CDB_LOADGEN_HOST="unused@10.20.30.13", CDB_PORT="9209",
                                        HOURWING_PORT="9201")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr + self.read_log("replay.log"))
        events = self.read_events()
        actions = [(e[0], e[2]) for e in events if e[1] in ("loadgen", "local-loadgen")]
        self.assertEqual(actions, [("client", "replay"), ("client", "verify"), ("client", "replay"),
                                   ("db", "sink"), ("client", "replay")])
        for role, cmd, args in (e for e in events if e[1] == "fake-db"):
            self.assertEqual(role, "db")
            self.assertIn(f"{DB_IP}:9201", args)
        sink_args = next(e[3] for e in events if e[1:3] == ["local-loadgen", "sink"])
        self.assertIn(f"{DB_IP}:9301", sink_args)
        for path in self.results.glob("*.json"):
            r = json.loads(path.read_text())
            self.assertEqual(r["loadgen"]["database"]["boot_id"], DB_BOOT)
            self.assertEqual(r["loadgen"]["client"]["boot_id"], CLIENT_BOOT)
            self.assertEqual(r["loadgen"]["dataset_sha256"]["index.bin"], hashlib.sha256(b"index-fixture").hexdigest())
        self.assertEqual(len(list(self.results.glob("*.json"))), 3)
        ingest = self.results / "hourwing-tiny-c1-run1.json"
        self.assertEqual(json.loads(ingest.read_text())["system"], "hourwing")
        self.assertIn("seconds,samples", self.read_log("replay-progress.csv"))
        self.assertIn("load host diagnostics", self.read_log("verify.log"))

    def test_local_small_sample_uses_loopback_without_ssh(self):
        result = self.run_bench("sink-ceiling.sh", "tiny", "1", split=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        r = json.loads((self.results / "sink-tiny-c1.json").read_text())
        self.assertEqual(r["loadgen"], {"mode": "local"})
        self.assertEqual(r["url"], "http://127.0.0.1:9301/api/v1/write")
        self.assertFalse(any(e[1] == "ssh" for e in self.read_events()))

    def test_linux_gate_requires_split_only_for_performance_steps(self):
        for step in ("3", "4", "5", "6"):
            with self.subTest(step=step):
                failed = self.run_bench("linux-g2.sh", step, split=False)
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn("performance requires HOURWING_LOADGEN_HOST and HOURWING_BENCH_BIND", failed.stderr)
        result = self.run_bench("linux-g2.sh", "0", "1", "2", split=False, CDB_BENCH_REQUIRE_SPLIT="1")
        self.assertEqual(result.returncode, 0, result.stderr + self.read_log("linux-env.txt"))
        self.assertIn("fixture cargo", (self.results / "linux-correctness.log").read_text())
        self.assertIn("fixture fsync probe", (self.results / "linux-fsync-probe.txt").read_text())
        self.assertFalse(any(e[1] == "ssh" for e in self.read_events()))

    def test_bad_topology_fails_before_server_start(self):
        cases = (
            ({"HOURWING_LOADGEN_HOST": "bench@8.8.8.8"}, "literal RFC1918"),
            ({"HOURWING_BENCH_BIND": "0.0.0.0"}, "literal RFC1918"),
            ({"HOURWING_LOADGEN_HOST": f"bench@{DB_IP}"}, "addresses must differ"),
            ({"FIXTURE_LOCAL_PEER": "1"}, "also assigned on this host"),
            ({"FIXTURE_SAME_BOOT": "1"}, "different Linux machine"),
            ({"FIXTURE_WRONG_SSH": "1"}, "SSH connection addresses do not match"),
            ({"FIXTURE_WRONG_ROUTE": "1"}, "does not use source address"),
            ({"FIXTURE_SSH_FAIL": "1"}, "fixture SSH unavailable"),
        )
        for settings, diagnosis in cases:
            with self.subTest(settings=settings):
                failed = self.run_bench("sink-ceiling.sh", "tiny", "1", **settings)
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn(diagnosis, self.read_log("loadgen-preflight.log"))
        self.assertFalse(any(e[1] in ("loadgen", "local-loadgen", "fake-db") for e in self.read_events()))

    def test_port_settings_cannot_add_a_public_listener(self):
        result = self.run_bench("sink-ceiling.sh", "tiny", "1", SINK_PORT="9301,:9302")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("benchmark listen ports", result.stderr)
        self.assertEqual(self.read_events(), [])

    def test_readonly_content_checks_reject_payload_index_and_manifest_mismatch(self):
        files = ("payloads.bin", "index.bin", "manifest.json")
        for name in files:
            with self.subTest(file=name):
                original = (self.local / name).read_bytes()
                altered = original + b" " if name == "manifest.json" else b"X" + original[1:]
                self.write_readonly(self.remote / name, altered)
                failed = self.run_bench("sink-ceiling.sh", "tiny", "1")
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn("SHA-256", self.read_log("loadgen-preflight.log"))
                self.write_readonly(self.remote / name, original)
        (self.remote / "index.bin").chmod(0o644)
        failed = self.run_bench("sink-ceiling.sh", "tiny", "1")
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("dataset file must be read-only", self.read_log("loadgen-preflight.log"))
        self.assertFalse(any(e[1] in ("loadgen", "local-loadgen", "fake-db") for e in self.read_events()))

    @unittest.skipUnless(sys.platform == "linux", "requires Linux executable inode checks")
    def test_linux_rejects_unexpected_process_image_before_replay(self):
        result = self.run_bench("ingest.sh", "hourwing", "tiny", "1", "1", FIXTURE_DB_INTERPRETER="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"does not run {self.bin / 'fake-db'}", result.stderr)
        self.assertFalse(any(e[1] in ("loadgen", "local-loadgen") for e in self.read_events()))

    def test_remote_verify_failure_keeps_artifacts_and_is_not_aggregated(self):
        result = self.run_bench("medians.py", "ingest", "--systems", "hourwing", "--datasets", "tiny", "--concurrency",
                                "1", "--runs", "1", FIXTURE_CLIENT_FAIL="verify")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("incomplete or inconsistent split comparison", result.stderr)
        self.assertIn("fixture verify failed", self.read_log("verify.log"))
        self.assertIn('"kind": "verify"', self.read_log("verify.json"))
        report, = self.results.glob("medians-ingest-*.json")
        self.assertEqual(json.loads(report.read_text())["groups"], [])
        self.assertFalse(any(e[0] == "db" and e[1] == "local-loadgen" for e in self.read_events()))

    def stage_planned(self, name, series=250_000, rounds=80):
        fixtures = runpy.run_path(str(BENCH / "test-g2-acceptance.py"))
        manifest = fixtures["fixture_manifest"](series, rounds)
        for parent in (self.local.parent, self.remote.parent):
            dataset = parent / name
            dataset.mkdir()
            for filename, body in (("manifest.json", json.dumps(manifest).encode()),
                                   ("payloads.bin", fixtures["PAYLOAD"]), ("index.bin", b"stub index")):
                self.write_readonly(dataset / filename, body)

    def test_g2_driver_rejects_mislabelled_manifest_before_starting_sink(self):
        self.stage_planned("s250k-r80")
        self.stage_planned("s1m-r40")
        result = self.run_bench("linux-g2.sh", "3")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("s1m-r40: manifest active_series=250000", result.stderr)
        self.assertFalse(any(e[1] in ("loadgen", "local-loadgen", "fake-db") for e in self.read_events()))

    def test_formal_ingest_admits_matching_sink_and_rejects_abnormal_stop(self):
        self.stage_planned("s250k-r80")
        formal = {"HOURWING_BENCH_REQUIRE_SPLIT": "1", "FIXTURE_SERIES_COUNT": "250000"}
        missing = self.run_bench("ingest.sh", "hourwing", "s250k-r80", "8", "1", **formal)
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("missing G2 sink evidence", missing.stderr)
        sink = self.run_bench("sink-ceiling.sh", "s250k-r80", "8", **formal)
        self.assertEqual(sink.returncode, 0, sink.stdout + sink.stderr + self.read_log("replay-c8.log"))
        different = self.run_bench("ingest.sh", "hourwing", "s250k-r80", "8", "1", CLIENT_THREADS="2", **formal)
        self.assertNotEqual(different.returncode, 0)
        self.assertIn("sink replay settings differ", different.stderr)
        self.assertFalse(any(e[1] == "fake-db" for e in self.read_events()))
        admitted = self.run_bench("ingest.sh", "hourwing", "s250k-r80", "8", "1", **formal)
        self.assertEqual(admitted.returncode, 0, admitted.stdout + admitted.stderr)
        record = json.loads((self.results / "hourwing-s250k-r80-c8-run1.json").read_text())
        self.assertEqual(record["replay"]["order"], record["sink_evidence"]["order"])
        self.assertEqual(record["replay"]["order"], "shards")
        self.assertEqual(record["summary"]["headroom_samples_per_s"], 10000)
        self.assertEqual(record["summary"]["sink_over_database"], 2)
        self.assertIs(record["summary"]["verify_ok"], True)
        unavailable = self.run_bench("ingest.sh", "hourwing", "s250k-r80", "8", "3", FIXTURE_COUNT_HTTP="503", **formal)
        self.assertNotEqual(unavailable.returncode, 0)
        self.assertIn("reopened database series_count is missing", unavailable.stderr)
        missing_count = json.loads((self.results / "hourwing-s250k-r80-c8-run3.json").read_text())
        self.assertIs(missing_count["summary"]["series_count_checked"], False)
        self.assertIs(missing_count["summary"]["verify_ok"], False)
        bad = self.run_bench("ingest.sh", "hourwing", "s250k-r80", "8", "2", FIXTURE_DB_EXIT="7", **formal)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("first_stop was not graceful", bad.stderr)
        raw = json.loads((self.results / "hourwing-s250k-r80-c8-run2.json").read_text())
        self.assertEqual(raw["first_stop"]["exit_code"], 7)
        self.assertNotIn("restart", raw)

    def test_medians_do_not_mix_local_and_split_input(self):
        result = self.run_bench("medians.py", "rss", "--systems", "cdb,hourwing", "--datasets", "tiny",
                                "--runs", "1", legacy_env=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        report, = self.results.glob("medians-rss-*.json")
        group, = json.loads(report.read_text())["groups"]
        self.assertEqual(group["loadgen"]["mode"], "split")
        self.assertEqual(group["valid_runs"], 1)
        split = self.results / "hourwing-tiny-rss-run1.json"
        old = json.loads(split.read_text())
        self.assertEqual(old["system"], "hourwing")
        old.pop("loadgen")
        local = self.results / "historical-local.json"
        local.write_text(json.dumps(old))
        result = self.run_bench("medians.py", "report", str(local), str(split), split=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        groups = json.loads(result.stdout.splitlines()[-1])
        self.assertEqual({g["loadgen"]["mode"]: g["valid_runs"] for g in groups}, {"local": 1, "split": 1})


if __name__ == "__main__":
    unittest.main()
