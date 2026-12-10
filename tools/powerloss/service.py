# SPDX-License-Identifier: Apache-2.0
"""Single-node HTTP workload, independent ACK ledger and cold-export oracle."""
from contextlib import contextmanager
import http.client
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bench/scale-oracle"))
import reconcile as oracle


@contextmanager
def service(binary, root, log_path):
    # The server echoes its input address, even for port zero. Select a free port,
    # then wait for THIS child's post-bind message before opening any connection.
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        address = reservation.getsockname()
    listen = f"{address[0]}:{address[1]}"
    argv = [str(binary), "--data-dir", str(root / "store"), "--listen", listen, "--threads", "1"]
    with log_path.open("xb") as log:
        started_ns = time.monotonic_ns()
        proc = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            # Older candidates print the original binary name on this exact line.
            banners = {f"{name}: listening on {listen}\n".encode()
                       for name in ("hourwing", "cardinaldb")}
            with log_path.open("rb") as reader:
                while banners.isdisjoint(reader.read(65536).splitlines(keepends=True)):
                    if proc.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError(f"server startup failed; see {log_path}")
                    reader.seek(0)
                    time.sleep(.02)
            yield address
        finally:
            proc.kill()
            status = proc.wait(timeout=10)
            oracle.save(log_path.with_suffix(".json"), oracle.line({
                "pid": proc.pid, "argv": argv, "exit_status": status,
                "started_ns": started_ns, "exited_ns": time.monotonic_ns(),
            }))
            if status != -signal.SIGKILL and sys.exc_info()[0] is None:
                raise RuntimeError(f"server exited before SIGKILL; see {log_path}")


class Campaign:
    def __init__(self, args):
        self.captures = {}
        self.binary = args.binary
        self.out = args.ledger_dir
        self.rows, self.plan, self.wire = oracle.make_plan(args.fixture, oracle.ROOT)
        oracle.save(self.out / "requests.snappy", self.wire)
        oracle.save(self.out / "plan.json", oracle.line({
            "fixture": args.fixture, "input_sha256": oracle.TRACE_SHA[args.fixture],
            "manifest_sha256": oracle.MANIFEST_SHA, "export": oracle.EXPORT,
            "write": oracle.WRITE, "batches": self.plan[:args.batches + 1],
        }))

    def capture(self, root, count, name, mark=lambda _: None):
        folder = self.out / name
        folder.mkdir()
        oracle.sync_dir(self.out)
        ledger_path = folder / "acks.ndjson"
        with service(self.binary, root, folder / "writer.log") as address:
            if oracle.request(address, "GET", oracle.EXPORT, None, oracle.MAX_BYTES) != (200, b""):
                raise ValueError("dedicated store must export an empty fixture window")
            with ledger_path.open("xb") as ledger:
                oracle.sync_dir(folder)
                for batch in self.plan[:count + 1]:
                    i = batch["batch"]
                    offset = batch["byte_offset"]
                    body = self.wire[offset:offset + batch["bytes"]]
                    ledger.write(oracle.line(oracle.event(batch, "prepared")))
                    oracle.sync(ledger)
                    mark(f"begin-{i}")
                    if i == count + 1:
                        # Submit once and close without reading an HTTP response.
                        conn = http.client.HTTPConnection(*address, timeout=oracle.TIMEOUT)
                        try:
                            conn.request("POST", oracle.WRITE, body, oracle.WRITE_HEADERS)
                        finally:
                            conn.close()
                        break
                    if oracle.request(address, "POST", oracle.WRITE, body, 4096) != (204, b""):
                        raise ValueError(f"batch {i}: expected empty HTTP 204")
                    mark(f"reply-{i}")
                    ledger.write(oracle.line(oracle.event(batch, "acked")))
                    oracle.sync(ledger)
                    mark(f"ack-{i}")
        self.ledger_digest(ledger_path, count)
        self.captures[name] = count
        return count

    def ledger_digest(self, path, count):
        # Re-open the independent ledger. A torn line, missing/reordered ACK or
        # receipt for other bytes invalidates the capture, even at a zero-ACK cut.
        expected = [oracle.event(batch, kind) for batch in self.plan[:count]
                    for kind in ("prepared", "acked")]
        expected.append(oracle.event(self.plan[count], "prepared"))
        with path.open("rb") as ledger:
            raw = ledger.read(32769)
        if raw != b"".join(map(oracle.line, expected)):
            raise ValueError("invalid external ACK ledger")
        return oracle.digest(raw)

    def check(self, root, point, name, capture="capture"):
        count = self.captures.get(capture)
        if count is None or point["ack_count"] > count or point["issued"] > count + 1:
            raise ValueError("cut has no matching completed capture")
        ledger = self.out / capture / "acks.ndjson"
        folder = self.out / name
        folder.mkdir()
        with service(self.binary, root, folder / "cold.log") as address:
            status, raw = oracle.request(address, "GET", oracle.EXPORT, None, oracle.MAX_BYTES)
        ledger_sha = self.ledger_digest(ledger, count)
        oracle.save(folder / "export.body", raw)
        if status != 200:
            raise ValueError(f"cold export returned HTTP {status}")
        actual = oracle.normalize(raw)
        ack, issued = point["ack_count"], point["issued"]
        diff = reconcile_cut(self.rows, actual, ack, issued)
        return {"point": point, "passed": not any(diff.values()), **diff,
                "ledger": str(ledger.relative_to(self.out)), "ledger_sha256": ledger_sha,
                "writer_process": capture + "/writer.json", "reader_process": name + "/cold.json",
                "export": name + "/export.body", "http_status": status,
                "raw_sha256": oracle.digest(raw), "observed_samples": len(actual)}


def reconcile_cut(rows, actual, ack, issued):
    if not 0 <= ack <= issued <= ack + 1 or issued * oracle.PER_TICK > len(rows):
        raise ValueError("invalid cut prefix")
    required = rows[:ack * oracle.PER_TICK]
    possible = rows[:issued * oracle.PER_TICK]
    # Missing applies only to ACKed rows. Extras, wrong bits and duplicates
    # apply to every observation, including a possibly recovered in-flight write.
    diff = oracle.compare(possible, actual)
    diff["missing"] = oracle.compare(required, actual)["missing"]
    return diff
