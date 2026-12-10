"""Shared byte checks, exact assertion locations and bounded local Cargo transport."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import selectors
import signal
import subprocess
import tempfile
import time

JSON_LIMIT = 12288
MAX_LINE = 65536

class Invalid(Exception):
    """All messages are locally constructed and safe to include in a receipt."""


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def map_hash(items):
    return sha(json.dumps(items, sort_keys=True, separators=(",", ":")).encode())


def atomic(path, data):
    # Replace the private inode; never follow a link or mutate a copy-on-write/hard-linked source in place.
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        name = Path(out.name)
        try:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            name.unlink()
            raise
    try:
        os.replace(name, path)
    finally:
        name.unlink(missing_ok=True)


def write_json(path, data, limit=JSON_LIMIT):
    raw = (json.dumps(data, ensure_ascii=True, sort_keys=True, indent=2) + "\n").encode()
    require(len(raw) <= limit, "receipt exceeds size limit")
    atomic(path, raw)


def regular(path):
    require(path.is_file() and not path.is_symlink() and path.resolve() == path, "expected plain file")
    return path.read_bytes()


def file_map(base):
    result = {}
    for path in base.rglob("*"):
        require(not path.is_symlink() and path.name != ".git", "link or Git metadata in source tree")
        if path.is_dir():
            continue
        result[path.relative_to(base).as_posix()] = sha(regular(path))
    return result


def verify_tree(base, expected):
    require(file_map(base) == expected, "source tree or test expectations drifted")


def cargo_argv(cargo, target, suite, release, exact=None, nocapture=False):
    cmd = [str(cargo), "test", "--frozen", "--offline", "--locked", "--jobs", "1",
           "--no-fail-fast", "--color", "never", "--message-format=json", "--target-dir", str(target)]
    if release:
        cmd.append("--release")
    cmd.extend(["-p", "hourwing-cluster", "--test", suite])
    if exact is not None:
        cmd.append(exact)
    cmd.append("--")
    if exact is not None:
        cmd.append("--exact")
    if nocapture:
        cmd.append("--nocapture")
    cmd.extend(["--test-threads=1", "--color", "never"])
    return cmd


def collect(cmd, cwd, env, timeout, t):
    before = time.monotonic()
    cutoff = before + timeout
    proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
    timed_out = False
    try:
        with selectors.DefaultSelector() as wait:
            wait.register(proc.stdout, selectors.EVENT_READ)
            buf, overlong = b"", False
            while True:
                left = cutoff - time.monotonic()
                if left <= 0 or not wait.select(left):
                    timed_out = True
                    break
                chunk = os.read(proc.stdout.fileno(), 32768)
                if not chunk:
                    if not overlong and buf:
                        t.consume(buf)
                    break
                t.digest.update(chunk)
                t.size += len(chunk)
                for segment in chunk.splitlines(keepends=True):
                    buf = (buf + segment)[:MAX_LINE + 1] if not overlong else b""
                    overlong |= len(buf) > MAX_LINE
                    if segment.endswith(b"\n"):
                        if not overlong:
                            t.consume(buf)
                        buf, overlong = b"", False
        if not timed_out:
            try:
                proc.wait(max(0, cutoff - time.monotonic()))
            except subprocess.TimeoutExpired:
                timed_out = True
    finally:
        if proc.poll() is None or timed_out:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()
        proc.stdout.close()
    return proc.returncode, timed_out, round(time.monotonic() - before, 3)
