#!/usr/bin/env python3
"""Run or verify serial shards of the local G6 v2 release matrix."""
import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

from summarize_g6 import combine


TEST = "g6_three_node_seeded_fault_matrix"
TARGET = "g6_seed_matrix"
FIELDS = ("start", "seeds", "steps", "shard_size")
CARGO_ARGS = ["test", "--release", "--frozen", "--offline", "--locked", "--jobs", "1",
              "-p", "hourwing-cluster", "--test", TARGET, "--no-run", "--message-format=json"]
SHARD = re.compile(r"seeds-(\d+)-(\d+)\.(log|json|result\.json)(\.partial)?")
TOTAL = re.compile(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
                   r"(\d+) measured; \d+ filtered out; finished in .+")


class Invalid(ValueError):
    pass


class FirstRed(Exception):
    pass


def need(ok, message):
    if not ok:
        raise Invalid(message)


def plain(path):
    need(path.is_file() and not path.is_symlink(), f"missing or non-regular {path.name}")
    return path


def read(path):
    with plain(path).open("rb") as stream:
        return json.load(stream)


def digest(path):
    h = hashlib.sha256()
    with plain(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def encoded(obj):
    return (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode()


def publish(path, data):
    # The result is published last. A crash leaves the original log/raw bytes available.
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".writing-", delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.link(tmp, path)  # exclusive publication, even if another writer ignored the lock
        finally:
            tmp.unlink(missing_ok=True)


@contextlib.contextmanager
def locked(directory, *, readonly):
    fd = os.open(directory, os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, (fcntl.LOCK_SH if readonly else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Invalid("directory in use: " + directory.name) from None
        yield fd
    finally:
        os.close(fd)


def git(repo, *args):
    env = {k:v for k,v in os.environ.items() if k not in (
        "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR")}
    env.update(GIT_OPTIONAL_LOCKS="0", GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0")
    proc = subprocess.run(["git", "--no-replace-objects", "-c", "protocol.allow=never", "-c",
                           "core.fsmonitor=false", "-C", str(repo), *args],
                          env=env, capture_output=True)
    need(proc.returncode == 0, "local git could not " + args[0])
    return proc.stdout


def check_clean(repo, commit):
    need(git(repo, "rev-parse", "HEAD").decode().strip() == commit and
         not git(repo, "status", "--porcelain=v1", "--untracked-files=all", "--", "engine"),
         "first build requires the selected commit checked out and a clean engine")


def release_binary(repo, commit, directory, pin, readonly, cargo):
    tree = git(repo, "rev-parse", commit + ":engine").decode().strip()
    binary, record = directory / TARGET, directory / "build.json"
    if not readonly:
        directory.mkdir(parents=True, exist_ok=True)
    with locked(directory, readonly=readonly):
        if record.exists():
            meta = read(record)
            need(meta["commit"] == commit and meta["engine_tree"] == tree, "build commit or engine tree mismatch")
            command = meta["cargo_command"]
            pairs = list(zip(command, command[1:]))
            need(
                isinstance(command, list)
                and command[1:2] == ["test"]
                and "--release" in command
                and "--no-run" in command
                and ("-p", "hourwing-cluster") in pairs
                and ("--test", TARGET) in pairs,
                "build record does not identify the release test",
            )
            value = digest(binary)
            need(value == meta["binary_sha256"] and (pin is None or value == pin), "binary SHA-256 mismatch")
            need(os.access(binary, os.X_OK), "matrix binary is not executable")
            return binary, value
        need(not readonly, "verification requires the original cached binary and build.json")
        need(not any(directory.iterdir()), "partial binary cache; use a fresh --bin-dir")
        check_clean(repo, commit)
        with tempfile.TemporaryDirectory(prefix=".build-", dir=directory) as scratch:
            tmp = Path(scratch)
            target = tmp / "target"
            env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_NET_OFFLINE="true", RUSTUP_AUTO_INSTALL="0",
                       RUSTUP_DIST_SERVER="file:///dev/null", RUSTUP_UPDATE_ROOT="file:///dev/null")
            with (tmp / "messages").open("w+b") as messages:
                proc = subprocess.run([cargo, *CARGO_ARGS], cwd=repo/"engine", env=env, stdout=messages)
                need(proc.returncode == 0, "release build failed")
                messages.seek(0)
                found = []
                for line in messages:
                    if not line.startswith(b"{"):
                        continue
                    row = json.loads(line)
                    artifact = row.get("target", {})
                    if (
                        row.get("reason") == "compiler-artifact"
                        and artifact.get("name") == TARGET
                        and "test" in artifact.get("kind", ())
                        and row.get("profile", {}).get("test") is True
                        and row.get("executable")
                    ):
                        found.append(Path(row["executable"]).resolve())
            need(len(found) == 1 and target in found[0].parents and "release" in found[0].relative_to(target).parts[:-1],
                 "expected one release test executable in the private target")
            staged = tmp / TARGET
            shutil.copy2(plain(found[0]), staged)
            value = digest(staged)
            need(os.access(staged, os.X_OK) and (pin is None or value == pin), "built binary mode or SHA-256 mismatch")
            check_clean(repo, commit)
            os.link(staged, binary)
            publish(record, encoded(dict(commit=commit, engine_tree=tree, binary_sha256=value,
                                         cargo_command=["cargo", *CARGO_ARGS])))
            return binary, value


def harness(log):
    runs, names, statuses, summaries = [], [], [], []
    active = None
    failure_signal = False
    progress_only = True
    h = hashlib.sha256()
    with plain(log).open("rb") as stream:
        for raw in stream:
            h.update(raw)
            line = raw.decode(errors="replace").rstrip("\r\n")
            if line.strip() not in ("", "running 1 test", f"test {TEST} ...") and not re.fullmatch(
                    rf"test {TEST} has been running for over \d+ seconds", line):
                progress_only = False
            if m := re.fullmatch(r"running (\d+) tests?", line):
                runs.append(int(m[1]))
            if m := TOTAL.fullmatch(line):
                summaries.append((m[1], *map(int, m.groups()[1:])))
            if m := re.fullmatch(r"test ([\w:]+) \.\.\. ?(.*)", line):
                names.append(m[1])
                active, line = m[1], m[2]
            if active and line in ("ok", "FAILED", "ignored"):
                statuses.append(line)
                active = None
            if "panicked at" in line or "FAILED" in line or re.match(r"(?:failures:|seed \d+: )", line):
                failure_signal = True
    for state, status, totals in (("green", "ok", (1, 0, 0, 0)), ("red", "FAILED", (0, 1, 0, 0))):
        if runs == [1] and names == [TEST] and statuses == [status] and summaries == [(status, *totals)]:
            return state, failure_signal, h.hexdigest()
    terminal_or_wrong = bool(summaries or statuses or (runs and runs != [1]) or (names and names != [TEST]))
    return "incomplete", failure_signal or terminal_or_wrong or not progress_only, h.hexdigest()


def load_plan(path):
    p = read(path)
    need(isinstance(p, dict) and set(p) == {"commit", "binary_sha256", "profile", *FIELDS} and p["profile"] == "v2",
         "expected a v2 shard plan")
    need(isinstance(p["commit"], str) and re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", p["commit"])
         and isinstance(p["binary_sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", p["binary_sha256"]), "invalid plan pins")
    check_range(p)
    return p


def check_range(p):
    need(all(type(p[k]) is int for k in FIELDS) and p["start"] >= 0 and min(p[k] for k in FIELDS[1:]) > 0
         and p["start"] + p["seeds"] < (1 << 64) and p["steps"] <= sys.maxsize, "invalid or missing seed interval")


def span(plan, start):
    return min(plan["shard_size"], plan["start"] + plan["seeds"] - start)


def paths(directory, start, n):
    stem = f"seeds-{start}-{start+n-1}"
    return tuple(directory/(stem+ext) for ext in (".json", ".log", ".result.json"))


def red_seed(raw, plan, start, n):
    row = read(raw)
    count = row["seeds"]
    errors = [row["invariant_violations"], row["harness_errors"]]
    failures = row["failures"]
    reason = "first-red raw receipt disagrees with the requested interval or failure count"
    need(
        row["gate"] == "M1-G6"
        and row["criterion"] == "G6-3"
        and row["profile"] == plan["profile"]
        and type(row["seed_start"]) is int and row["seed_start"] == start
        and type(row["steps_per_seed"]) is int and row["steps_per_seed"] == plan["steps"]
        and type(count) is int and 1 <= count <= n,
        reason,
    )
    need(
        row["passed"] is False
        and all(type(value) is int and value >= 0 for value in errors)
        and sum(errors) == 1
        and isinstance(failures, list) and len(failures) == 1,
        reason,
    )
    failure = failures[0]
    need(
        type(failure["seed"]) is int and failure["seed"] == start + count - 1
        and isinstance(failure["failure"], str) and failure["failure"].strip(),
        reason,
    )
    return failure["seed"]


def check_binary_readbacks(saved, pin):
    if "binary_sha256_before" in saved or "binary_sha256_after" in saved:
        need(saved.get("binary_sha256_before") == saved.get("binary_sha256_after") == pin,
             "binary SHA-256 changed during execution")


def validate_shard(directory, plan, start):
    n = span(plan, start)
    raw, log, result = paths(directory, start, n)
    saved = read(result)
    state, _, log_sha = harness(log)
    raw_sha = digest(raw)
    need(saved["log_sha256"] == log_sha and saved["receipt_sha256"] == raw_sha, f"{raw.stem}: evidence SHA-256 mismatch")
    check_binary_readbacks(saved, plan["binary_sha256"])
    need(type(saved["exit"]) is int and saved["exact_test_passed"] is (state == "green"), f"{log.name}: execution record mismatch")
    if state == "green" and saved["exit"] == 0:
        combine([raw], plan["profile"], start, n, plan["steps"])
        return None
    need(state == "red" and saved["exit"] == 101, f"{log.name}: the exact matrix test did not produce a verified result")
    seed = red_seed(raw, plan, start, n)
    return dict(seed=seed, shard_start=start, test=TEST, commit=plan["commit"], binary_sha256=plan["binary_sha256"],
                receipt=raw.name, receipt_sha256=raw_sha, log=log.name, log_sha256=log_sha,
                result=result.name, result_sha256=digest(result))


def report_red(directory, red, readonly):
    marker = directory/"first-red.json"
    if marker.exists():
        need(read(marker) == red, "first-red marker disagrees with the original evidence")
    elif not readonly:
        publish(marker, encoded(red))
    raise FirstRed(f"first failing seed {red['seed']}; receipt {red['receipt']}")


def scan(directory, plan, *, readonly, fork=False):
    """Only a contiguous green prefix can be reused. Never skip a later attempt."""
    groups = {}
    reserved = {"plan.json", "summary.json", "SHA256SUMS", "first-red.json"}
    for f in directory.iterdir():
        plain(f)
        if f.name in reserved:
            continue
        m = SHARD.fullmatch(f.name)
        need(m and (not m[4] or (fork and m[3] == "result.json")), f"unfinalized or unrecognized file {f.name}; original preserved")
        start, end = map(int, m.groups()[:2])
        n = span(plan, start)
        kind = m[3] + (m[4] or "")
        need(plan["start"] <= start < plan["start"] + plan["seeds"] and (start-plan["start"]) % plan["shard_size"] == 0
             and end == start+n-1 and f.name == f"seeds-{start}-{end}.{kind}", "unexpected shard boundary")
        groups.setdefault(start, set()).add(kind)
    next_seed = plan["start"]
    for start in sorted(groups):
        need(start == next_seed, "gap before an existing shard; original preserved")
        n = span(plan, start)
        if groups[start] != {"log", "json", "result.json"}:
            need(fork and start == max(groups) and "result.json" not in groups[start], "partial shard; preserve the original")
            raw, log, result = paths(directory, start, n)
            if raw.exists():  # any raw red or invalid receipt blocks retry, even without a result
                combine([raw], plan["profile"], start, n, plan["steps"])
            if log.exists():
                state, failed, _ = harness(log)
                need(not failed and (state != "green" or raw.exists()), "partial log contains a failure or unpaired terminal result")
            if "result.json.partial" in groups[start]:
                hint = read(result.with_suffix(".json.partial"))
                check_binary_readbacks(hint, plan["binary_sha256"])
                need(
                    raw.exists() and log.exists() and state == "green"
                    and type(hint["exit"]) is int and hint["exit"] == 0
                    and hint["exact_test_passed"] is True
                    and hint["receipt_sha256"] == digest(raw)
                    and hint["log_sha256"] == digest(log),
                    "partial result cannot establish a clean interruption",
                )
            break
        red = validate_shard(directory, plan, start)
        if red:
            need(start == max(groups) and not any((directory/f).exists() for f in ("summary.json", "SHA256SUMS")),
                 "evidence exists past a failed seed")
            report_red(directory, red, readonly)
        next_seed += n
    need(not (directory/"first-red.json").exists(), "first-red marker without matching original shard")
    if next_seed < plan["start"]+plan["seeds"]:
        need(not any((directory/f).exists() for f in ("summary.json", "SHA256SUMS")), "incomplete plan has a final summary")
    return next_seed


def launch(binary, directory, repo, plan, start, lock_fd):
    n = span(plan, start)
    raw, log, result = paths(directory, start, n)
    need(not any(f.exists() for f in (raw, log, result)), "existing shard attempt")
    before = digest(binary)
    need(before == plan["binary_sha256"], "binary SHA-256 changed before launch")
    env = {k:v for k,v in os.environ.items() if not k.startswith(("HOURWING_G6_", "RUST_TEST_"))}
    env.update(HOURWING_G6_PROFILE=plan["profile"], HOURWING_G6_SEED_START=str(start), HOURWING_G6_SEEDS=str(n),
               HOURWING_G6_STEPS=str(plan["steps"]), HOURWING_G6_STOP_ON_FAILURE="1", HOURWING_G6_RECEIPT=str(raw))
    with log.open("xb") as stream:
        code = subprocess.run([str(binary), TEST, "--exact", "--nocapture", "--color", "never"], cwd=repo/"engine",
                              env=env, stdout=stream, stderr=subprocess.STDOUT, pass_fds=(lock_fd,)).returncode
    state, _, log_sha = harness(log)
    try:
        after = digest(binary)
    except (OSError, Invalid):
        after = None
    publish(result, encoded(dict(exit=code, exact_test_passed=(state == "green"), log_sha256=log_sha,
                                receipt_sha256=digest(raw) if raw.exists() else None,
                                binary_sha256_before=before, binary_sha256_after=after)))
    red = validate_shard(directory, plan, start)
    if red:
        report_red(directory, red, False)


def finish(directory, plan, *, readonly):
    start, end = plan["start"], plan["start"]+plan["seeds"]
    records = [paths(directory, s, span(plan,s)) for s in range(start, end, plan["shard_size"])]
    raw, _, results = zip(*records)
    combined = combine(raw, plan["profile"], start, plan["seeds"], plan["steps"])
    summary, sums = directory/"summary.json", directory/"SHA256SUMS"
    if summary.exists():
        need(encoded(read(summary)) == encoded(combined), "saved summary differs from verified shards")
    else:
        need(not readonly and not sums.exists(), "missing final summary")
        publish(summary, encoded(combined))
    hashes = "".join(f"{digest(f)}  {f.name}\n" for f in (directory/"plan.json", summary, *raw, *results)).encode()
    if sums.exists():
        need(plain(sums).read_bytes() == hashes, "SHA256SUMS mismatch")
    else:
        need(not readonly, "missing final SHA256SUMS")
        publish(sums, hashes)


def run(opt):
    source = opt.resume_from.resolve() if opt.resume_from else None
    template = opt.plan.resolve() if opt.plan else None
    need(opt.output is not None or template is not None, "specify --output or --plan")
    out = opt.output.resolve() if opt.output else template.parent
    need(not source or (source != out and source not in out.parents and out not in source.parents),
         "--resume-from needs a separate new output")
    if out.exists() and (source or not (out/"plan.json").exists()):
        need(not any(out.iterdir()), "output must be empty before starting or copying a plan")
    inputs = [p for p in (template, source/"plan.json" if source else None, out/"plan.json") if p is not None]
    saved = None
    for p in dict.fromkeys(inputs):
        if p == out/"plan.json" and p != template and not p.exists():
            continue
        current = load_plan(p)
        need(saved is None or saved == current, "plan mismatch")
        saved = current
    need(not opt.verify_only or saved, "verification requires an existing plan")
    ref = opt.ref or (saved or {}).get("commit")
    need(ref and not ref.startswith("-"), "specify a local --ref for a new plan")
    repo = Path(os.fsdecode(git(opt.repo, "rev-parse", "--show-toplevel")).strip())
    commit = git(repo, "rev-parse", "--verify", "--end-of-options", ref+"^{commit}").decode().strip()
    plan = dict(saved or {}, commit=commit, profile="v2")
    for k in FIELDS:
        if getattr(opt,k) is not None:
            plan[k] = getattr(opt,k)
    need(set(FIELDS) <= plan.keys(), "new plan requires --start, --seeds, --steps and --shard-size")
    check_range(plan)
    need(saved is None or saved == plan, "arguments differ from the existing plan")
    pin = opt.binary_sha256 or plan.get("binary_sha256")
    need(pin is None or re.fullmatch(r"[0-9a-f]{64}", pin), "invalid binary SHA-256")
    need(not saved or pin == saved["binary_sha256"], "binary SHA-256 differs from plan")
    build_dir = (opt.bin_dir or out.parent/".g6-bin"/commit).resolve()
    need(out != build_dir and out not in build_dir.parents and build_dir not in out.parents, "separate binary cache and evidence")
    reuse_only = opt.verify_only or source is not None or (out/"plan.json").exists()
    binary, plan["binary_sha256"] = release_binary(repo, commit, build_dir, pin, reuse_only, opt.cargo)
    if not opt.verify_only:
        out.mkdir(parents=True, exist_ok=True)
    with locked(out, readonly=opt.verify_only) as lock_fd:
        manifest = out/"plan.json"
        if source:
            need(not any(out.iterdir()), "--resume-from destination must be empty")
            with locked(source, readonly=True):
                need(load_plan(source/"plan.json") == plan, "source plan changed")
                prefix = scan(source, plan, readonly=True, fork=True)
                if prefix == plan["start"]+plan["seeds"]:
                    finish(source, plan, readonly=True)
                publish(manifest, (source/"plan.json").read_bytes())
                for s in range(plan["start"], prefix, plan["shard_size"]):
                    for f in paths(source,s,span(plan,s)):
                        with plain(f).open("rb") as src, (out/f.name).open("xb") as dst:
                            shutil.copyfileobj(src,dst)
        elif manifest.exists():
            need(load_plan(manifest) == plan, "output plan mismatch")
        else:
            need(not opt.verify_only and not any(out.iterdir()), "new evidence directory must be empty")
            publish(manifest, encoded(plan))
        start = scan(out, plan, readonly=opt.verify_only)
        end = plan["start"]+plan["seeds"]
        launched = 0
        while start < end:
            if opt.verify_only or launched == opt.max_new_shards:
                print(f"Verified prefix [{plan['start']}, {start}); next seed {start}.")
                return 3
            # A still-running child retains the directory lock if the driver is interrupted.
            launch(binary, out, repo, plan, start, lock_fd)
            count = span(plan, start)
            receipt, _, _ = paths(out, start, count)
            print(f"Verified {receipt.name}", flush=True)
            start += count
            launched += 1
        finish(out, plan, readonly=opt.verify_only)
        print(f"Verified {plan['seeds']} seeds x {plan['steps']} steps at {commit}.")
        return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1], help="local product checkout or subdirectory")
    parser.add_argument("--ref", help="local Git ref for a fresh plan; existing plans pin the full commit")
    parser.add_argument("--plan", type=Path, help="take parameters and binary SHA from this plan.json")
    parser.add_argument("--output", type=Path, help="evidence directory (default: supplied plan's directory)")
    for k in FIELDS:
        parser.add_argument("--"+k.replace("_","-"), type=int)
    parser.add_argument("--bin-dir", type=Path, help="directory containing g6_seed_matrix and build.json")
    parser.add_argument("--binary-sha256", help="optional independent SHA-256 pin for the local executable")
    parser.add_argument("--cargo", default="cargo", help="Cargo executable for the first release build")
    parser.add_argument("--verify-only", action="store_true", help="read existing evidence without launching anything")
    parser.add_argument("--resume-from", type=Path, help="copy the verified green prefix to a fresh --output before continuing")
    parser.add_argument("--max-new-shards", type=int, help="yield after this many new shards; exit 3 if more remain")
    opt = parser.parse_args(argv)
    if opt.max_new_shards is not None and opt.max_new_shards < 1:
        parser.error("--max-new-shards must be positive")
    if opt.verify_only and (opt.resume_from or opt.max_new_shards):
        parser.error("--verify-only cannot launch or copy shards")
    try:
        return run(opt)
    except FirstRed as exc:
        print(exc, file=sys.stderr)
        return 1
    except (Invalid, OSError, ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
        print(f"Stopped: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
