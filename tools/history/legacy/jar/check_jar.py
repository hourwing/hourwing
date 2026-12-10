"""Replay the historical workflow's checksum gate on an explicitly supplied local JAR."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


REF = "045ccb8ed823851348a8cdace54ed8f3f4825e8a"
WORKFLOW = ".github/workflows/check.yml"
WORKFLOW_SHA = "9fd59d5d703dfa588c8a22570789e83d39108d3c1822aaa5b96a99dfc4df9752"
PARENT_RECEIPT = "1bdc9bb5680e7b5496db1fcb5a6127b3228dd25573f8f80a4de597e71f7f339c"
TARGET = ".cache/tla2tools.jar"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def workflow_pin(repo):
    env = {**os.environ, "GIT_ALLOW_PROTOCOL": "", "GIT_NO_LAZY_FETCH": "1",
           "GIT_TERMINAL_PROMPT": "0", "GIT_OPTIONAL_LOCKS": "0"}
    result = subprocess.run(["git", "--no-optional-locks", "-C", str(repo), "cat-file", "blob",
                             REF + ":" + WORKFLOW], capture_output=True, env=env)
    require(result.returncode == 0 and sha(result.stdout) == WORKFLOW_SHA, "pinned workflow differs")
    lines = result.stdout.decode().splitlines()
    start, = [i for i, line in enumerate(lines) if line.strip() == "- name: Fetch tla2tools.jar"]
    expression = re.compile(r"echo '([a-f0-9]{64})  \.cache/tla2tools\.jar' \| sha256sum -c -")
    matches = []
    for i in range(start + 1, len(lines)):
        if lines[i].lstrip().startswith("- name:"):
            break
        match = expression.fullmatch(lines[i].strip())
        if match:
            matches.append((i + 1, match[1]))
    require(len(matches) == 1, "expected one JAR checksum in the fetch step")
    return matches[0]


def check_phase(root, expected, command):
    raw = (root / TARGET).read_bytes()
    digest = sha(raw)
    run = subprocess.run(command, cwd=root, input=f"{expected}  {TARGET}\n".encode(),
                         capture_output=True, env={**os.environ, "LC_ALL": "C"})
    verdict = "OK" if digest == expected else "FAILED"
    require(run.returncode == int(digest != expected)
            and run.stdout.strip() == f"{TARGET}: {verdict}".encode(), "unexpected checksum verdict")
    return {"assertion": "jar_sha256_equals_workflow_pin", "actual_sha256": digest, "expected_sha256": expected,
            "bytes": len(raw), "exit": run.returncode, "verdict": verdict}


def flip_one_bit(path, offset):
    with path.open("r+b") as stream:
        stream.seek(offset)
        value = stream.read(1)
        require(len(value) == 1, "copy has no byte at the selected position")
        stream.seek(offset)
        stream.write(bytes([value[0] ^ 1]))


def replay(repo, jar, work_dir):
    line, expected = workflow_pin(repo)
    original = jar.read_bytes()
    input_digest = sha(original)
    require(input_digest == expected, "specified JAR bytes differ from workflow pin")
    if shutil.which("sha256sum"):
        command = ["sha256sum", "-c", "-"]
    else:
        require(shutil.which("shasum"), "sha256sum or shasum is required")
        command = ["shasum", "-a", "256", "-c", "-"]
    with tempfile.TemporaryDirectory(dir=work_dir, prefix=".ci-input-") as temp:
        root = Path(temp)
        copy = root / TARGET
        copy.parent.mkdir()
        copy.write_bytes(original)
        clean = check_phase(root, expected, command)
        offset = len(original) // 2
        flip_one_bit(copy, offset)
        changed = copy.read_bytes()
        require(len(original) == len(changed), "negative copy length differs")
        differences = [(i, a ^ b) for i, (a, b) in enumerate(zip(original, changed)) if a != b]
        require(differences == [(offset, 1)], "negative copy must differ by exactly one bit")
        negative = check_phase(root, expected, command)
        flip_one_bit(copy, offset)
        restored = check_phase(root, expected, command)
        require(copy.read_bytes() == original == jar.read_bytes(), "restored copy or original input differs")
        require(clean == restored and clean["exit"] == 0 and negative["exit"] == 1,
                "clean, negative or restored phase did not reach its expected result")
    return {"id": "ci-input", "ledger_row": 182, "property": "workflow_jar_bytes",
            "original_ci_receipt_sha256": PARENT_RECEIPT, "script_sha256": sha(Path(__file__).read_bytes()),
            "workflow": {"ref": REF, "path": WORKFLOW, "sha256": WORKFLOW_SHA, "line": line, "pin": expected},
            "source_bytes": len(original), "source_sha256": input_digest, "checker": command,
            "negative_control": {"byte_offset_zero_based": offset, "xor_mask": 1,
                                 "different_bytes": len(differences), "different_bits": differences[0][1].bit_count()},
            "phases": {"clean": clean, "negative": negative, "restored": restored},
            "restored_copy_equals_source_bytes": True, "original_unchanged": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True, help="directory for the short-lived copy")
    args = parser.parse_args()
    try:
        record = replay(args.repo, args.jar, args.work_dir.resolve())
    except (ValueError, OSError) as exc:
        print(type(exc).__name__ + ": " + (str(exc) if isinstance(exc, ValueError) else "local input I/O"), file=sys.stderr)
        raise SystemExit(1)
    print(json.dumps(record, indent=2, sort_keys=True))
