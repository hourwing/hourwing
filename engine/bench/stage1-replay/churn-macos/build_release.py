#!/usr/bin/env python3
"""Build the pinned Darwin arm64 Hourwing release from local Git objects."""
import argparse
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time

from matrix import HERE, accepted_inputs, file_hash, output_path, pilot, timing_lock

SOURCE = ("engine/Cargo.toml", "engine/Cargo.lock", "engine/crates", "engine/rust-toolchain.toml")
SIGNED_CANDIDATES = {
    "66eafd72d42401c375d70c5154710c8bf8b3efb8": "d66ec84289c50c889e3cf7aac9e51e62430adb5c",
}
TAR_BLOCK_SIZE = 512


def command(name):
    executable = shutil.which(name)
    pilot.require(executable, f"missing local executable: {name}")
    # Keep the rustup proxy's basename, including when it is a symlink.
    return os.path.abspath(executable)


def write_frozen_archive(repo, archive, pins):
    git = ["git", "-C", str(repo)]
    candidate = pins["candidate"]
    revision = candidate
    signed = SIGNED_CANDIDATES.get(candidate)
    if signed and subprocess.run([*git, "cat-file", "-e", f"{candidate}^{{commit}}"],
                                 stderr=subprocess.DEVNULL).returncode != 0:
        revision = signed

    with archive.open("x+b") as stream:
        subprocess.run([*git, "archive", "--format=tar", revision, *SOURCE], stdout=stream, check=True)
        if revision != candidate:
            # Signing preserved the tree and committer time. Restore the frozen ID in Git's
            # first PAX record. The full hash below verifies every byte before extraction.
            stream.seek(0)
            header = stream.read(TAR_BLOCK_SIZE)
            pax = stream.read(TAR_BLOCK_SIZE)
            signed_comment = f"52 comment={revision}\n".encode("ascii")
            pilot.require(header[:100].rstrip(b"\0") == b"pax_global_header"
                          and header[156:157] == b"g"
                          and pax == signed_comment.ljust(TAR_BLOCK_SIZE, b"\0"),
                          "unexpected Git archive PAX comment")
            stream.seek(TAR_BLOCK_SIZE)
            stream.write(f"52 comment={candidate}\n".encode("ascii"))

    source_sha = file_hash(archive)
    pilot.require(source_sha == pins["source_tar_sha256"], "frozen Git archive fingerprint differs")
    return source_sha


def build(args):
    pins = accepted_inputs()
    root = output_path(args.out)
    repo = args.repo.resolve(strict=True)
    cargo, rustc = command(args.cargo), command(args.rustc)
    root.mkdir(mode=0o700)
    archive = root / "source.tar"
    source_sha = write_frozen_archive(repo, archive, pins)
    subprocess.run(["tar", "-xf", str(archive), "-C", str(root)], check=True)
    engine = root / "engine"
    lock_sha = file_hash(engine / "Cargo.lock")
    pilot.require(lock_sha == pins["cargo_lock_sha256"], "frozen Cargo.lock fingerprint differs")
    env = {**os.environ, "RUSTC": rustc, "RUSTUP_AUTO_INSTALL": "0", "CARGO_NET_OFFLINE": "true",
           "CARGO_TARGET_DIR": str(root / "target")}
    cargo_version = subprocess.check_output([cargo, "--version"], cwd=engine, env=env, text=True)
    rustc_version = subprocess.check_output([rustc, "-vV"], cwd=engine, env=env, text=True)
    pilot.require(cargo_version.split()[:2] == ["cargo", "1.88.0"]
                  and "release: 1.88.0" in rustc_version.splitlines()
                  and "host: aarch64-apple-darwin" in rustc_version.splitlines(),
                  "expected local Rust/Cargo 1.88.0 for aarch64-apple-darwin")
    argv = [cargo, "build", "--release", "--offline", "--locked", "-j", "2", "-p", "hourwing", "--bin", "hourwing"]
    log = root / "build.log"
    start = time.monotonic()
    with log.open("x") as stream:
        result = subprocess.run(argv, cwd=engine, env=env, stdout=stream, stderr=subprocess.STDOUT)
    elapsed = time.monotonic() - start
    pilot.require(result.returncode == 0, f"Cargo exited {result.returncode}; see {log}")
    binary = root / "target/release/hourwing"
    binary_type = subprocess.check_output(["file", "-b", str(binary)], text=True).strip()
    pilot.require(binary_type == "Mach-O 64-bit executable arm64", f"unexpected binary: {binary_type}")
    receipt = root / "build.json"
    pilot.write(receipt, {"candidate": pins["candidate"], "profile": "release", "offline_locked": True,
                          "argv": argv, "rustc": rustc_version, "cargo": cargo_version.strip(),
                          "source_tar_sha256": source_sha, "lock_sha256": lock_sha,
                          "binary": str(binary.relative_to(root)), "binary_sha256": file_hash(binary),
                          "elapsed_s": elapsed, "build_log_sha256": file_hash(log)})
    print(receipt)


def main():
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise SystemExit("native Apple Silicon Mac required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=HERE.parents[3])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--lock-file", type=Path, required=True)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--rustc", default="rustc")
    args = parser.parse_args()
    os.umask(0o077)
    with timing_lock(args.lock_file):
        build(args)


if __name__ == "__main__":
    main()
