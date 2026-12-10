"""Materialize the single resolved local Git commit into a new, private, Git-free tree."""
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import tarfile

from kit_common import file_map, map_hash, require, sha, write_json

PATHS = ("engine/Cargo.toml", "engine/Cargo.lock", "engine/rust-toolchain.toml", "engine/crates")


def git(repo, *args, out=None):
    env = os.environ.copy()
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        env.pop(key, None)
    env.update(GIT_ALLOW_PROTOCOL="", GIT_NO_LAZY_FETCH="1", GIT_CONFIG_NOSYSTEM="1",
               GIT_CONFIG_GLOBAL=os.devnull, GIT_ATTR_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0")
    cmd = ["git", "--no-replace-objects", "--no-optional-locks", "-c", "protocol.allow=never",
           "-C", str(repo), *args]
    proc = subprocess.run(cmd, env=env, stdin=subprocess.DEVNULL, stdout=out or subprocess.PIPE,
                          stderr=subprocess.DEVNULL)
    require(proc.returncode == 0, "local Git operation failed: " + args[0])
    return proc.stdout


def protect_git_inputs(repo, work, outputs):
    # Paths may live on any volume or in a caller-chosen untracked scratch directory.
    metadata = Path(os.fsdecode(git(repo, "rev-parse", "--absolute-git-dir")).strip()).resolve()
    for path in (work, *outputs):
        require(path != metadata and metadata not in path.parents and ".git" not in path.parts, "output overlaps Git metadata")
    if git(repo, "rev-parse", "--is-bare-repository").strip() == b"true":
        return
    top = Path(os.fsdecode(git(repo, "rev-parse", "--show-toplevel")).strip()).resolve()
    require(work != top, "use a separate working directory for temporary sources")
    for path in (*outputs, work / ".p0b-run.lock"):
        require(path != top and path not in top.parents, "output would contain the product repository")
        if top in path.parents:
            rel = path.relative_to(top).as_posix()
            require(not git(top, "ls-files", "-z", "--", ":(literal)" + rel), "output overlaps tracked product files")


def archive_candidate(repo, ref, folder):
    require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./-]*", ref) and ".." not in ref, "invalid local ref")
    resolved = "refs/heads/main" if ref == "main" else ref
    commit = git(repo, "rev-parse", "--verify", "--end-of-options", resolved + "^{commit}").decode().strip()
    require(re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", commit), "invalid commit id")
    entries = git(repo, "ls-tree", "-rz", "--full-tree", commit, "--", *PATHS)
    blobs = {}
    for entry in entries.rstrip(b"\0").split(b"\0"):
        meta, rawname = entry.split(b"\t", 1)
        mode, kind, oid = meta.decode().split()
        name = rawname.decode()
        rel = PurePosixPath(name)
        require(kind == "blob" and mode in {"100644", "100755"}, "non-regular entry in committed Rust workspace")
        require(name in PATHS[:3] or name.startswith("engine/crates/"), "unexpected archive path")
        require(not rel.is_absolute() and ".." not in rel.parts and ".git" not in rel.parts and name == rel.as_posix(),
                "noncanonical archive path")
        blobs[name] = oid
    require(set(PATHS[:3]) <= blobs.keys(), "commit lacks Rust workspace")
    folder.mkdir()
    tar = folder / "candidate.tar"
    with tar.open("xb") as f:
        git(repo, "archive", "--format=tar", commit, "--", *PATHS, out=f)
    with tar.open("rb") as f:
        digest = hashlib.sha256()
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    tree = folder / "source"
    tree.mkdir()
    files = {}
    with tarfile.open(tar, "r:") as archive:
        for member in archive:
            if member.isdir():
                continue
            name = member.name
            require(member.isfile() and name in blobs and name not in files, "unexpected archive member")
            with archive.extractfile(member) as f:
                raw = f.read()
            algorithm = "sha1" if len(commit) == 40 else "sha256"
            oid = hashlib.new(algorithm, b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
            require(oid == blobs[name], "archive differs from committed Git blob")
            dst = tree / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            with dst.open("xb") as f:
                f.write(raw)
            dst.chmod(0o755 if member.mode & 0o111 else 0o644)
            files[name] = sha(raw)
    require(files.keys() == blobs.keys() and file_map(tree) == files, "incomplete or altered archive")
    manifest = dict(source_kind="git archive", ref=resolved, head=commit, archive_sha256=digest.hexdigest(),
                    archive_bytes=tar.stat().st_size, tree_sha256=map_hash(files), files=files)
    write_json(folder / "manifest.json", manifest, limit=1 << 20)
    return tree, manifest
