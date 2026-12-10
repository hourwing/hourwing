"""Materialize a local engine candidate without checking out or writing a repository."""
import hashlib
import os
import shutil
import stat
import subprocess
import tarfile
import tempfile
from pathlib import Path


def checkout_parent(path):
    # Follow Git's discovery boundary when a private scratch is below an unrelated checkout.
    ceilings = {Path(p).resolve() for p in os.environ.get("GIT_CEILING_DIRECTORIES", "").split(os.pathsep) if p}
    for parent in (path, *path.parents):
        if os.path.lexists(parent / ".git"):
            return True
        if parent in ceilings:
            break
    return False


def temp_parent():
    parent = Path(tempfile.gettempdir()).resolve()
    if checkout_parent(parent):
        parent = Path("/tmp").resolve()
    if checkout_parent(parent):
        raise ValueError("select a TMPDIR outside Git checkouts")
    return parent


def git(repo, *args, **kwargs):
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0", GIT_NO_LAZY_FETCH="1",
               GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0")
    kwargs.setdefault("check", True)
    return subprocess.run(["git", "-C", str(repo), *args], env=env, **kwargs)


def git_paths(data):
    return {Path(os.fsdecode(name)) for name in data.split(b"\0") if name}


def copy_source(base, root):
    selected = None
    visible = set()
    if checkout_parent(base):
        selected = git_paths(git(base, "ls-files", "--cached", "--others", "--exclude-standard",
                                 "-z", "--", ".", stdout=subprocess.PIPE).stdout)
        # An ignored directory can still contain tracked files.
        visible = selected | {parent for path in selected for parent in path.parents}

    def fail(error):
        raise error

    root.mkdir()
    for directory, dirs, files, fd in os.fwalk(base, onerror=fail, follow_symlinks=False):
        relative = Path(directory).relative_to(base)
        names = [name for name in dirs + files if name not in ("target", ".git")]
        modes = {name: os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode for name in names}
        ignored = set()
        if selected is not None:
            # Git omits both ignored directories and untracked FIFOs/sockets from ls-files.
            # Prune ignored entries, but reject visible special files even in a new directory.
            unknown = [relative / n for n in names
                       if not stat.S_ISREG(modes[n]) and relative / n not in visible]
            if unknown:
                result = git(base, "check-ignore", "--no-index", "--stdin", "-z",
                             input=b"".join(os.fsencode(p) + b"\0" for p in unknown),
                             stdout=subprocess.PIPE, check=False)
                if result.returncode not in (0, 1):
                    result.check_returncode()
                ignored = git_paths(result.stdout)
        dirs.clear()
        for name, mode in modes.items():
            path = relative / name
            if path in ignored:
                continue
            if stat.S_ISDIR(mode):
                if selected is not None and path in selected and os.path.lexists(base / path / ".git"):
                    raise ValueError(f"nested Git worktree in candidate: {path}")
                dirs.append(name)
                if selected is None:
                    (root / path).mkdir()
                continue
            if not stat.S_ISREG(mode):
                raise ValueError(f"linked or special candidate entry: {path}")
            if selected is not None and path not in selected:
                continue
            dest = root / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(name, flags, dir_fd=fd), "rb") as src:
                actual = os.fstat(src.fileno()).st_mode
                if not stat.S_ISREG(actual):
                    raise ValueError(f"candidate entry changed type: {path}")
                with dest.open("xb") as out:
                    shutil.copyfileobj(src, out)
                dest.chmod(0o755 if actual & 0o111 else 0o644)


def materialize(work, repo, ref, source=None):
    root = work / "engine"
    if checkout_parent(work.resolve()):
        raise ValueError("temporary directory belongs to a Git checkout")
    if any(work.iterdir()):
        raise ValueError("candidate snapshot requires a fresh temporary directory")
    commit = None
    if source is None:
        repo = Path(git(repo, "rev-parse", "--show-toplevel", stdout=subprocess.PIPE,
                        text=True).stdout.strip())
        if work.resolve().is_relative_to(repo.resolve()):
            raise ValueError("candidate repository contains temporary directory")
        ref = ref or "HEAD"
        commit = git(repo, "rev-parse", "--verify", "--end-of-options", ref + "^{commit}",
                     stdout=subprocess.PIPE, text=True).stdout.strip()
        with tempfile.TemporaryFile(dir=work) as archive:
            git(repo, "archive", "--format=tar", commit, "--", "engine", stdout=archive)
            archive.seek(0)
            with tarfile.open(fileobj=archive, mode="r:") as contents:
                for member in contents:
                    path = Path(member.name)
                    if path.is_absolute() or path.parts[:1] != ("engine",) or ".." in path.parts or ".git" in path.parts:
                        raise ValueError("unexpected archive path")
                    if "target" in path.parts:
                        continue
                    dest = work / path
                    if member.isdir():
                        dest.mkdir(parents=True, exist_ok=True)
                    elif member.isfile():
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        with contents.extractfile(member) as inp, dest.open("xb") as out:
                            shutil.copyfileobj(inp, out)
                        dest.chmod(0o755 if member.mode & 0o111 else 0o644)
                    else:
                        raise ValueError("candidate contains linked or special archive entry")
    else:
        if Path(source).is_symlink():
            raise ValueError("source directory is a link")
        base = Path(source).resolve()
        if (base / "engine").is_symlink():
            raise ValueError("engine directory is a link")
        if (base / "engine/Cargo.toml").is_file():
            base = base / "engine"
        if not (base / "Cargo.lock").is_file():
            raise ValueError("expected engine workspace with Cargo.lock")
        if work.resolve().is_relative_to(base.resolve()):
            raise ValueError("candidate contains temporary directory")
        copy_source(base, root)
    for p in root.rglob("*"):
        if p.name == ".git" or p.is_symlink() or (not p.is_dir() and not p.is_file()):
            raise ValueError("expected plain source copy without Git metadata or links")
    if not (root / "Cargo.lock").is_file():
        raise ValueError("candidate has no engine/Cargo.lock")
    return root, commit


def fingerprint(root):
    digest = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file():
            digest.update(os.fsencode(p.relative_to(root)) + b"\0")
            digest.update(b"x" if p.stat().st_mode & 0o111 else b"-")
            digest.update(hashlib.sha256(p.read_bytes()).digest())
    return digest.hexdigest()
