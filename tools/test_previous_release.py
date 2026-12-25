#!/usr/bin/env python3
"""Unit tests for tools/previous-release.sh (fail-closed gh query, empty list, prior selection)."""

import hashlib
import os
from pathlib import Path
import stat
import subprocess
import tarfile
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("previous-release.sh")


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class PreviousReleaseTest(unittest.TestCase):
    def _env_with_stub_gh(self, bin_dir: Path, gh_script: str) -> dict[str, str]:
        _write_exec(bin_dir / "gh", gh_script)
        # Ensure sha256sum exists on macOS where only shasum may be installed.
        _write_exec(
            bin_dir / "sha256sum",
            "#!/bin/sh\nif command -v /usr/bin/sha256sum >/dev/null 2>&1; then exec /usr/bin/sha256sum \"$@\"; else exec shasum -a 256 \"$@\"; fi\n",
        )
        env = dict(os.environ)
        env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
        return env

    def test_gh_failure_exits_nonzero_and_never_falls_back_to_empty(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "bin").mkdir()
            env = self._env_with_stub_gh(root / "bin", "#!/bin/sh\necho 'gh: auth failed' >&2\nexit 1\n")
            proc = subprocess.run(
                ["sh", str(SCRIPT), "v0.1.0", str(root / "out")],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertEqual(proc.stdout.strip(), "")

    def test_confirmed_empty_release_list_exits_zero_with_empty_stdout(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "bin").mkdir()
            env = self._env_with_stub_gh(root / "bin", "#!/bin/sh\nexit 0\n")
            proc = subprocess.run(
                ["sh", str(SCRIPT), "v0.1.0", str(root / "out")],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), "")
            self.assertIn("confirmed no published release precedes v0.1.0", proc.stderr)

    def test_selects_and_verifies_previous_release(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "bin").mkdir()
            fixtures = root / "fixtures"
            fixtures.mkdir()
            stage = fixtures / "hourwing-v0.1.0-x86_64-unknown-linux-gnu"
            stage.mkdir()
            (stage / "hourwing").write_text("#!/bin/sh\necho v0.1.0\n")
            tar_path = fixtures / "hourwing-v0.1.0-x86_64-unknown-linux-gnu.tar.gz"
            with tarfile.open(tar_path, "w:gz") as tf:
                tf.add(stage, arcname=stage.name)
            digest = hashlib.sha256(tar_path.read_bytes()).hexdigest()
            (fixtures / "SHA256SUMS").write_text(f"{digest}  {tar_path.name}\n")

            gh_body = f"""#!/bin/sh
if [ "$1" = "release" ] && [ "$2" = "list" ]; then
  printf 'v0.1.0\\nv0.2.0\\nnot-a-tag\\n'
  exit 0
fi
if [ "$1" = "release" ] && [ "$2" = "download" ]; then
  tag="$3"
  if [ "$tag" != "v0.1.0" ]; then
    echo "unexpected tag $tag" >&2
    exit 1
  fi
  shift 3
  dir=""
  while [ $# -gt 0 ]; do
    if [ "$1" = "--dir" ]; then dir="$2"; shift 2; else shift; fi
  done
  cp "{tar_path}" "$dir/"
  cp "{fixtures / 'SHA256SUMS'}" "$dir/"
  exit 0
fi
exit 1
"""
            env = self._env_with_stub_gh(root / "bin", gh_body)
            out_dir = root / "out"
            proc = subprocess.run(
                ["sh", str(SCRIPT), "v0.2.0", str(out_dir)],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            expected = out_dir / "hourwing-v0.1.0-x86_64-unknown-linux-gnu" / "hourwing"
            self.assertEqual(Path(proc.stdout.strip()), expected)
            self.assertTrue(expected.is_file())


if __name__ == "__main__":
    unittest.main()
