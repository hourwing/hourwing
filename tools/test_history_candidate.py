"""Verify the input seen by a history replay of an edited Git worktree."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().with_name("history")))
import candidate


class CandidateTest(unittest.TestCase):
    def test_worktree_keeps_edited_and_new_sources_and_excludes_deleted_or_ignored_files(self):
        with tempfile.TemporaryDirectory(dir=candidate.temp_parent()) as tmp:
            root = Path(tmp)
            product = root / "product"
            subprocess.run(["git", "init", "-q", str(product)], check=True)
            engine = product / "engine"
            engine.mkdir()
            (product / ".gitignore").write_text("editor-cache/\n")
            for name in ("Cargo.toml", "Cargo.lock", "edited.rs", "deleted.rs"):
                (engine / name).write_bytes(b"indexed")
            subprocess.run(["git", "-C", str(product), "add", "--", ".gitignore", "engine"], check=True)
            (engine / "edited.rs").write_bytes(b"working")
            (engine / "deleted.rs").unlink()
            (engine / "new.rs").write_bytes(b"new")
            (engine / "editor-cache").mkdir()
            (engine / "editor-cache" / "state").write_bytes(b"local to this checkout")

            work = root / "replay"
            work.mkdir()
            snapshot, _ = candidate.materialize(work, None, None, product)
            observed = {p.relative_to(snapshot).as_posix(): p.read_bytes()
                        for p in snapshot.rglob("*") if p.is_file()}
            self.assertEqual(observed, {"Cargo.toml": b"indexed", "Cargo.lock": b"indexed",
                                        "edited.rs": b"working", "new.rs": b"new"})


if __name__ == "__main__":
    unittest.main()
