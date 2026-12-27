"""Release notes must belong to the exact tag being published."""

import unittest

from release_notes import release_notes


class ReleaseNotesTest(unittest.TestCase):
    def test_rejects_missing_empty_similar_and_duplicate_sections(self):
        for text in (
            "## [Unreleased]\nPending",
            "## [0.1.0]\n  \t\n## Older\nEarlier notes",
            "## [0.1.01]\nOther\n## [0.1.0-rc.1]\nCandidate\n## [0.1.0]extra\nSuffix",
            "## [0.1.0]\nFirst\n## [0.1.0]\nSecond",
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                release_notes(text, "v0.1.0", "org/repo")

    def test_extracts_only_the_tag_and_rewrites_relative_links(self):
        for title in ("## [0.1.0]", "## [0.1.0] - 2026-01-01"):
            text = (f"## [Unreleased]\nPending\n{title}\n### Added\n"
                    "[guide](docs/guide.md#use) [site](https://example.org)\n## History\nOld")
            self.assertEqual(
                release_notes(text, "v0.1.0", "org/repo"),
                "### Added\n[guide](https://github.com/org/repo/blob/v0.1.0/docs/guide.md#use) "
                "[site](https://example.org)",
            )


if __name__ == "__main__":
    unittest.main()
