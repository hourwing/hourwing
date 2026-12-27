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
            "## [Unreleased]\nExample\n~~~md\n## [0.1.0]\nExample only\n~~~\n## [0.0.9]\nPrevious\n",
            "## [0.1.0]\n\n  ## [0.0.9]\nPrevious\n",
            "## [0.1.0]\nFirst\n  ## [0.1.0]\nSecond\n",
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                release_notes(text, "v0.1.0", "org/repo")

    def test_indented_headings_bound_the_section(self):
        for spaces in range(4):
            with self.subTest(spaces=spaces):
                indent = " " * spaces
                text = (f"{indent}## [0.1.0] - 2026-01-01\nNotes\n\n"
                        f"    ## [0.1.0]\n{indent}## History\nOld")
                self.assertEqual(release_notes(text, "v0.1.0", "org/repo"),
                                 "Notes\n\n    ## [0.1.0]")

    def test_fenced_examples_are_literal_and_do_not_split_the_section(self):
        for fence, other in (("````", "~~~~"), ("~~~~", "````")):
            with self.subTest(fence=fence):
                example = (f"   {fence}md\n## [0.1.0]\n{fence[:-1]}\n## Older\n"
                           f"{other}\n{fence}text\n  ## [0.1.0]\n[code](docs/file)\n"
                           f" {fence}{fence[0]}  ")
                text = f"## [0.1.0]\n{example}\n[guide](docs/file)\n ## Older\nOld"
                self.assertEqual(
                    release_notes(text, "v0.1.0", "org/repo"),
                    f"{example}\n[guide](https://github.com/org/repo/blob/v0.1.0/docs/file)",
                )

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
