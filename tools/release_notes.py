"""Extract one exact tag section from CHANGELOG.md for a GitHub Release."""

import re
import sys


def release_notes(changelog, tag, repository):
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?", tag):
        raise ValueError(f"expected a version tag, got {tag!r}")
    version = f"[{tag[1:]}]"
    title = re.compile(re.escape(version) + r"(?: - \d{4}-\d{2}-\d{2})?")
    blob = f"https://github.com/{repository}/blob/{tag}"
    fence = None
    active = False
    matches = 0
    body = []
    for line in changelog.splitlines():
        marker = re.match(r" {0,3}(`{3,}|~{3,})(.*)", line)
        if fence:
            # A closer must use the same character, be at least as long and have no info string.
            if marker and marker[1].startswith(fence) and not marker[2].strip(" \t"):
                fence = None
        elif marker and (marker[1][0] == "~" or "`" not in marker[2]):
            fence = marker[1]
        elif heading := re.match(r" {0,3}##(?:[ \t]+|$)", line):
            active = title.fullmatch(line[heading.end():].rstrip(" \t")) is not None
            if active:
                matches += 1
            continue
        elif active and not re.match(r" {4}| {0,3}\t", line):
            # Resolve prose links at the tag without rewriting literal code examples.
            line = re.sub(r"\]\(([\w.-]+(?:/[^)]*)?)\)", rf"]({blob}/\1)", line)
        if active:
            body.append(line)

    notes = "\n".join(body).strip("\n")
    if matches != 1 or not notes.strip():
        raise ValueError(f"expected one non-empty CHANGELOG.md section for ## {version}")
    return notes


if __name__ == "__main__":
    try:
        print(release_notes(sys.stdin.read(), *sys.argv[1:]))
    except ValueError as error:
        sys.exit(f"::error::{error}")
