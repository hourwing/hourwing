"""Extract one exact tag section from CHANGELOG.md for a GitHub Release."""

import re
import sys


def release_notes(changelog, tag, repository):
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?", tag):
        raise ValueError(f"expected a version tag, got {tag!r}")
    heading = f"## [{tag[1:]}]"
    sections = re.split(r"(?m)^(?=##(?:[ \t]|$))", changelog)[1:]
    matches = []
    for section in sections:
        title, _, body = section.partition("\n")
        if re.fullmatch(re.escape(heading) + r"(?: - \d{4}-\d{2}-\d{2})?", title.strip()):
            matches.append(body.strip())
    if len(matches) != 1 or not matches[0]:
        raise ValueError(f"expected one non-empty CHANGELOG.md section for {heading}")

    # Release pages resolve relative links outside the tagged source tree.
    blob = f"https://github.com/{repository}/blob/{tag}"
    return re.sub(r"\]\(([\w.-]+(?:/[^)]*)?)\)", rf"]({blob}/\1)", matches[0])


if __name__ == "__main__":
    try:
        print(release_notes(sys.stdin.read(), *sys.argv[1:]))
    except ValueError as error:
        sys.exit(f"::error::{error}")
