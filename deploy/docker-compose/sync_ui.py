"""Refresh the read-only site from an Hourwing UI checkout at a reviewed revision."""

import argparse
import json
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
ASSETS = (
    "portal.html", "portal.js", "portal.css",
    "console.html", "console.js", "console.css",
    "index.html", "evolution.js", "live.css",
    "brand/apple-touch-icon.png", "brand/favicon.ico", "brand/favicon.svg",
    "brand/hourwing-mark.svg", "brand/hourwing-mark-light.svg", "brand/hourwing-og.png",
    "LICENSE",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--check", action="store_true", help="report differences without copying files")
    args = parser.parse_args()
    files = {name: (args.source / name).read_bytes() for name in ASSETS}
    if files["index.html"].count(b"<body>") != 1:
        parser.error("Expected one benchmark page body to mark read-only")
    files["index.html"] = files["index.html"].replace(b"<body>", b"<body data-readonly>")
    published = json.loads((args.source / "evolution.json").read_bytes())
    if published.get("schema_version") != 2:
        parser.error("The UI needs a current release-profile expansion report")
    files["LICENSE"] = files["LICENSE"].rstrip(b"\n") + b"\n"
    revision_date = date.fromisoformat(published["build"]["date"])
    report = HERE.parents[1] / "docs/evidence" / f"{revision_date}-release-expansion.json"
    if not report.is_file() or published != json.loads(report.read_bytes()):
        parser.error("The source and the engine must publish the same measurements")
    if f"source: ../../docs/evidence/{report.name}\n" not in (HERE / "docker-compose.yml").read_text():
        parser.error("Update the read-only report mount in docker-compose.yml")
    changed = []
    for name, content in files.items():
        path = HERE / "console" / name
        if path.is_file() and path.read_bytes() == content:
            continue
        if args.check:
            changed.append(name)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
    if changed:
        parser.error("Out of date: " + ", ".join(changed))


if __name__ == "__main__":
    main()
