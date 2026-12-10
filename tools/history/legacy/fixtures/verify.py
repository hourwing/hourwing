"""Reconstruct the original receipt and table digests from a new local run."""
import argparse
import csv
import io
import json
from pathlib import Path

from materialize import HERE, json_bytes, need, sha


def verify(folder):
    pins = json.loads((HERE / "pins.json").read_bytes())
    old = pins["original_receipts"]
    receipts = folder / "receipts"
    need(sorted(p.name for p in receipts.glob("*.json")) == sorted(old), "receipt roster differs")
    runner = {p.name: sha(p.read_bytes()) for p in folder.glob("*.py")}
    need(runner == pins["runner"], "runner roster or source differs")
    identity = sha((json.dumps(runner, sort_keys=True, separators=(",", ":")) + "\n").encode())

    new_digests = {}
    clean = red = restored = 0
    for name, original in old.items():
        raw = (receipts / name).read_bytes()
        current = json.loads(raw)
        new_digests["receipts/" + name] = sha(raw)
        need(current["runner_sha256"] == identity, "new runner identity differs")
        reconstructed = {**current, "runner_sha256": pins["original_runner_sha256"]}
        need(sha(json_bytes(reconstructed)) == original, "phase evidence differs for " + name)
        phases = current["phases"]
        if phases:
            need(phases[0]["exit"] == phases[-1]["exit"] == 0 and phases[-1]["equals_clean"],
                 "clean/restoration mismatch")
            need(all(x["exit"] == 1 and x["matched"] for x in phases[1:-1]), "negative control mismatch")
            clean += 1
            restored += 1
            red += len(phases) - 2

    with (folder / "results.tsv").open(encoding="utf-8", newline="") as table:
        rows = list(csv.reader(table, delimiter="\t"))
    path_index = rows[0].index("回执")
    sha_index = rows[0].index("回执SHA256")
    need(sorted(r[path_index] for r in rows[1:]) == sorted(new_digests), "table roster differs")
    for row in rows[1:]:
        path = row[path_index]
        need(row[sha_index] == new_digests[path], "table references a different receipt")
        row[sha_index] = old[Path(path).name]
    original_table = io.StringIO(newline="")
    csv.writer(original_table, delimiter="\t", lineterminator="\n").writerows(rows)
    need(sha(original_table.getvalue().encode()) == pins["original_table_sha256"], "original table SHA differs")
    print(f"{len(old)} original receipt SHAs and original table SHA match. Phases {clean}/{red}/{restored}.")


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("folder",type=Path);verify(p.parse_args().folder)
