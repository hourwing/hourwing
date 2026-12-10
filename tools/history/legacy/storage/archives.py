"""Read only the archived observations for the two active storage cases."""
import json
from pathlib import Path

from fixtures.materialize import need, sha


ACTIVE = ("read-snapshot", "metadata-reopen")


def project(key, member):
    if key == "read-snapshot":
        cases = member("query/receipt.json")["cases"]
        return {k:[cases[k][c] for c in ("queries","overlapping_writes","nonzero")]
                for k in ("hourwing-instant-1","hourwing-instant-512","hourwing-range-1")}
    if key == "metadata-reopen":
        def summary(response):
            data = response["data"]
            digest = sha(json.dumps(data,sort_keys=True,ensure_ascii=False,separators=(",",":")).encode())
            return [response["status"],len(data),sum(map(len,data.values())),digest]
        out = {}
        for variant in ("standalone","sharded"):
            rec = member("blackbox-final/"+variant+"-reopened-metadata.case.json")
            out[variant] = [summary(rec["expected"]),summary(rec["actual"])]
        return out

    raise ValueError("unknown active archive")


def load_inputs(sealed, raw_map=None):
    data = {key: sealed["cases"][key]["data"] for key in ACTIVE}
    if raw_map is None:
        return data
    locations = json.loads(raw_map.read_bytes())
    for key in ACTIVE:
        blobs = {}
        for name in sealed["cases"][key]["sources"]:
            raw = (raw_map.resolve().parent / Path(locations[name])).read_bytes()
            need(sha(raw) == sealed["sources"][name], "archive input SHA differs")
            blobs[name.removeprefix(key + "/")] = raw
        receipt = json.loads(blobs["acceptance.json"])
        binding = receipt.get("evidence_sha256") or receipt.get("artifacts_sha256") or receipt["evidence"]
        if isinstance(binding, list):
            binding = {m.get("path", m.get("file")): m["sha256"] for m in binding}
        for name, raw in blobs.items():
            if name != "acceptance.json":
                need(binding[name] == sha(raw), "member differs from the acceptance receipt")
        fresh = project(key, lambda name: json.loads(blobs[name]))
        need(fresh == data[key], "active archive fields differ")
        data[key] = fresh
    return data
