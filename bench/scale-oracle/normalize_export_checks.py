"""Fast synthetic export boundary checks; never accesses a database."""
import json
import struct
import subprocess
from pathlib import Path

from normalize_export import MAX_BYTES, normalize

here = Path(__file__).resolve().parent
fixtures = here / "examples"
fixtures.mkdir(exist_ok=True)
frozen = [json.loads(line) for line in (here / "frozen/churn.ndjson").read_text().splitlines()]
rows = {}
for sample in frozen:
    # Reverse intentionally so sorted object keys are not assumed in input.
    labels = dict(reversed(list(sample["labels"].items())))
    label_key = json.dumps(labels)
    grouped = rows.setdefault(label_key, {"values": [], "timestamps": [], "metric": labels})
    grouped["timestamps"].append(sample["timestamp_ms"])
    grouped["values"].append(struct.unpack(">d", bytes.fromhex(sample["value_bits"]))[0])
raw = "\n".join(json.dumps(r, separators=(",", ":")) for r in reversed(list(rows.values()))) + "\n"
(fixtures / "churn-observed.raw.ndjson").write_text(raw)
good = normalize(raw.encode())
assert len(good) == 288
assert len(rows) == 12
assert sorted(good, key=lambda r:(r["timestamp_ms"], json.dumps(r["labels"]))) == sorted(
    frozen, key=lambda r:(r["timestamp_ms"], json.dumps(r["labels"])),
)
assert not normalize(b"")
example = b'{"values":[-0,1e-300,1.7976931348623157e308],"timestamps":[1795162160000,1795162170000,1795162180000],"metric":{"z":"1","__name__":"demo"}}\n'
(fixtures / "signed-zero.raw.ndjson").write_bytes(example)
assert [r["value_bits"] for r in normalize(example)] == [
    "8000000000000000", struct.pack(">d", 1e-300).hex(), "7fefffffffffffff"
]
for bad in [
    example.replace(b'"z":"1"', b'"z":"1","z":"2"'),
    example.replace(b'"z":"1"', b'"z":"\\ufffd"'),
    example.replace(b'"z":"1"', b'"z":"\\ud800"'),
    example.replace(b'"z":"1"', b'"z":"\\u0000"').replace(b'demo', b'\xffdemo'),
    example.replace(b'"z":"1"', b'"z":1'),
    example.replace(b'1795162160000', b'1795162160.000'),
    example.replace(b'1795162160000', b'9007199254740992'),
    example.replace(b'1795162170000', b'1795162160000'),
    example.replace(b',1e-300', b''),
    example.replace(b'1e-300', b'null'),
    example.replace(b'1e-300', b'"Infinity"'),
    example.replace(b'1e-300', b'NaN'),
    example.replace(b'1e-300', b'1e400'),
    b'{"status":"success","data":[]}',
    b'x' * (MAX_BYTES + 1),
]:
    try:
        normalize(bad)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted a malformed/lossy observation")
cli = subprocess.run(
    ["node", str(here / "fixture.mjs"), "compare", "churn", "/dev/stdin"],
    input="".join(json.dumps(x) + "\n" for x in good), text=True,
    capture_output=True, check=True,
)
assert json.loads(cli.stdout)["counts"]["ok"] is True
print(json.dumps({"samples": len(good), "raw_series": len(rows), "negative_cases": 15,
                  "oracle_exact_match": True, "signed_zero_preserved": True}))
