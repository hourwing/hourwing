# Official Prometheus sender acceptance

Run these commands from the repository root on the local machine. Use the official
Prometheus v3.16.0 release at revision
`e2e28adeee2c5883d000fc82aca6008cfbf7e96d`.
For Darwin ARM64, verify the release archive against `sha256sums.txt` from the
same release. The harness defaults to the expected Darwin ARM64 binary digest
`e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e`.
For another platform, pass the binary digest with `--prometheus-sha256`.
[Prometheus v3.16.0 releases](https://github.com/prometheus/prometheus/releases/tag/v3.16.0)

Prepare the sender with a fresh official receiver as a control.

```sh
python3 -B engine/bench/promql/sender_acceptance.py \
  --prometheus "$PROMETHEUS" --output "$FRESH_PREPARATION_DIR"
```

Run the same sender against the exact Hourwing binary under review.

```sh
python3 -B engine/bench/promql/sender_acceptance.py \
  --prometheus "$PROMETHEUS" --output "$FRESH_ACCEPTANCE_DIR" \
  --binary "$CANDIDATE" --binary-sha256 "$CANDIDATE_SHA" --commit "$CANDIDATE_COMMIT"
```

For an uncommitted candidate, pass its base revision and add
`--source-snapshot "$BUILD_MANIFEST"`. Use `--mode rw1` or `--mode rw2` for a
single protocol. The default timestamp anchor is 60 seconds ahead of the
runner clock, with millisecond precision. The runner saves the exact timestamps
and four pairs of serialized scrape responses. An explicit `--anchor-ms`
needs to be after Prometheus starts and within its future scrape tolerance.

The scrape fixture uses the delimited protobuf exposition format. The official
Prometheus scraper builds its local TSDB and its official remote-write queue
sends the requests. A loopback relay saves the headers and compressed request
bodies and forwards the original body bytes. Each stage advances when the
expected points are acknowledged. The exporter serves each stage once per
scrape target, then serves empty responses until the next stage. Explicit
timestamps and disabled timestamp staleness keep those polls from adding data.
The RW2 check verifies the receiver's written-sample and written-histogram
counts.

- RW1 sends 38 float samples and 10 native histograms. This includes both
  integer and float exponential histograms, a series that changes from
  floats to native histograms, and classic bucket, count, and sum series.
- RW2 sends six floats and 14 native histograms. Prometheus converts
  `sender_classic` into four schema `-53` histograms with the upper bounds
  `[-2, 0, 0.3, 1.25, 4.5]`. The fixture includes underflow, overflow and an
  empty bucket. The relay rejects any outgoing classic series for that metric,
  and sampled Remote Read verifies those series are absent on both endpoints.

Sampled Remote Read covers the full fixture and exact single-timestamp windows.
The raw comparison includes labels, timestamps, sample kinds, counts, spans,
bucket arrays and exact boundary bits. The official TSDB can infer reset hints
from stored chunks. The harness records those differences and checks Hourwing's
hints exactly against the original outbound payload. Instant and range PromQL
comparisons include result types, values, warnings and infos. The mixed series
produces a warning for `sum_over_time` and an info annotation for `min_over_time`.

Once Hourwing’s sampled Remote Read matches, the harness checkpoints the database
and stops the process with SIGKILL. It saves the stopped database image and runs
the same read and query comparisons after reopen. The reopen log must report at
least one disk part and zero staged WAL rows. Use the existing
`native_histogram.py` harness for the separate WAL-recovery test.

Each run saves a `receipt.json` with the binary identities, script and evidence
SHA-256 digests, and the status of each protocol. A failed protocol makes the
command exit nonzero and preserves its evidence.

## WAL and merge recovery from captured requests

Use a successful direct sender receipt and leave its sibling files in place.
The recovery runner verifies their hashes, then replays each captured Snappy
body with its original protocol headers. It compares against the original
sender's saved oracle and records evidence under the receipt kind
`captured-official-sender-replay`.

```sh
python3 -B engine/bench/promql/sender_recovery.py \
  --capture-receipt "$DIRECT_RECEIPT" --capture-sha256 "$DIRECT_RECEIPT_SHA" \
  --binary "$CANDIDATE" --binary-sha256 "$CANDIDATE_SHA" --commit "$CANDIDATE_COMMIT" \
  --source-snapshot "$BUILD_MANIFEST" \
  --output "$FRESH_RECOVERY_DIR"
```

Omit `--source-snapshot` for a clean committed build. Capture timestamps must
be within one UTC day so Hourwing places both checkpoint parts in the same
partition.

For each protocol, the WAL case verifies the unchanged manifest, absence of
disk parts, and WAL growth before SIGKILL. Reopen must recover every captured
point from the WAL. The merge case uses another fresh database and splits the
original requests at the middle timestamp. After checkpointing each group,
the runner calls `/internal/force_merge` and verifies that it replaces the
two parts with one new part. Raw and PromQL
checks run before merge, after merge, and after SIGKILL and reopen. The merged
database must reopen with one part and zero WAL rows.
