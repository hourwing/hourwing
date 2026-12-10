# PromQL conformance

The target is the evaluation suite in Prometheus v3.16.0, revision
`e2e28adeee2c5883d000fc82aca6008cfbf7e96d`. The exporter runs the upstream
fixture parser, test engine, storage, expected-result assertions and derived
instant, range and `@` queries. It uses the same options as upstream
`TestEvaluations`, including its experimental features.

## Local acceptance

The standalone first-release list covers 13 groups and 121 distinct official
directives. The full replay keeps all 2,434 directives in its denominator.
The report records every blocked fixture and every query difference, including
response types and diagnostics. [Promised cases and experimental-feature rules](compatibility.md)

From a fresh checkout, generate the corrected RW2-custom corpus with
`export.py` and the pinned Prometheus source tarball. Set `CORPUS` to the
generated gzip. [Corpus export and validation](compatibility.md#corpus-and-reproduction)

From `engine/`, use the corrected RW2-custom corpus, the official Prometheus
executable for this platform, a float-only Hourwing executable and a fresh
evidence directory. The runner copies the working sources and their hashes,
builds and tests the locked Rust workspace, and uses the same binary for
the real sender, recovery, full replay and commitment audit. Supply the
previous full audit to replay its blocked directives separately and get a
before-and-after result for each directive. Use `--retry-blocked-audit` to
rerun a cohort from an older audit and `--reference-source` to generate the
functional breakdown and per-directive difference inventory. [Local reproduction](compatibility.md)

```sh
python3 -B bench/promql/verify_local.py --corpus "$CORPUS" \
  --prometheus "$PROMETHEUS" --prometheus-sha256 "$PROMETHEUS_SHA" \
  --old-binary "$OLD" --old-binary-sha256 "$OLD_SHA" --old-commit "$OLD_COMMIT" \
  --previous-audit "$PREVIOUS_FULL_AUDIT" --output "$NEW_EVIDENCE_DIR"
```

The numerator counts original evaluation directives that pass every derived
check. The denominator is all 2,434 directives in 22 files. Every upstream
`clear` starts a fresh Hourwing database on an ephemeral loopback port.
A rejected fixture blocks subsequent cases using that database until the next
clear. `replay.py` exits nonzero on any rejection or mismatch. The combined
runner audits the complete replay and applies the promised-case gate alongside
the storage, sender and build checks. The output includes `receipt.json`, the
full replay, an audit with every directive, exact commands, and raw HTTP evidence.

The comparison checks HTTP status, errors, result types, labels, timestamps,
values, histogram buckets, ordering where required and diagnostic messages.
Floating-point values use the upstream numerical tolerance. The official suite
does not exhaust the language grammar or HTTP parameter combinations.

The fixed-version sender exercises RW1 floats, classic and exponential histograms
and RW2 exponential and custom native buckets through the product HTTP API.
An additional RW2 run sends nonzero start timestamps for a float counter and both
histogram layouts. Every recovery check compares the query response and original
wire data, including each start time and bucket. [Start timestamp acceptance](sender_start.md)
The relay records the original writes, and each protocol has its own cold-reopen
checks. [Sender fixture and protocol matrix](sender.md)

## Native histogram lifecycle

Use the official Prometheus v3.16.0 executable and an older Hourwing
executable that writes the float-only on-disk format. Run this from the
engine workspace.

```sh
python3 -B bench/promql/native_histogram.py \
  --prometheus "$PROMETHEUS" --prometheus-sha256 "$PROMETHEUS_SHA" \
  --binary "$CANDIDATE" --commit "$CANDIDATE_COMMIT" --binary-sha256 "$CANDIDATE_SHA" \
  --old-binary "$OLD" --old-commit "$OLD_COMMIT" --old-binary-sha256 "$OLD_SHA" \
  --output "$NEW_EVIDENCE_DIR"
```

This sends the same Remote Write v1 bytes to both executables over loopback.
The fixture has scalar samples, one integer native histogram and one float
native histogram. The checks cover selectors, histogram count, sum and P95,
and sampled Remote Read. The wire comparison normalizes protobuf encodings
and series order, then compares timestamps, labels, oneof variants, double
bits, schema, reset hints, spans and bucket arrays exactly. Each response body
and the decoded expected and actual values are saved.

Two fresh Hourwing databases separate checkpoint recovery from WAL recovery.
The checkpoint test stops the process after the explicit checkpoint without
letting graceful shutdown publish anything. The WAL test kills after HTTP
204 and checks that the WAL grew while the manifest stayed unchanged and
there were no part files. Both save a stopped database copy before first
reopen. The upgrade test first reads a float-only database from the old
binary, then writes the mixed request and verifies both old and new data
after checkpoint and reopen. The receipt binds binaries, scripts and
evidence by SHA-256. Blocked phases and mismatches return nonzero.
For a binary built from uncommitted sources, pass the base revision and
`--source-snapshot` with the sealed source artifact or build manifest.

Use the following command to audit a saved full replay.

```sh
python3 -B bench/promql/audit_replay.py --corpus "$CORPUS" \
  --binary "$CANDIDATE" --report "$REPLAY_JSON" --output "$NEW_AUDIT_JSON"
```

The audit requires matching binary and corpus hashes, checks all 2,434
directive identities and recomputes totals. Blocked reasons describe the
first observed rejection in a fixture segment. The audit records preceding
loads and reports RW2, legacy name validation, native histogram ingestion
and experimental query mismatches separately.
