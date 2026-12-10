# Hourwing sample oracle for stable and churn workloads

Source contract read at commit d9f9932d6d293c58396624f9aeb9fe6fb393a14f:
[stable](https://github.com/hourwing/hourwing/blob/d9f9932d6d293c58396624f9aeb9fe6fb393a14f/bench/workloads/specs/10m-stable.yaml)
and [churn](https://github.com/hourwing/hourwing/blob/d9f9932d6d293c58396624f9aeb9fe6fb393a14f/bench/workloads/specs/10m-churn.yaml).

Each frozen NDJSON file contains 288 synthetic samples. The loopback driver encodes the
selected file as ordered protobuf+Snappy requests, saves the request bytes and their
hashes, records each write acknowledgement, and fetches a raw export for comparison.
Run each workload against an empty, isolated database. See the [single-instance
driver](RECONCILE.md), [raw export format](RAW-EXPORT.md) and [metadata checks across
a UTC day boundary](metadata-gap/README.md).

A future comparison across databases must replay identical request bytes and schedule
offsets for each workload. Throughput, query p99 and two-replica durability each require
their own measurements.

- 2 targets, 2 metrics (one exact spec gauge and one exact spec counter), 2 series per
  metric per target, 36 ticks on elapsed [560,920) seconds, 8 samples/tick = 288 samples
  per cell. The absolute timestamp is a fixture clock, not wall clock.
- All 17 labels (including metric name) form identity. Churn changes only instance-0 revision
  r0→r1 at 600; instance-1 stays r0. Old history remains; cutoff injects no stale marker.
  Distinct captured identities are 8 stable and 12 churn. Churn A300 is 12 at 600 and 880,
  and 8 at 890 (590 lies on the excluded lower boundary).
- Finite float64 big-endian bits are the value representation; gauge and counter use
  simple deterministic 0–99 draws every 30s, shared across target copies. The counter
  accumulates and churn does not reset either value. These draws emulate shape, not RNG
  distribution evidence.
- Key is (ordered full label set, exact integer epoch milliseconds). Exact bits matter,
  including sign of zero. Reordering export rows does not alter results. Duplicate keys
  are rejected. Finite-input validation intentionally rejects stale/NaN/Inf. An
  unambiguous full-label substitution with matching timestamp and independent axes is
  explained as wrong_labels **in addition** to its missing+extra counts. An incorrect
  independent axis is a missing+extra identity, not guessed as a uniquely paired relabel.
- Observations are normalized from a raw export that includes the entire fixture scope
  and all sample timestamps; selectors filtering an unexpected label/metric out can hide
  extras. Do not use PromQL evaluation timestamps or stale/lookback-derived results in
  place of stored sample timestamps. Preserve returned labels and reject duplicate JSON
  label keys before emitting NDJSON; JavaScript's JSON parser collapses duplicate members.
  Query result verification and write-to-visible timing remain separate work.

```sh
node fixture.mjs selftest
node fixture.mjs freeze ./regenerated   # use a new directory
diff -r frozen regenerated
python3 -B normalize_export_checks.py
python3 -B reconcile_checks.py -v
node fixture.mjs compare churn ./frozen/churn.ndjson  # smoke for normalized format only
node fixture.mjs compare churn /path/to/actually-observed.ndjson
```

Exit 0 = exact match, 1 = observed mismatch (details emitted), 2 = malformed input.
Acceptance before real runs also needs adapter-specific metric label treatment, raw export
window and dedup semantics, paired write/response logs, and separate verified query
parameters, results and write-to-visible freshness. The specs themselves mark native
VM ACK parity false; do not present synthetic fixture success as RF2 parity or p99 evidence.
