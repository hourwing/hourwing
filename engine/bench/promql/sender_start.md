# RW2 start timestamps from the official Prometheus sender

Use the pinned official Prometheus v3.16.0 binary from the sender acceptance.
Both the scrape sender and the official control receiver run with
`st-storage,use-start-timestamps,promql-experimental-functions`. The first
flag preserves the start timestamp in native storage and RW2, the second
enables its use in queries, and the third enables `start_timestamp()`.
The scrape uses delimited Prometheus protobuf exposition and supplies the
start time in each counter and histogram. [Prometheus v3.16.0 feature flags](https://github.com/prometheus/prometheus/blob/v3.16.0/docs/feature_flags.md)

Run the oracle against a fresh official receiver.

```sh
python3 -B engine/bench/promql/sender_start.py \
  --prometheus "$PROMETHEUS" --prometheus-sha256 "$PROMETHEUS_SHA" \
  --output "$FRESH_ORACLE_DIR"
```

Run against the sealed Hourwing candidate using the same argument names as
`sender_acceptance.py`.

```sh
python3 -B engine/bench/promql/sender_start.py \
  --prometheus "$PROMETHEUS" --prometheus-sha256 "$PROMETHEUS_SHA" \
  --binary "$CANDIDATE" --binary-sha256 "$CANDIDATE_SHA" --commit "$CANDIDATE_COMMIT" \
  --source-snapshot "$BUILD_MANIFEST" --output "$FRESH_ACCEPTANCE_DIR"
```

The official sender scrapes four float counter samples, four integer
exponential histograms, and four classic histogram points. Prometheus
converts those classics to native custom histograms with schema `-53`
and finite upper bounds `[-2, 0, 0.3, 1.25, 4.5]`. The captured RW2
fields contain the exact nonzero start timestamp for every point. The
fixture changes each start timestamp once between the second and third
samples while values and bucket counts continue to rise. The receiver
must report HTTP 204 and exactly the float, histogram and exemplar
counts in each batch. Classic bucket, count, and sum series for the
converted histogram must be absent on the wire and in sampled Remote Read.

The query checks compare instant and range `start_timestamp`, `rate`,
`increase`, `resets`, selectors, and histogram count and quantile.
The start value is compared to the fixture in exact milliseconds. For
each series, a 950ms `rate` window contains just one recorded sample
and returns a value only when its start time is inside the window.
`resets` also detects the start-time change. On the same data, the runner
repeats 24 instant and range queries with
`X-Prometheus-Use-Start-Timestamps: false` at each comparison phase.
It checks that `start_timestamp` and the single-sample `rate` windows
return empty results and that the four-second `rate` and `increase`
match the official legacy calculation. Sampled Remote Read checks
integer histogram types, counts, spans, arrays and buckets.
The sampled Remote Read message has no start-timestamp field, so the
exact start-time assertion uses the public PromQL API.

The candidate receives the real official sender's requests in the first
database. The runner compares queries and raw reads live and after graceful
close and reopen of that same database. Three fresh databases receive the
captured request bytes for abrupt recovery checks. One is explicitly checkpointed.
One recovers directly from WAL. The third checkpoints two groups of points
and merges the parts through `/internal/force_merge`. Each recovery path
uses SIGKILL and reopens to check the same oracle. The WAL path requires
unchanged MANIFEST and zero
parts before SIGKILL, then exactly 12 replayed rows. Each checkpoint or
merged database must reopen with one disk part and zero staged WAL rows.
The merge path compares before and after merging and again after reopen.
`receipt.json` identifies the pinned binaries, the feature flags, exact
timestamps, the direct and captured-replay phases, and evidence hashes.
