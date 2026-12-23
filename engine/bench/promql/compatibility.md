# PromQL v3.16.0 compatibility gate

> **Historical record.** The runs below used the single-node server removed in December 2026,
> driven by `verify_local.py` and the sender harnesses kept at commit `29416b9`. The current
> gate is the distributed replay described in [README.md](README.md).

The oracle is the built-in Prometheus v3.16.0 evaluation suite at
`e2e28adeee2c5883d000fc82aca6008cfbf7e96d`. It contains **2,434 directives,
23,312 derived checks, 22 source files, 341 loads, and 281 fixture resets**.
The first-release standalone gate is the frozen list in
[compatibility_commitments.json](compatibility_commitments.json). Its 121
distinct directives were chosen by feature and edge case. Every derived check
counts, and every named group must pass. A directive may cover multiple groups.
[Upstream evaluations](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/promql/promql_test.go)

## November 26 histogram_quantiles label bytes

With `"\xff"` as the output label name, Hourwing and the pinned Prometheus binary both send byte `ff` in the JSON object key. A legal `"\uFFFD"` label uses `ef bf bd`. The evaluator can carry both names in one metric and can distinguish their series during vector matching and range evaluation. Strict UTF-8 decoders reject a body containing raw `ff`. The official Go client decodes that byte as U+FFFD. When both spellings occur in one metric, its decoded map retains the value from the later key. [Raw responses](../../../.hourwing/promql-quantile-bytes-20261126/wire/raw) · [Typed client results](../../../.hourwing/promql-quantile-bytes-20261126/wire/receipt.json)

All **28** instant and range requests matched over HTTP status, content type, entire body bytes and `client_golang` v1.25.0 results. The fixtures cover classic buckets, exponential native histograms and custom native histograms sent with RW2. The comparisons include a nonempty quantile warning, classic bucket repair and native NaN info messages, and two series combined with `or`. The earlier binary reproduced 16 byte differences on these requests. [Before](../../../.hourwing/promql-quantile-bytes-20261126/baseline/receipt.json) · [Reproduction commands](../../../.hourwing/promql-quantile-bytes-20261126/README.md)

The same standalone executable (`bd6706f3fac6…`) passed all 2,434 official directives with 0 differences, 0 blocked and 23,312 checks executed. The stable group passed 2,019/2,019 and the experimental group passed 415/415. A separate run of the frozen 13 first-release groups passed 121/121 directives and all 1,254 checks. The upstream Go suite passed the same file and line for all 2,434 directives. The workspace passed 354 Rust tests with five marked ignored, Clippy and 15 replay-tool tests. [Acceptance receipt](../../../.hourwing/promql-quantile-bytes-20261126/acceptance.json) · [Per-directive audit](../../../.hourwing/promql-quantile-bytes-20261126/verified/audit.json) · [Upstream run](../../../.hourwing/promql-quantile-bytes-20261126/upstream/receipt.json)

## November 26 full evaluation replay

The standalone HTTP server passed every directive in the fixed 3.16.0
evaluation suite. The previous binary reproduced the same 222 differences
on a fresh export. All 2,212 previously passing directives passed again.
The two inventories show every affected expression, its upstream file and line,
the first failed comparison on the previous binary, and the final result.
[Last 222 directives](../../../.hourwing/promql-full-20261126/verified-final/differences/experimental-diff.md) ·
[All 345 original experimental differences](../../../.hourwing/promql-full-20261126/extra-final/all-345/experimental-diff.md)

| Scope | Pass | Diff | Blocked | Checks executed |
| --- | ---: | ---: | ---: | ---: |
| Full upstream evaluation suite | 2,434 | 0 | 0 | 23,312 |
| Stable directives | 2,019 | 0 | 0 | 20,419 |
| Experimental directives | 415 | 0 | 0 | 2,893 |
| Frozen first-release commitments, 13 groups | 121 | 0 | 0 | 1,254 |
| Previously blocked RW2 start-timestamp directives | 40 | 0 | 0 | 237 |

The final 222 cover binary fill (49), sampling aggregations (42), query
bounds and step (33), unquoted UTF-8 names (25), histogram quantiles (23),
scalar min/max (14), natural label ordering (13), range sample timestamps (11),
median absolute deviation (8) and double exponential smoothing (4).
Together they passed 1,589 derived checks. Separate runs repeated all
70 `info()` directives and 53 `integral()` directives. The original 121
directives still define the first-release gate. The full suite reports
coverage of this revision and profile. Cross-shard queries, multi-node
failover and physical power loss require their own acceptance.
[Per-directive audit](../../../.hourwing/promql-full-20261126/verified-final/audit.json) ·
[Frozen commitments](compatibility_commitments.json)

The upstream Go suite passed in all 22 files. Its regenerated corpus and
classification are byte-identical to the frozen inputs. The reference profile
enables `promql-experimental-functions`, `promql-binop-fill-modifiers`,
`promql-unquoted-utf8-names`, `promql-delayed-name-removal` and
`use-start-timestamps`. A directive can depend on multiple switches. The
standalone parser accepts the experimental syntax directly. Live `info()`
formatting uses this same parser profile, including for dotted label names.
[Reference test](../../../.hourwing/promql-full-20261126/reference.json) ·
[Regenerated fixtures](../../../.hourwing/promql-full-20261126/regenerate.json)

The public API comparison includes parsing and formatting the 222 expressions
on both live servers, ordered vectors, result types, histogram buckets, errors,
warnings and infos. Another 56 requests compare the exact float strings in
scalar, vector, matrix and histogram results. A one-nanosecond range produces
`"1e-09"` in a matrix. The locked workspace passed 349 Rust tests with five
marked ignored. Clippy and all 15 replay-tool tests passed. The standalone
binary has SHA-256 `bbdc1770afd899d4fb7c6c7840db1e09bf955ccb1b7b6ed9ddc342baa57b197f`.
[Float string checks](../../../.hourwing/promql-full-20261126/extra-final/float-strings.json) ·
[Build and verification receipt](../../../.hourwing/promql-full-20261126/acceptance.json)

The real sender ran RW1 for floats and exponential
histograms and RW2 for floats, exponential histograms and custom buckets.
The same candidate read back types, bucket contents, start timestamps and
PromQL results after WAL recovery and after compaction and reopen.
[Live API checks](../../../.hourwing/promql-full-20261126/extra-final/public.json) ·
[Sender and storage gates](../../../.hourwing/promql-full-20261126/verified-final/receipt.json)

One input outside the official suite exposed a wire-format difference in that build.
Using `"\xff"` as the output label name of `histogram_quantiles` makes the
reference emit a raw invalid UTF-8 byte in the JSON key for both classic and
native histograms. That Hourwing build emitted U+FFFD in valid UTF-8. The official Go
client decoded the same label, value and type in the two original probes.
[Raw HTTP](../../../.hourwing/promql-full-20261126/extra-final/quantiles-wire.json) ·
[Official Go client](../../../.hourwing/promql-full-20261126/extra-final/quantiles-client.json)

The following commands reproduce the earlier full-replay milestone from its source snapshot.

```sh
RUN=.hourwing/promql-full-20261126
PREV=.hourwing/promql-integral-20261126
LOCAL=.hourwing/promql-local-20261126
OUT="$RUN/rerun"
EXTRA="$RUN/rerun-extra"
python3 -B engine/bench/promql/verify_local.py \
  --corpus "$RUN/regenerated-corpus.jsonl.gz" --previous-audit "$PREV/verified/audit.json" \
  --retry-blocked-audit "$LOCAL/verified/audit.json" --reference-source "$LOCAL/reference-go/prometheus-3.16.0" \
  --prometheus .hourwing/promql-sender-20261126/official/prometheus-3.16.0.darwin-arm64/prometheus \
  --prometheus-sha256 e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e \
  --old-binary .hourwing/stage1-closeout-20261124/churn-mac-extension-66eafd72d424/target/release/hourwing \
  --old-binary-sha256 78ffb30933df60b918538cebbb21adfaabd27970f1082762fe65a04170c74c5d \
  --old-commit 66eafd72d42401c375d70c5154710c8bf8b3efb8 --output "$OUT"
python3 -B "$RUN/recheck.py" "$OUT" "$EXTRA"
python3 -B "$RUN/check_receipts.py" "$OUT" "$EXTRA" "$RUN/rerun-acceptance.json"
```

## November 26 experimental integral

The preceding Hourwing binary reproduced all 53 `integral()` differences.
The new binary passed the same 53 directives and all 570 derived checks.
Integration uses the time between observed floats, with left and right
rectangle rules and the default trapezoid rule. A NaN sample contributes
zero at its original timestamp. A mixed window includes an info annotation.
An invalid strategy falls back to the trapezoid rule with a warning when the
window contains a float. A histogram-only window produces an empty result.
[Before](../../../.hourwing/promql-integral-20261126/baseline-v2-integral-replay.json)
· [After](../../../.hourwing/promql-integral-20261126/integral-final.json)

| Standalone HTTP replay against Prometheus 3.16.0 | Pass | Diff | Blocked |
| --- | ---: | ---: | ---: |
| Stable directives | 2,019 | 0 | 0 |
| Directives affected by an opt-in feature | 193 | 222 | 0 |
| All official evaluation directives | 2,212 | 222 | 0 |
| Frozen first-release commitments (13 groups) | 121 | 0 | 0 |

All 23,312 derived comparisons ran, including all 1,254 checks for release
commitments. The upstream source suite passed all 2,434 directives in 22
files. Re-exporting the oracle reproduced the previous corpus byte for byte
and reproduced the five-feature classification. All 2,159 previous passes
passed again. The 222 remaining directives belong to ten groups and retain
their previous failure evidence. The inventory records each expression, its
upstream file and line, and the first failed HTTP comparison.
[Reference run](../../../.hourwing/promql-integral-20261126/reference.json)
· [Oracle regeneration](../../../.hourwing/promql-integral-20261126/regenerate.json)
· [Full audit](../../../.hourwing/promql-integral-20261126/verified/audit.json)
· [Per-directive inventory](../../../.hourwing/promql-integral-20261126/verified/differences/experimental-diff.md)
· [Inventory JSON](../../../.hourwing/promql-integral-20261126/verified/differences/experimental-diff.json)

The sealed binary matched the real Prometheus HTTP service on 32 additional
`integral()` requests across `parse_query`, `format_query`, `query` and
`query_range`. These checked result types, nonfinite values, pure and mixed
histograms, per-step strategies, diagnostic text and positions, and error
responses. The same binary passed the 70 official `info()` directives (147
checks), 159 live parser, formatter and instant-query comparisons, and seven
additional range and error comparisons.
[Integral API](../../../.hourwing/promql-integral-20261126/verified/integral-api.json)
· [Info replay](../../../.hourwing/promql-integral-20261126/info-final.json)
· [Info API](../../../.hourwing/promql-integral-20261126/info-api-final.json)
· [Info range](../../../.hourwing/promql-integral-20261126/info-range-final.json)

The standalone binary has SHA-256
`d2bce9661e64a546452f10b4d983b64ede7a1bda84a38d6b62078639dd0bcae2`.
The locked workspace build passed, with 307 Rust tests passing and five
marked ignored. Clippy and 15 replay-tool tests passed. All 40 historical
RW2 start-timestamp directives passed their 237 checks. The real-sender,
WAL, reopen, compaction and old-format upgrade checks passed on that binary.
[Round receipt](../../../.hourwing/promql-integral-20261126/acceptance.json)
· [Build and storage receipts](../../../.hourwing/promql-integral-20261126/verified/receipt.json)

Run from the repository root with a fresh output directory.

```sh
RUN=.hourwing/promql-integral-20261126
PREV=.hourwing/promql-info-20261126
LOCAL=.hourwing/promql-local-20261126
REF="$LOCAL/reference-go/prometheus-3.16.0"
OUT="$RUN/rerun"
python3 -B engine/bench/promql/verify_local.py \
  --corpus "$RUN/regenerated-corpus.jsonl.gz" --previous-audit "$PREV/verified/audit.json" \
  --retry-blocked-audit "$LOCAL/verified/audit.json" --reference-source "$REF" \
  --prometheus .hourwing/promql-sender-20261126/official/prometheus-3.16.0.darwin-arm64/prometheus \
  --prometheus-sha256 e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e \
  --old-binary .hourwing/stage1-closeout-20261124/churn-mac-extension-66eafd72d424/target/release/hourwing \
  --old-binary-sha256 78ffb30933df60b918538cebbb21adfaabd27970f1082762fe65a04170c74c5d \
  --old-commit 66eafd72d42401c375d70c5154710c8bf8b3efb8 \
  --target-dir engine/target --output "$OUT"
for group in integral info; do
  python3 -B "$OUT/source/bench/promql/replay.py" \
    --binary "$OUT/hourwing" --corpus "$OUT/corpus.jsonl.gz" --feature-group "$group" \
    --group-audit "$PREV/verified/audit.json" --reference-source "$REF" --output "$OUT/$group.json"
done
python3 -B "$RUN/probe_integral_api.py" "$OUT/integral-api.json" --candidate "$OUT/hourwing"
python3 -B "$PREV/probe_info_api.py" "$OUT/hourwing" "$OUT/info-api.json"
python3 -B "$PREV/probe_info_range.py" "$OUT/hourwing" "$OUT/info-range.json"
```

## November 26 experimental `info()`

The preceding audit had 345 open experimental directives across 12 primary
functional groups. `info()`, the largest group, had 70. It attaches labels
such as a build version to series with matching `instance` and `job`. The
query engine derives the lookup time from the base expression and selects
metadata for the identities present anywhere in its evaluation range.
[Original groups and directives](../../../.hourwing/promql-info-20261126/baseline-groups/experimental-diff.md)

| Standalone HTTP replay against 3.16.0 | Pass | Diff | Blocked |
| --- | ---: | ---: | ---: |
| Frozen first-release commitments | 121 | 0 | 0 |
| Stable directives | 2,019 | 0 | 0 |
| Directives affected by an opt-in feature | 140 | 275 | 0 |
| All official evaluation directives | 2,159 | 275 | 0 |

All 23,312 derived checks ran. Every previously passing directive passed
again. The remaining 275 have the same first failure, failed-check counts
and flags as before. The largest open groups are integration (`integral`,
53), binary fill modifiers (49) and `limitk`/`limit_ratio` (42). The
inventory records the upstream file, line, expression, first failing HTTP
comparison and exact reason for each. A directive can have multiple feature
flags and contributes to one primary group.
[Full audit](../../../.hourwing/promql-info-20261126/verified/audit.json)
· [Per-directive inventory](../../../.hourwing/promql-info-20261126/verified/differences/experimental-diff.md)
· [Machine-readable inventory](../../../.hourwing/promql-info-20261126/verified/differences/experimental-diff.json)

The 13 release commitment groups passed all 1,254 comparisons and the
historical 40 RW2 start-timestamp directives passed all 237. The same
binary passed the real RW1/RW2 sender, WAL, reopen, compaction and old-format
upgrade checks. The locked workspace build, 302 Rust tests, Clippy and
12 comparator and inventory tests passed. Five Rust tests retained their
ignore markers. The sealed Darwin ARM64 binary has SHA-256
`329c6eacacd52f3f53a17e1383689288be111357c070fe36466b1c3fca95dd00`.
[Sealed receipt and artifact hashes](../../../.hourwing/promql-info-20261126/verified/receipt.json)
· [Real RW2 sender and reopen](../../../.hourwing/promql-info-20261126/verified/sender-start/receipt.json)

The separate `info.test` replay passed all 70 directives and 147 comparisons
on the sealed candidate. The live reference checks used the official
Prometheus 3.16.0 binary with experimental functions and delayed name removal
enabled. Each of 53 expressions was checked through `parse_query`,
`format_query` and instant `query`, including invalid parameters. Seven
additional queries covered changing identities, lookback expiry, mixed anchors
and metadata errors in ranges and nested subqueries. The reference engine
also ran all 2,434 upstream directives in 22 files.
[Focused replay](../../../.hourwing/promql-info-20261126/info-final.json)
· [Parser, formatter and instant HTTP responses](../../../.hourwing/promql-info-20261126/info-api-final.json)
· [Range and error responses](../../../.hourwing/promql-info-20261126/range-final.json)
· [Upstream control](../../../.hourwing/promql-info-20261126/reference.json)

The following commands run from the repository root. Supply a fresh output
path under an existing directory. The previous full audit supplies the
experimental baseline. The earlier audit identifies the original 40 blocked
directives for a separate retest.

```sh
RUN=.hourwing/promql-info-20261126
PREV=.hourwing/promql-stable-20261126/verified-final
EARLIER=.hourwing/promql-local-20261126
OUT="$RUN/rerun"
python3 -B engine/bench/promql/verify_local.py \
  --corpus "$PREV/corpus.jsonl.gz" --previous-audit "$PREV/audit.json" \
  --retry-blocked-audit "$EARLIER/verified/audit.json" \
  --reference-source "$EARLIER/reference-go/prometheus-3.16.0" \
  --prometheus .hourwing/promql-sender-20261126/official/prometheus-3.16.0.darwin-arm64/prometheus \
  --prometheus-sha256 e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e \
  --old-binary .hourwing/stage1-closeout-20261124/churn-mac-extension-66eafd72d424/target/release/hourwing \
  --old-binary-sha256 78ffb30933df60b918538cebbb21adfaabd27970f1082762fe65a04170c74c5d \
  --old-commit 66eafd72d42401c375d70c5154710c8bf8b3efb8 \
  --target-dir engine/target --output "$OUT"
python3 -B engine/bench/promql/replay.py --binary "$OUT/hourwing" \
  --corpus "$OUT/corpus.jsonl.gz" --testdata testdata/info.test --output "$OUT/info.json"
python3 -B "$RUN/probe_info_api.py" "$OUT/hourwing" "$OUT/info-api.json"
python3 -B "$RUN/probe_info_range.py" "$OUT/hourwing" "$OUT/info-range.json"
```

## November 26 start timestamps and stable PromQL

| Standalone HTTP replay against 3.16.0 | Pass | Diff | Blocked |
| --- | ---: | ---: | ---: |
| Frozen first-release commitments | 121 | 0 | 0 |
| Stable directives | 2,019 | 0 | 0 |
| Directives affected by an opt-in feature | 70 | 345 | 0 |
| All official evaluation directives | 2,089 | 345 | 0 |

All 23,312 derived queries ran. The 40 directives blocked in the preceding
run passed all 237 checks. The 302 previously differing stable directives
cover duration expressions, extended selectors, histogram trimming and the
execution errors for malformed UTF-8 label names. The same 13 commitment
groups passed all 1,254 comparisons. Types, buckets, HTTP errors, warnings
and infos are part of those comparisons. The opt-in classification and
commitment list use the original frozen selections.
[Full audit](../../../.hourwing/promql-stable-20261126/verified-final/audit.json)
· [Before and after, by directive](../../../.hourwing/promql-stable-20261126/verified-final/changes.json)
· [Original 40, replayed separately](../../../.hourwing/promql-stable-20261126/verified-final/previously-blocked.json)
· [Official Go engine control](../../../.hourwing/promql-stable-20261126/reference-go.json)

The opt-in differences cover 271 directives tagged for experimental functions,
49 for binary fill modifiers, 25 for unquoted UTF-8 names and 8 for delayed
name removal. A directive can carry more than one tag. All 31 directives
whose outcome depends on the start-timestamp engine flag passed. The pinned
upstream reference passed its own 2,434 directives.
[Feature classification](compatibility_features.json)
· [Definitions and probe rules](#what-the-receipts-measure)

### Delayed Name Removal on Vector Comparisons (W4 S8)

The pinned upstream Prometheus `3.16.0` test harness (`promqltest.NewTestEngine`
in `promql/promqltest/test.go:102-109`) enables `EnableDelayedNameRemoval` by
default, whereas a standalone Prometheus server without that opt-in flag removes
`__name__` eagerly on functions such as `abs()`, `timestamp()`, and `rate()`.
Under Prometheus `3.16.0` (`promql/engine.go:3706-3714`), vector-to-vector
comparison operators (`==`, `!=`, `<`, `>`, `<=`, `>=`) set the output sample's
delayed-drop flag directly to `returnBool` (`drop_name: m.bool_` in
`engine/crates/hourwing-promql/src/eval/binary.rs:322`), whereas vector-to-scalar
comparisons preserve the input sample's existing `drop_name` flag and additionally
set `drop_name = true` on `changes_metric_schema(op) || bool_` (`binary.rs:222-224`).

- **Why `eval/binary.rs` is intentionally kept aligned with Prometheus `3.16.0`**:
  Blindly OR-ing the left operand's `drop_name` flag into vector-to-vector
  comparison results would diverge from the pinned `3.16.0` delayed-name-removal
  reference (including `testdata/name_label_dropping.test`) and is additionally
  incorrect for `group_right`, where output labels are inherited from the
  swapped right-hand (`many`) operand rather than the left-hand side.
- **Dual-reference tracking**: Any observed difference between Prometheus `3.16.0`
  default mode (eager name removal) and `EnableDelayedNameRemoval` mode (such as
  the original `1497`/`1941` audit comparison rows) reflects the engine-option
  boundary rather than a silent regression. Regression unit tests in
  `engine/crates/hourwing-promql/src/eval/binary.rs` (`s8_delayed_name_removal_tests`)
  lock the exact behavior across `abs`, `timestamp`, `rate`, `bool`, `on`,
  `group_left`, `group_right`, `label_replace`, and duplicate-label detection.
  Any future behavioral flag support must pass both standalone (`2,434/2,434`)
  and cluster (`539/539`) suites with full evidence receipts.

### W4 Closure Fuzz Conclusions (`fuzz:1:195`, `fuzz:1:1025`)

Full dual-mode Prometheus `3.16.0` replay (`2,434/2,434`) and `promql-compat`
Compliance (`539/539`) closure receipts are recorded in
[`docs/evidence/2026-12-15-promql-p0.md`](../../../docs/evidence/2026-12-15-promql-p0.md)
(see also `ROADMAP.md`):

- **`fuzz:1:195` (strict IEEE-754 rounding retained; arm64 Go `FMADDD` 1-ULP artifact)**:
  Disassembly of the arm64 Go `v0.315.0` reference (`BucketQuantile`) confirms
  Go contracted `bucketStart + (bucketEnd-bucketStart)*(rank/count)` into a
  single-rounding hardware `FMADDD` instruction, producing a 1-ULP
  (`3.47e-18`) difference that `count_values` converts into an exact derived
  label string (`v="..."`). Hourwing intentionally retains platform-independent
  IEEE-754 two-step rounding matching `amd64` Prometheus and the `3.16.0` corpus.
- **`fuzz:1:1025` (resolved by W5 reserved replication lane; `3/3` + `8/8` zero refusals)**:
  Moving `VERIFY`/`VERIFY_BATCH` onto the dedicated storage replication lane
  and priority-2 peer lane eliminated read-lease ticket misses under concurrent
  subqueries without relaxing D3 `MonotonicReadLease` semantics (`3/3` full
  8-worker cluster `promql-compat` runs and `8/8` concurrent targeted probes
  with zero lease refusals).

In the dedicated RW2 sender run, the official Prometheus executable sent four
float counter points, four exponential histograms and four custom histograms.
All twelve carried exact millisecond start times. The sender changed each
counter's start while its value continued to grow. The captured bucket
contents, start times and PromQL results survived restart, WAL-only recovery,
checkpoint and compaction. The sender checks also run queries with
`X-Prometheus-Use-Start-Timestamps: false`.
[Real sender and recovery](../../../.hourwing/promql-stable-20261126/verified-final/sender-start/receipt.json)
· [Sender setup and wire checks](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/bench/promql/sender_start.md)

The sealed Darwin ARM64 binary has SHA-256
`5d2085e180d96cf40f2169a94476eeb57f252b7f793f88dd0eeb74f58039010c`.
The locked, offline workspace build, 282 Rust tests, Clippy and seven
comparator tests passed. Five Rust tests retained their ignore markers.
It also reopened copies of the earlier candidate's real RW2 WAL and merged
part images. Each matched 44 PromQL responses and the original Remote Read
histogram evidence. The duration API probes compared 36 parse, format and
query responses, including invalid duration errors, to the official binary.
[Previous on-disk formats](../../../.hourwing/promql-stable-20261126/previous-format-final/receipt.json)
· [Duration API comparisons](../../../.hourwing/promql-stable-20261126/duration-api-final.json)

To reproduce from the repository root, run the command below with a fresh
output directory. The runner seals the current working files, including new
files, and records the binary, manifest and commands.
[Sealed receipt](../../../.hourwing/promql-stable-20261126/verified-final/receipt.json)

```sh
BASE=.hourwing/promql-local-20261126/verified
python3 -B engine/bench/promql/verify_local.py \
  --corpus "$BASE/corpus.jsonl.gz" --previous-audit "$BASE/audit.json" \
  --prometheus .hourwing/promql-sender-20261126/official/prometheus-3.16.0.darwin-arm64/prometheus \
  --prometheus-sha256 e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e \
  --old-binary .hourwing/stage1-closeout-20261124/churn-mac-extension-66eafd72d424/target/release/hourwing \
  --old-binary-sha256 78ffb30933df60b918538cebbb21adfaabd27970f1082762fe65a04170c74c5d \
  --old-commit 66eafd72d42401c375d70c5154710c8bf8b3efb8 \
  --target-dir engine/target --output .hourwing/promql-stable-20261126/rerun
```

## November 26 initial local result

The sealed Darwin ARM64 candidate is based on `5b8ca3a`. Its SHA-256 is
`4331fd2b8d7a5740c67d65398776ae20046b396cbdde074e44a8829096038070`.
All 13 standalone commitment groups passed, including all 1,254 HTTP comparisons.
The workspace build, 265 Rust tests, Clippy and seven comparator tests passed.
Five Rust tests retained their existing ignore markers. [Source manifest and run receipt](../../../.hourwing/promql-local-20261126/verified/receipt.json)

| Scope | Passed | Different | Blocked |
| --- | ---: | ---: | ---: |
| First-release commitment list | 121 | 0 | 0 |
| Full suite, unaffected by the five opt-in probes | 1,709 | 302 | 8 |
| Full suite, affected by at least one opt-in probe | 38 | 345 | 32 |
| Full suite, all directives | 1,747 | 647 | 40 |

All 22 upstream files were included. Hourwing executed 23,075 of 23,312
derived checks. All 40 blocked directives use fixtures containing a nonzero
sample start timestamp. Hourwing rejected the entire write with HTTP 400.
Differences include duration expressions, extended range selectors, histogram
trimming operators, and experimental functions such as `histogram_quantiles`.
The pinned Go reference separately passed its own 2,434 evaluation directives.
[Full per-directive audit and flag breakdown](../../../.hourwing/promql-local-20261126/verified/audit.json)
· [Named commitments](../../../.hourwing/promql-local-20261126/verified/commitments.json)
· [Upstream TestEvaluations](../../../.hourwing/promql-local-20261126/reference-go/receipt.json)

Direct Prometheus writes delivered 38 floats and 10 exponential histograms
over RW1, and 6 floats and 14 histograms over RW2. Four RW2 histograms had
custom boundaries `[-2, 0, 0.3, 1.25, 4.5]`. After checkpoint and reopen,
sample kinds and buckets matched the original writes. Hourwing preserved
outbound reset hints exactly. The sender receipt separately records the hints
Prometheus inferred when reading its own TSDB. Instant and range PromQL matched
the reference, including warnings and infos. Replaying the
captured requests recovered 48/48 and 20/20 points after a WAL-only SIGKILL.
In a separate database, two checkpointed parts merged into one and passed
the same comparisons before and after reopen. The candidate also reopened
an old float-only database, added native samples and read both formats.
[Direct sender](../../../.hourwing/promql-local-20261126/verified/sender/receipt.json)
· [Captured requests, WAL and merge](../../../.hourwing/promql-local-20261126/verified/captured/receipt.json)
· [Float database upgrade](../../../.hourwing/promql-local-20261126/verified/lifecycle/receipt.json)

To repeat this run from the repository root on this machine, choose a new
output directory. The saved commands also identify each intermediate artifact.
[Executed commands](../../../.hourwing/promql-local-20261126/verified/commands.json)

```sh
RUN_DATA=.hourwing/promql-local-20261126
python3 -B engine/bench/promql/verify_local.py \
  --corpus "$RUN_DATA/verified/corpus.jsonl.gz" \
  --prometheus .hourwing/promql-sender-20261126/official/prometheus-3.16.0.darwin-arm64/prometheus \
  --prometheus-sha256 e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e \
  --old-binary .hourwing/stage1-closeout-20261124/churn-mac-extension-66eafd72d424/target/release/hourwing \
  --old-binary-sha256 78ffb30933df60b918538cebbb21adfaabd27970f1082762fe65a04170c74c5d \
  --old-commit 66eafd72d42401c375d70c5154710c8bf8b3efb8 \
  --output "$RUN_DATA/rerun"
```

## Corpus and reproduction

| Evidence | SHA-256 |
| --- | --- |
| Upstream v3.16.0 source tarball, compressed bytes | `2709a3bd43f9d15e0cecfc33ab473d011e2a69ab29265b91398cc1b8561403c0` |
| Sealed original corpus, compressed bytes | `6aa6f708198828f77070e60b7e2db9aba3a3154c279eca2239cc2c9bed8a34c1` |
| Historical corrected corpus, compressed bytes | `fe7042e0c3467b2ab36a0d849a1721cba7bfd3e57028e3988d49c8239ad3d507` |
| Corrected corpus, normalized JSONL | `2c7813a6587181f6d429ecdea2480eae07905ef1040e4e696e4f852255609299` |
| Concatenated query directive records from the two historical exports | `7cf7a31a42bb17681baf44c1ba6cc549dddbb651657cf86756d97c14fe474b7c` |

Official inputs contain 524 schema `-53` native histogram samples, spread
across 62 loads in `extended_vectors`, `functions`, `histograms`,
`native_histograms`, and `operators`. The corrected exporter sends each of
those loads over RW2 and keeps the 13 existing RW2 start-timestamp loads.
The pinned Go v1 converter can encode custom bounds in a protobuf extension.
The v1 spec excludes that extension, and the Go v2 converter uses the standard
field.
[RW1 field](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/prompb/types.proto#L111)
· [RW2 field](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/prompb/io/prometheus/write/v2/types.proto#L226)

The exporter runs the official assertions and derived queries. Floating-point
aggregation order can vary between runs. It restores the historical numeric
strings for `aggregators.test` lines 187, 191 and 194 and
`native_histograms.test` line 1468, after verifying that the fresh values
agree within a relative tolerance of `1e-14`. The tracked fixture comes
from the historical corrected gzip above. For each derived check it lists
the numeric slots as indices into that directive's decimal strings. The
normalized hash checks every record, including all request and outcome
metadata and the Remote Write payload bytes. The regenerated gzip contains
the normalized JSONL. Receipts record the SHA-256 of the actual gzip used
for each run. [Historical rounding fixture](export_rounding.json)

The pinned semantic hash is reproduced on darwin/arm64. On linux/amd64, Go
does not fuse multiply-add, so 38 directives in `functions.test`,
`histograms.test`, `native_histograms.test` and `subquery.test` differ in the
last bits and `export.py` rejects the result. CI therefore downloads the
arm64 export from the `promql-corpus-3.16.0-126c74ea` prerelease of this
repository and checks its SHA-256 instead of exporting on the runner.

From the repository root, set `ARCHIVE` to the pinned official Prometheus
`v3.16.0` source tarball. A fresh checkout can generate the corpus with
Python 3, Go 1.26.7 or newer, and the dependencies from the archive's Go module.
A populated Go module cache supports offline export with `GOPROXY=off`.
Use `--go /path/to/go` to select a local toolchain. The optional
`--previous-corpus PATH` verifies the sealed original's compressed SHA-256.
[Official source tarball](https://codeload.github.com/prometheus/prometheus/tar.gz/refs/tags/v3.16.0)

```sh
OUT=$(mktemp -d)
CORPUS="$OUT/prometheus-3.16.0-rw2-custom.jsonl.gz"
python3 -B engine/bench/promql/export.py --archive "$ARCHIVE" \
  --output "$CORPUS" --features-output "$OUT/features.json"
cmp "$OUT/features.json" engine/bench/promql/compatibility_features.json
python3 -B engine/bench/promql/compatibility.py --corpus "$CORPUS"
```

From the repository root, set `CORPUS` to the corrected gzip and `BINARY` to a
candidate executable. Use a fresh directory so each command can create its
own receipt. Full replay returns 1 on any upstream diff or block, with the
report saved. The named gate separately returns 1 on a diff or block within
its frozen list. [Engine query API](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/README.md#prometheus-query-api)
· [Roadmap](../../../ROADMAP.md)

```sh
RUN=$(mktemp -d)
python3 -B engine/bench/promql/replay.py --binary "$BINARY" --corpus "$CORPUS" \
  --commitments-only --output "$RUN/commitments.json"
python3 -B engine/bench/promql/replay.py --binary "$BINARY" --corpus "$CORPUS" \
  --output "$RUN/full.json"
python3 -B engine/bench/promql/audit_replay.py --binary "$BINARY" --corpus "$CORPUS" \
  --report "$RUN/full.json" --require-commitments --output "$RUN/audit.json"
```

## What the receipts measure

- **Pass** means all derived checks agree. **Diff** means the fixture was
  accepted and at least one HTTP comparison differed. **Blocked** means a
  write was rejected or its RW2 acknowledgements were short or invalid. The
  write ledger records the first offending load that affects each blocked
  directive. A reset starts a fresh database. The runner executes all checks
  for usable fixtures and aborts on a transport failure.
- The query comparator reads HTTP status and the actual JSON envelope. It
  checks `data.resultType`, response order for ordered vectors and matrices,
  labels, timestamps, numerical values with Prometheus tolerance and
  histogram buckets. It checks the exact text and multiplicity of warnings
  and infos, independent of annotation order. Errors check the HTTP code,
  `status`, `errorType`, message, and absence of diagnostics. The oracle
  exercises instant/range evaluation, including expected execution failures.
  Its HTTP status mapping follows the pinned API implementation. HTTP
  parameter, timeout and cost-limit coverage requires other tests.
  [Pinned API](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/web/api/v1/api.go)
- **Experimental** means at least one derived query requires an opt-in parser
  feature or yields a different expected outcome with one opt-in engine flag
  disabled. The exporter probes experimental functions/aggregators, fill
  modifiers and unquoted UTF-8 parser options separately. It also compares
  delayed name removal and start-timestamp evaluation with each option
  disabled. **Stable** is the complement for this suite. The audit tags all
  directives, including passes and blocked fixtures. A stable query can have
  an RW2 fixture. An otherwise stable operator can have an opt-in-dependent
  diagnostic. Basic duration expressions and extended range selectors
  (`anchored`, `smoothed`) are enabled by default in the pinned release.
  [Suite options](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/promql/promqltest/test.go)
  · [Feature flags](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/docs/feature_flags.md)
  · [Changelog](https://github.com/prometheus/prometheus/blob/e2e28adeee2c5883d000fc82aca6008cfbf7e96d/CHANGELOG.md)

## Earlier runs

| Receipt | Scope | Pass | Diff | Blocked |
| --- | --- | ---: | ---: | ---: |
| `5b8ca3a` sealed original | Stable | 606 | 167 | 1,246 |
| `5b8ca3a` sealed original | Experimental | 8 | 239 | 168 |
| `5b8ca3a` sealed original | Full | 614 | 406 | 1,414 |
| First corrected candidate smoke, binary `dd64167b9c3a…` | 121 named directives | 116 | 5 | 0 |

Historical stable diffs include 84 extended selector cases, 51 duration
expression cases, 22 diagnostic differences, nine HTTP-status differences
and one quoted UTF-8 query. Historical stable blocks were 1,238 native
histogram fixture rejections and eight RW2 rejections. These numbers describe
`verified.json` and the sealed original corpus. Use
`audit_replay.py --archived-receipt --corpus "$OLD" --report
"$OLD_REPORT" --output "$RUN/archived.json"` to reconstruct all per-directive
dispositions when the historical binary is unavailable.

The first corrected smoke executed all 1,254 selected query checks. It found missing
range-sort warnings at `functions.test:738,750` and
`range_queries.test:109,112`, plus missing monotonicity info at
`histograms.test:1068`. Those five directives passed on the November 26
sealed candidate. The original
smoke is at `/tmp/hourwing-promql-first-pass.dudDbxt9/`. Distributed query assembly and read
coverage still need the separate cross-shard acceptance in the roadmap.
Real sender and native histogram lifecycle evidence have their own harnesses.
[Roadmap cluster acceptance](../../../ROADMAP.md)
· [Native histogram lifecycle](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/bench/promql/README.md#native-histogram-lifecycle)

## Benchmark inventory

The formal comparison targets 10M, 50M, 100M active series and controlled
churn. The inventory sources record the existing single-node Linux G2 harness,
frozen reports and their performance metrics. This change executes local
correctness checks and supplies no new performance measurements.
[Harness](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/bench/README.md) · [Stage 1 Linux](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/bench/RESULTS-STAGE1-LINUX.md)
· [November 24 results](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/bench/RESULTS-2026-11-24.md) · [Roadmap](../../../ROADMAP.md)
