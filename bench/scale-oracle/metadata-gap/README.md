# Metadata time-range diagnostic, no benchmark

Each cell is a separate isolated empty backend pair ingesting its own exact two-record
trace. Never mix cells. The only difference between traces is the retired r0 sample's
timestamp: 00:01:00 UTC on the query day, or 23:59:00 UTC on the previous day. r1
has one point at 00:07:00 UTC. Freeze evaluations at epoch seconds 1795133220.
Data is synthetic, using all 17 Phase0 labels and the original gauge name. This is not a
canonical 10M scrape trace. To run later, pick a test time falling within backend
retention, or move the whole fixture by the same **integer UTC days**, re-freeze and
record the replacement hashes and time bounds; do not shift one backend only.

Use existing querybench JSON entry point with -manifest-in querybench-manifest.json
(kind, path, URL-values arrays; exact case IDs). Do not start any server from this
fixture. Capture both backends' raw successful complete envelopes independently,
join on cell + case ID, and compare unordered canonical sets to expected-sets.json
as well as one another. This sidecar does not add verification to querybench itself.
Strip envelope only after rejecting HTTP errors, warnings, partial, duplicate and
truncated output. Separate intentional policy mismatch from corruption. The runner's
cross-backend comparator alone cannot certify identical-but-wrong outputs.

- Phase0: label-values-broad, label-values-filtered, label-names, series-exact.
  The first two project one unchanged entity ID, the third 17 unchanged names, and
  series-exact selects r1: all are positive controls and disguise the metadata gap.
- Probes: diag-series-any-revision, diag-series-retired-r0, diag-revision-values;
  not added to the Phase0 benchmark mix. For the first probe, exact sample windows
  predict r1 in both cells; pinned CardinalDB catalog source predicts r0+r1 in
  both; pinned VM per-day policy predicts r0+r1 only in same-day, r1 in previous-day.
- Predictions are conditional on retention, visibility, correct day-index settings,
  exact captured request and absence of other writers. No live result. Do not run
  querybench's timing phase or report ranked percentiles for this tiny semantic
  fixture or for any incongruent semantics.

Source: Phase0 pinned query-mix.yaml; CardinalDB pinned engine/crates/cardinaldb/src/http.rs
327–379 and cdb-engine/src/store.rs 822–829; VM documented UTC-day APIs and pinned
lib/storage/index_db.go 607–638, 1057–1089, 2129–2143; querybench workload.go
19–24/111–122 and README 117–127, historical branch `codex/cx-querybench-fix`. Its [archived source](https://github.com/hourwing/hourwing/tree/c17a92d21bc662d2ebef69c1308afefa6f3f9404/tools/querybench) contains the replay tool.
