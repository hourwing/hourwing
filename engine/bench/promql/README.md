# PromQL conformance

The target is the evaluation suite in Prometheus v3.16.0, revision
`e2e28adeee2c5883d000fc82aca6008cfbf7e96d`. The exporter runs the upstream
fixture parser, test engine, storage, expected-result assertions and derived
instant, range and `@` queries. It uses the same options as upstream
`TestEvaluations`, including its experimental features.

## What runs in CI

The `promql` job in [`check.yml`](../../../.github/workflows/check.yml) downloads the pinned
RW2-custom corpus, checks its SHA-256, validates it with `compatibility.py`, builds the server
binaries and replays all 2,434 directives against the distributed entry point
(`hourwing-tablet-cluster`: three in-process nodes, RF=2). `audit_replay.py
--require-commitments` then rechecks every directive identity, recomputes totals and requires
every group in [compatibility_commitments.json](compatibility_commitments.json) to pass.

## Local replay

Generate the corpus with `export.py` and the pinned Prometheus source tarball, or download the
`promql-corpus-3.16.0-126c74ea` release asset. From the repository root:

```sh
cargo build --release --locked --manifest-path engine/Cargo.toml -p hourwing --bin hourwing-tablet-cluster
python3 -B engine/bench/promql/replay.py --binary engine/target/release/hourwing-tablet-cluster \
  --corpus "$CORPUS" --output "$OUT/full.json"
python3 -B engine/bench/promql/audit_replay.py --binary engine/target/release/hourwing-tablet-cluster \
  --corpus "$CORPUS" --report "$OUT/full.json" --require-commitments --output "$OUT/audit.json"
```

The numerator counts original evaluation directives that pass every derived check; the
denominator is all 2,434 directives in 22 files. Every upstream `clear` starts a fresh database
on an ephemeral loopback port. A rejected fixture blocks later cases using that database until
the next clear. `replay.py` exits nonzero on any rejection or mismatch.
`--commitments-only`, `--testdata` and `--feature-group` replay subsets; `--retry-blocked-audit`
reruns the blocked cohort of an earlier audit.

The comparison checks HTTP status, errors, result types, labels, timestamps, values,
histogram buckets, ordering where required and diagnostic messages. Floating-point values use
the upstream numerical tolerance. The official suite does not exhaust the language grammar or
HTTP parameter combinations.

Replay-tool unit tests: `python3 -B -m unittest discover -s engine/bench/promql -p '*_test.py'`.
`experimental_diff_test.py` needs the pinned Prometheus source under `.hourwing/` and fails
without it.

## History

[compatibility.md](compatibility.md) records the November 2026 milestones. Those runs used the
removed single-node server and its sender, recovery and native-histogram harnesses; the
scripts remain in Git history at commit `29416b9`.
