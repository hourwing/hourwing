# Structured Logs and Fuzzing

- **Date**: 2026-12-13
- **Code**: working tree on top of `2b73319`, uncommitted when measured; committed together with this report.
- **Environment**: Apple silicon (arm64) macOS laptop with other workloads running. The log run used a debug build of a loopback 3-process RF=2 product cluster with 32 tablets. Fuzzing used release builds instrumented for libFuzzer.
- **Verdict**: Ships. Every server event now goes through `tracing` as a text or JSON line with named fields. A planned stop of the control-plane leader can be followed from the logs alone: the departure, the replica changes, the leadership handoff and the new leader's term. With the new default filter, OpenRaft's per-retry replication warnings are gone, the three nodes logged one line in 26 seconds of steady writes once placement was balanced, and a misspelt filter stops the process instead of silencing it. Three fuzz targets ran for a minute each without a finding. Cross-process spans and lease-decision logs are still missing.

## 1. What Changed

- **One logging path**: the `hourwing` binary, gateways and the development cluster install a `tracing` subscriber that writes to stderr without colours. OpenRaft's events go through the same subscriber. The 30 `eprintln!` calls in `hourwing-cluster` became events with fields, such as `departure finished ms=547`, `handed Raft leadership successor=2`, `leading the control plane term=2 epoch_change_wait_s=6.8 storage_last_heard=...` and `tablet repair failed tablet=7 error=...`. Command-line errors before start-up keep the plain `hourwing: ...` form.
- **Formats**: text lines are `TIMESTAMP LEVEL target: message key=value`. `--log-format json` (or `HOURWING_LOG_FORMAT=json`) writes one JSON object per line with `timestamp`, `level`, `target`, `message` and the fields at the top level.
- **Filters**: `--log-level` (or `HOURWING_LOG`) takes a default level and `target=level` pairs. The default is `info` with `openraft::replication` and `openraft::engine::handler::replication_handler` at `error`: OpenRaft retries replication to an unreachable voter several times a second and warns on every attempt, while its heartbeat log already reports the first failure and the recovery. `tracing` reads a bare word that is not a level as a target to trace at every level, so `HOURWING_LOG=inf` would have turned every other log line off, and an empty entry (`info,`) as "trace everything". Both now stop the process with exit code 2.
- **Fuzz targets** ([`engine/fuzz`](../../engine/fuzz/README.md)): `remote_write` decodes Remote Write 1.0 and 2.0 bodies, raw and as Snappy blocks, re-encodes every decoded series and checks that labels and sample bits survive, and checks that an accepted native histogram encodes to the length `sample_len` predicts and answers bucket and quantile queries. `remote_read` decodes read requests. `promql` parses expressions, durations, numbers and matcher regular expressions with a dictionary of PromQL tokens. The crate is outside the engine workspace, so stable builds never compile it. The [Fuzz workflow](../../.github/workflows/fuzz.yml) runs each target for five minutes twice a week and on demand, keeps the corpus between runs and uploads failing inputs.

## 2. Correctness Checks

- **Workspace**: `cargo test --workspace` ran 712 tests with no failures. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean, and the fuzz targets pass `rustfmt --check`.
- **Unit tests** in `logging.rs` check flag and default precedence, per-target levels (including the two OpenRaft replication targets at `error` and the rest of OpenRaft at `info`), whitespace in filters, and that an unknown format, a misspelt level, an empty entry and an unknown level after `=` are refused.
- **Process checks**: `--log-level inf` and `HOURWING_LOG='info,'` exit with code 2 and name the bad entry. `--log-format json --log-level ' warn , hourwing_cluster = info '` starts and writes JSON lines that parse one by one.
- **Callers**: the multi-process tests read the leadership successor from `successor=`, and the PromQL replay harness reads the bound port from `HTTP API listening addr=`.
- No peer protocol, Raft command or disk format changed, so TLA+ and the G6 fault matrix were not rerun.

## 3. Logs Around a Planned Leader Stop

`bench/product-path/failover-probe.py <debug build> <dir> leader 2 stop` stops the control-plane leader with `SIGTERM` 10 seconds after six writers start, restarts it 2 seconds after it exits and keeps writing for 45 seconds. The run acknowledged all 3,872 writes, refused none and ended with 32 balanced pairs.

| Filter | Lines, all nodes | OpenRaft replication warnings | Warnings in the stop's second | Lines after rebalancing (26 s) | Longest line |
| --- | ---: | ---: | ---: | ---: | ---: |
| `info` (earlier run of the same probe) | 256 | 30 within 3 s of the stop | — | — | 2.5 KB |
| Default | 245 | 0 | 36 | 1 | 2.5 KB |

- **Sequence on the stopping leader**: `HTTP API stopping`, `reconfiguring tablets` with 10 interim replicas and then 11 promotions, `installed tablets` (retained copies), `departure finished ms=547`, then `handed Raft leadership successor=2`. Node 2 logs `installed tablets` for its new secondaries and primaries and `leading the control plane term=2 epoch_change_wait_s=6.8`. After the restart node 2 logs `reconfiguring tablets changes=3 tablets: 3 returns` and the returning node logs the primaries and secondaries it takes back.
- **Noise left**: in the second of the handoff, node 3 logged 28 `tablet repair failed` warnings, one per tablet whose coverage report met `control plane node is not leader` or `quorum unavailable`. Shutting the three processes down at the end of the probe added 15 warnings for refused enrollment connections and one OpenRaft `failed to report metrics ... watch channel closed` error. Each OpenRaft start logs its whole state in one 2.5 KB `startup begin` line.

## 4. Fuzzing

Each target ran for 60 seconds from an empty corpus on the laptop, built with stable Rust 1.88 and cargo-fuzz's sanitizer-coverage flags passed by hand, so without AddressSanitizer. The workflow runs cargo-fuzz on nightly with its defaults, which include AddressSanitizer.

| Target | Executions | Coverage counters | Findings |
| --- | ---: | ---: | ---: |
| `remote_write` | 12.66 M | 1,245 | 0 |
| `remote_read` | 21.08 M | 291 | 0 |
| `promql` (with `promql.dict`) | 0.63 M | 6,676 | 0 |

## 5. Limits

- Spans do not follow a write or a query across processes, and the leader does not log lease grants and denials. Both are open in the [roadmap](../../ROADMAP.md).
- Followers log a leader change once per affected tablet; folding those into one line per repair pass would remove most of the warnings in Section 3.
- One minute per target finds shallow crashes only. The scheduled runs accumulate a corpus, but coverage-guided fuzzing does not replace the protocol and fault tests.
- Log messages, fields and targets are not a stable interface ([compatibility policy](../compatibility.md#http-api)).
