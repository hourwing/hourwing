# Hourwing Engine

Rust workspace for the single-node and cluster modes of Hourwing. User-facing setup is in the
[project README](../README.md) and the [configuration reference](../docs/configuration.md);
this page is for contributors.

## Crates

| Crate | Contents |
|---|---|
| `hourwing` | Server binary (`hourwing`: single node, cluster node, stateless gateway, single-process development cluster, `start` / `join` / `status` CLI) and the `hourwing-tablet-cluster` replay binary |
| `hourwing-cluster` | Embedded OpenRaft control plane, PacificA runtime, peer RPC, Prometheus HTTP server, PromQL pushdown, metadata quorum, self-monitoring, deterministic multi-node simulation |
| `hourwing-tablet-store` | Shared group-commit WAL, L0 multi-scope parts, L1+ per-scope parts with columnar sample pages, part page-index cache, adaptive compaction, manifest, retention, committed-only read views; `examples/codec_report.rs` |
| `hourwing-tablet-contract` | Tablet engine contract types and invariants (`OriginSeq`, `ReadWatermark`, fences, series directory, label inverted index), sans-IO traits |
| `hourwing-pacifica` | Sans-IO PacificA replication state machine and seeded fault simulator |
| `hourwing-router` | `RouteKey` parsing, auth policy, macro-segment shuffle sharding, node batch splitting, quotas |
| `hourwing-promql` | PromQL parser, read planner, evaluator, and pushdown partials |
| `hourwing-remote` | Remote Write 1.0/2.0 protobuf, Remote Read, Snappy, OTLP metrics and exemplar decoding |
| `hourwing-encoding` | Varints, lossless decimal, integer run codecs (delta-of-delta), byte-aligned XOR |
| `hourwing-faultfs` | Filesystem boundary: `RealFs`, `FaultFs` (error injection), `CrashFs` (crash images) |
| `hourwing-loadgen` | Benchmark generator, ordered replayer, fixed-rate query driver, null sink, verifier |

## Build and test

The toolchain is pinned by `rust-toolchain.toml` (1.88.0). The repository gate is
[`tools/check.sh`](../tools/check.sh) (`fmt`, `clippy -D warnings`, workspace tests). From `engine/`:

```bash
cargo build --release
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Some tests bind `127.0.0.1`; run them outside sandboxes that block loopback networking.

## Choosing a local mode

Use [`hourwing start --single-node`](../docs/configuration.md#single-node-mode) for one process with one copy. Use [`hourwing start`](../docs/configuration.md) for a managed cluster on one host. The manual cluster below and the in-process development cluster both exercise replication. Use a separate directory for each mode.

## Local three-process cluster

The `hourwing` binary runs one tablet node per process. Give all three processes the same
manifest and a peer TLS identity from the same CA. The manifest has a cluster name, a
power-of-two tablet count, and three distinct peer addresses:

```json
{"cluster":"local-tablet","tablets":32,"peers":{"1":"127.0.0.1:19301","2":"127.0.0.1:19302","3":"127.0.0.1:19303"}}
```

Create the identities with `target/debug/hourwing cert --out tls`, which writes a private CA and
`tls/node-1` to `tls/node-3` plus `tls/gateway`. Use a separate disk directory and client
listen address per node. On first boot of a new cluster, start nodes 1–3 with
`--tablet-bootstrap`; reopen later without it, using the same manifest, ID and directory.

```sh
target/debug/hourwing --tablet-cluster-dir /tmp/hourwing-1 \
  --tablet-config tablet.json --tablet-node 1 --peer-tls-dir tls/node-1 \
  --tablet-bootstrap --listen 127.0.0.1:19201 --threads 2
```

The client bind defaults to loopback. Peer addresses accept loopback and private addresses.
Peer traffic is TLS 1.3 with mandatory client certificates; each side checks the other's node
identity, so a request cannot claim another sender. Remote Write and PromQL use the normal
`/api/v1/write` and `/api/v1/query` endpoints, including `/r/<route_key>`.

The three-process regression runs in the default Cargo suite. To keep its disks and logs:

```sh
HOURWING_PRODUCT_TEST_DIR="$(mktemp -d)" CARGO_BUILD_JOBS=1 \
  cargo test --locked -j 1 -p hourwing --test tablet_product -- --nocapture
```

It kills the current Raft leader, exercises tablets with both replicas online, restarts the
old leader from its original disk, and checks snapshot catch-up plus reads and writes through
both client entrances.

The manifest accepts optional `cardinality_quotas` (per exact RouteKey under `scopes`, per
namespace under `tenants`) and `route_key_shared_k` (how many of the 32 shared
macro-segments a new RouteKey writes to; default four). Use identical settings on every node.
See the [configuration reference](../docs/configuration.md) for the full schema.

This mode uses static placement. Automatic replica replacement, migration and machine-failure
acceptance are later work. Cross-process reads transfer bounded raw rows from the requested
time window to the query coordinator.

## Single-process development cluster

`hourwing --tablet-cluster-dir DIR` without `--tablet-config` runs three in-process nodes and
eight tablets under one directory (`--tablet-nodes`, `--tablet-count`). The
`hourwing-tablet-cluster --data-dir DIR` binary is the same runtime with replay-friendly flags.
With `--listen 127.0.0.1:0`, both print the bound address on their
`HTTP API listening addr=...` stderr line.

## PromQL conformance

The [conformance suite](bench/promql/README.md) replays the Prometheus 3.16.0 evaluation corpus
against the distributed entry point (`hourwing-tablet-cluster`) and audits every directive.
[Compatibility report](bench/promql/compatibility.md)
