# Contributing to Hourwing

Thank you for your interest in contributing to **Hourwing**!

## Core Engineering Principles

Hourwing is a Prometheus-compatible time series database with single-node and cluster modes built around strict durability, isolation, and compatibility invariants:

1. **Durability by mode**. Preserve one local WAL sync before acknowledgement in [single-node mode](docs/configuration.md#single-node-mode) and both replica syncs in [cluster mode](docs/configuration.md#5-durability--fail-closed-contract). Never downgrade a cluster to one replica or weaken PacificA replication, fencing epochs or read watermarks for performance.
2. **100% Prometheus 3.16.0 PromQL Compatibility**: Every query-engine optimization must preserve all 2,434/2,434 Prometheus 3.16.0 compliance replay tests (0 diffs, 0 blocked).
3. **Tenant Isolation (`RouteKey`)**: Per-tenant data, compaction, and query execution must remain strictly isolated so a 10× noisy-neighbor surge stays within the `≤ 1.10×` latency gate.
4. **Strict Safety in M1 Distributed Crates**: Core distributed storage and cluster crates (`hourwing-cluster`, `hourwing-pacifica`, `hourwing-router`, `hourwing-tablet-contract`, `hourwing-tablet-store`) enforce `#![forbid(unsafe_code)]` and `#![cfg_attr(not(test), deny(clippy::unwrap_used))]`. Do not introduce new `unsafe` blocks or unchecked panics on untrusted request paths in other workspace crates (`hourwing-promql`, `hourwing-remote`, `hourwing-encoding`, `hourwing`).
5. **[Design for high cardinality under a memory budget](docs/design-proposals/high-cardinality.md)** by keeping resident work proportional to the active workload and the node's budget. When reviewing a new index, queue or cache, identify what grows with historical identities, what can be evicted, and how a cold miss or restart recovers the same answer. For changes to these paths, compare fixed and rotating IDs at equal active load and report actual memory, backlog and tail latency.

## Development Workflow

### Prerequisites

- Rust `1.88.0` (pinned via `engine/rust-toolchain.toml` and `engine/Cargo.lock`)
- Optional: Docker (`docker compose` v2+) for the 3-node local cluster quickstart

### Running Checks Locally

Run the full repository verification script (formatting, clippy with `-D warnings`, and the full workspace test suite):

```bash
./tools/check.sh
```

Or run targeted commands inside `engine/`:

```bash
cd engine
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

### Submitting Changes

1. Open an issue or discussion describing the bug fix, optimization, or RFC.
2. Keep pull requests focused, accompanied by unit/integration tests and (for performance changes) repeatable before/after benchmark numbers on identical hardware.
3. Ensure formatting, clippy, and all tests pass cleanly before requesting review.

## License

By contributing to Hourwing, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
