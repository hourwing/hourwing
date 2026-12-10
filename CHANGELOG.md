# Changelog

All notable changes to Hourwing will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased] — v0.1.0 Pre-Release

### Added
- **Strong-Durability Distributed Tablet Engine (`#![forbid(unsafe_code)]`)**: Embedded OpenRaft control plane + PacificA RF=2 primary-backup replication requiring synchronous dual-replica shared WAL `fdatasync` before HTTP 204 ACK, fail-closed when under-replicated.
- **Single-Binary Role Separation**: `--role=all`, stateless `--role=gateway` (zero disk), and dedicated `--role=storage` modes.
- **PromQL 3.16.0 Official Eval Corpus**: 2,434 / 2,434 passing tests (0 skipped, 23,312 assertions), distributed local pushdown for `sum()` / `rate()` / `increase()`, and exponential + custom-bucket native histograms (Remote Write 1.0 & 2.0).
- **RouteKey Multi-Tenant Isolation**: Physically isolated per-scope L0 sections, single-scope L1 parts, and independent adaptive compaction via `/r/<tenant>`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`.
- **Crash-Safe Live Retention TTL**: `--retention-period` / `cluster.json` `retention_period` with manifest-atomic L0/L1 expiration and bounded L1 merge spans.
- **Built-in Self-Monitoring & Native CLI**: Isolated `hourwing-internal` self-monitoring tenant, `/api/v1/status/cluster`, and zero-dependency `hourwing status` CLI.
- **Docker Compose Local Evaluation Kit**: 3-node RF=2 cluster + Prometheus + Grafana under `deploy/docker-compose/`.

### Fixed
- Replaced unmaintained `im 15.1.0` / `sized-chunks 0.6.5` collections in `hourwing-tablet-contract` and `hourwing-tablet-store` with pure-`std` copy-on-write structures (`StagingRows`, `RetryLedger`, `DirtyDefinitions`) to eliminate `Chunk::split_off: index out of bounds` panics under continuous maintenance and WAL pipelining.
