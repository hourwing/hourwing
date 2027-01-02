# <img src="deploy/docker-compose/console/brand/hourwing-mark.svg" width="36" alt=""> Hourwing

**Hourwing is an open source time series database for high-cardinality Prometheus workloads with frequent series churn.** Written in Rust, it runs as a single node or a cluster using the same binary. Write metrics with Prometheus Remote Write or OpenTelemetry and query them with PromQL.

English | [简体中文](README.zh-CN.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![CI](https://github.com/hourwing/hourwing/actions/workflows/ci.yml/badge.svg)](https://github.com/hourwing/hourwing/actions/workflows/ci.yml)
[![Rust 1.88.0](https://img.shields.io/badge/Rust-1.88.0-0b6856.svg)](engine/rust-toolchain.toml)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0%20Eval-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/README.md)
[![Deployment](https://img.shields.io/badge/Deployment-Single%20node%20%7C%20Cluster-0b6856.svg)](docs/configuration.md)

[**Local console & PromQL**](#docker-compose-with-the-console) · [Run locally](#quickstart) · [Shared-cluster comparison (2026-12-30)](https://hourwing.com/?lang=en#cluster-comparison) · [10M-series test (single-host)](docs/evidence/2026-12-18-w1-churn-baseline.md) · [Scale-out (single-host)](docs/evidence/2026-12-12-online-scale-latency.md) · [Documentation](docs/README.md) · [Product progress](https://hourwing.com/roadmap/?lang=en)

---

## Quickstart

Start a local cluster with the [native binary](#cluster-start-on-one-host-and-add-nodes), or use [Docker Compose](#docker-compose-with-the-console) for the local native console (`http://localhost:18381/console/`) and Grafana. Choose [single-node mode](#single-node-one-process-with-one-copy) for one local copy. Start a cluster if you need replication or plan to add nodes.

### Cluster: start on one host and add nodes

Run the [binary built from source](#building-from-source) in the foreground. If you plan to add **other machines**, set a reachable private `--peer IP:PORT` on the **first** start. The default peer addresses stay on loopback.

```bash
hourwing start --dir ./hourwing-data --wide-tenant large
```

In another terminal in the same directory, wait for `Hourwing ready`, then inspect the cluster or add a fourth local storage process.

```bash
hourwing status
hourwing join --cluster ./hourwing-data --node 4
```

This starts three storage processes, one gateway and 64 tablets. Use `http://127.0.0.1:9201/r/large/api/v1/write` and `/r/large/api/v1/query` throughout expansion. Repeat with node 5, then 6. Stop with Ctrl-C and restart with `hourwing start --dir ./hourwing-data`. Both replicas and all three voters initially share one host. Losing that machine takes the cluster offline. See [joining another machine](docs/configuration.md#add-a-storage-process-on-another-host) for credentials and network setup.

To move a local cluster, follow the [offline backup and restore guide](docs/offline-backup.md) (or run `python3 -B tools/backup/offline.py --help` from an unpacked release archive). Stop all processes before copying. Store the backup securely because it includes private keys. See [memory targets](docs/configuration.md#process-memory-targets) for query limits and how to measure temporary index pages.

### Single node: one process with one copy

For an evaluation or a small installation that accepts a single copy of the data, run one process instead:

```bash
hourwing start --single-node --dir ./hourwing-single
```

It keeps the only replica of every tablet and requires only local WAL durability (no second replica; a fresh write syncs its data and commit records locally, while an exact retry can reuse an in-window receipt without appending), so **losing this disk loses acknowledged writes**. `hourwing status` prints a warning. The directory can never join or become a cluster. See [single-node mode](docs/configuration.md#single-node-mode).

### Docker Compose with the console

> If you want to keep a running Hourwing cluster while trying a fresh setup, use a [separate Docker environment](deploy/docker-compose/README.md#try-a-second-copy).

1. **Start the local cluster.** Start Docker and check that `docker info --format '{{.ServerVersion}}'` prints a version number.

   ```bash
   git clone https://github.com/hourwing/hourwing.git
   cd hourwing/deploy/docker-compose
   docker compose up -d --build --wait
   ```

   The first run downloads images and compiles Hourwing. This checkout includes the native console files, and Compose waits for both the console and Grafana to be available.

2. **Open the two interfaces.** Use the [native console](http://localhost:18381/console/) to view cluster nodes and run queries. Use the [Grafana dashboard](http://localhost:3000/d/hourwing-overview) to see metrics after Prometheus collects its first samples.

3. **Check the first query.** Open [PromQL](http://localhost:18381/console/#query) to run `hourwing_self_up`. After the first scrape, expect four rows with a value of `1`, one for the gateway and three for storage. Open **Overview** to check node load and select a tablet to inspect both replicas.

To manage the local Grafana, open the [sign-in page](http://localhost:3000/login). The initial username and password are both `admin`. After changing the password, go to **Connections → Data sources** to find the preconfigured Hourwing data source.

Run `docker compose stop` when you're done. See the [Docker Compose guide](deploy/docker-compose/README.md) for port conflicts, connecting your own Prometheus, and testing replication and failover.

---

## Why Hourwing?

Every rollout brings new pods and label sets. Keeping a year of history should have little effect on the cost of a dashboard showing the last five minutes.

Our [design goals for churn](docs/design-proposals/high-cardinality.md#four-design-goals) are to grow history on disk, size memory to the active working set, reuse local index numbers and keep query work tied to the requested range. The label index [reuses local numbers](docs/evidence/2026-12-15-index-generations.md), [merges sealed generations into paged anonymous runs](docs/evidence/2026-12-15-label-pages.md) and prunes parts outside the requested range with complete slot-local time bounds. Sustained 144-round fixed and rotating ID runs stayed within the 64 MiB tail RSS band (`51.7 / 51.8 MiB`) across four restarts ([long-history report](docs/evidence/2026-12-13-long-history.md)).

### Shared-cluster comparison (2026-12-30)

The latest independently verified comparison ran on a shared Linux Kubernetes cluster (Burstable QoS, five worker nodes: three storage, one frontend and one load generator; RF=2; 200,000 active series, client-paced at 20,000 samples/s; three alternating pairs) between Hourwing dev build `6ac49a7c` and VictoriaMetrics `v1.159.0-cluster`, with no overall ranking. Under that workload, Hourwing used less steady memory and had lower median latency on a grouped range sum while keeping synchronous dual-replica `fdatasync` over mTLS, whereas VictoriaMetrics had smaller net disk growth (without an equivalent active WAL) and lower latency on label, regex and series metadata lookups with in-memory acknowledgement, asynchronous persistence and plaintext TCP. Paced writes are unranked and do not measure peak ingest capacity; write latency, native `rate()` queries (whose results differed) and CPU are unranked; readback checked a deterministic 200-series sample per run. See the [shared-cluster comparison](https://hourwing.com/?lang=en#cluster-comparison) ([中文](https://hourwing.com/?lang=zh#cluster-comparison)) for full caveats and expandable details; these shared-cluster results do not satisfy the independent-host `M1-G7` or `M1-G8` gates in [ROADMAP.md](ROADMAP.md#independent-host-validation).

### Single-host measurements

[Three separate historical tests (2026-12-18–20)](docs/evidence/2026-12-18-w1-churn-baseline.md) ran on one 48 GiB host with earlier builds. Hourwing used three processes and two replicas. Each row describes a different single-host workload and is archived by date separately from the 2026-12-30 shared-cluster run.

| Test | Workload | Result |
| --- | --- | --- |
| Series audit | 10 million active series, two points each | **2.10 GiB** steady RSS across the cluster. Individual process peaks summed to **4.21 GiB**. All 20 million points matched both before and after restart. |
| Retained history (10×) | 200,000 active series, retired series from 200,000 to 2 million | Archived 2026-12-20 single-host result from historical build SHA-256 `f477c8fa…`. It does not represent current preview acceptance. 3-pair median steady storage RSS grew **+7.06%** for same-day history and **−0.11%** across days (`≤ 10%` is an optimization target). Warm/cold candidate growth was **0.000%**, part-page read growth **+0.86% / −0.59%**, warm old-generation label probes **0.000%**, and cold fixed-window Q1–Q3 p99 growth **≤ +8.71%**. |
| New series | **80,000 new series/s** at the highest rate tested, two minutes per run | All eight batches met their 15-second deadlines in each of three runs. |

In the linked historical records, VictoriaMetrics `v1.158.0-cluster` storage-process RSS grew **+164.7%** (same-day) and **+137.5%** (across-day) on pair 2 of the 2026-12-20 runs, and **+156.28%** / **+152.05%** as 3-pair medians on the separate 2026-12-19 baseline (not combined across dates). The table above is archived historical single-host data only. Current preview validation on this workload remains open, and fixed-window queries with long retained history have not yet met all targets. For retained-history memory (B1), paired evaluation against VictoriaMetrics `v1.158.0-cluster` compares two storage-process steady-RSS metrics in both same-day and across-day runs—median 10×/1× growth and median 10× steady RSS per active series—both of which must be lower beyond measurement noise, while keeping `≤ 10%` growth as an optimization target. Both systems kept two copies. Hourwing waited for both WALs to sync to disk. VictoriaMetrics could acknowledge before disk sync.

An earlier [backfill test](docs/evidence/2026-12-16-replica-memory.md) compared write-time memory, scratch writes and throughput across two Hourwing builds.

### Using Hourwing

- **Keep your dashboards.** Use Prometheus Remote Write or [OTLP metrics](docs/configuration.md#8-otlp-metrics--exemplars). Check [PromQL conformance](engine/bench/promql/README.md) and [range queries during ingestion](docs/evidence/2026-12-15-promql-p0.md) separately.
- **Share a cluster across products.** Use [tenant and product scopes](docs/configuration.md#routekey-extraction-precedence) and cardinality limits. Start with three storage nodes and [add one at a time](docs/configuration.md#online-storage-expansion). Active series move with their history.
- **Follow an entity through time.** Today, exemplars link metrics to external traces. The [long-term design](docs/design-proposals/entity-correlation-and-open-collectors.md) connects observations across domains through the relationships that held at the time. A metrics deployment needs no entity catalog.

### Durability & Verification Boundary

| Deployment | Write acknowledgement | Failure boundary |
| --- | --- | --- |
| [Single node](docs/configuration.md#single-node-mode) | Fresh writes sync the data and commit records to the local WAL. There is no second copy. | Losing that disk loses acknowledged writes. |
| [Cluster](docs/configuration.md#5-durability--fail-closed-contract) | For each affected tablet, both replicas sync the WAL and the primary commits. Remote Write returns `204` after verifying the write receipts. | Two replicas on one host cannot protect against host loss. |

- Fresh cluster writes fail closed (`503`) if a second durable copy is unavailable. An exact retry can reuse a retained commit receipt while routing still marks the replica healthy, without rechecking the secondary. Try the [interactive illustration](https://hourwing.com/?lang=en).
- [Bounded model checking](specs/tla/README.md) covers specific failure scenarios. The [failure trials](bench/product-path/failover-probe.py) cited here used three processes on one host. They cannot establish resilience to host loss, disk loss or failures of the network between hosts.

The first developer preview is in preparation. Each report covers a specific build and workload.

- **Upgrades and recovery**. See the [compatibility policy](docs/compatibility.md), [replica return](docs/evidence/2026-12-13-planned-return.md), [rolling restarts and slow disks](docs/evidence/2026-12-13-rolling-upgrade.md) and [local Kubernetes expansion](docs/evidence/2026-12-12-helm-elasticity-on-kind.md). Testing upgrades between releases requires a previous release.
- **Failures and operations**. On one Linux host, [power cuts, network partitions and a slow disk](docs/evidence/2026-12-13-single-host-failure-gate.md) lost no acknowledged writes. Operators can [revoke a node or gateway certificate](docs/evidence/2026-12-13-certificate-revocation.md) without restarting the cluster.
- **Metrics and traces**. An [OTLP comparison](docs/evidence/2026-12-13-otlp-and-exemplars.md) checked the same inputs against Prometheus 3.17. The current engine persists only [accepted exemplars](docs/configuration.md#8-otlp-metrics--exemplars) alongside samples in the WAL and data files (invalid or over-budget exemplars are dropped and counted rather than persisted). The links survive restart. Full traces live in an external backend.
- **Resource use**. The [shared WAL report](docs/evidence/2026-12-15-engine-performance-and-catalog.md) records a single-writer case that missed its target. The [disk comparison](docs/evidence/2026-12-13-product-path-disk-bytes.md) distinguishes catalog data packs from the full catalog including retry records.
- **Limits**. Clusters use two replicas. [Configurable replication](docs/design-proposals/ingestion-and-durability.md#proposed-local-wal-policy) remains a proposal. Experimental tenant scheduling is off by default. Its latency isolation target remains unverified in this preview and is deferred to a later phase.

#### What clients see during cluster failures

| Response | Cause | What to do |
| --- | --- | --- |
| Write `503` or other `5xx` | `503` can mean an admission timeout, a primary handoff or a missing replica, lease or receipt. | Treat the outcome as uncertain. The write may have committed on all, some or none of the tablets. Use the retry rules below. |
| Client timeout or disconnect | The server can keep writing after the connection closes. | Treat the outcome as uncertain, just as for `503`. |
| Write `408` from Hourwing | The server timed out reading the body. This attempt never reached ingestion. | Check the upload and resend the original request. |
| Remote Write `429` at ingress | A sample or byte rate limit rejected this attempt before dispatch. | Slow down before retrying. |
| Write `429` on storage | A tablet hit an active-series or new-series limit, or identity paging paused for new or unverified series. The entire tablet batch can fail, including existing series. Other tablets in the same request can still commit. | Do not assume the whole request was unwritten, and follow the retry rules below. Top contributors in a write-quota `429` reply come from that product's primary tablets on the rejecting node and may point to a different tablet than the one that hit the limit. Check `/api/v1/status/cardinality` for cluster-wide quota pressure. For a paging pause, check disk space and `hourwing_identity_page_failures_total` and wait for recovery. Raising quotas will not clear it. |
| Write `400`, `413` or `415` | Malformed or oversized request, unsupported encoding or media type. | Correct the request before resending. |
| Query `429` | Too many concurrent queries for the tenant. | Reduce tenant concurrency. |
| Query `503` | A coverage gap prevents a complete answer, global concurrency or shared memory (`query_memory`) is exhausted, or the query timed out. | Reduce load, narrow expensive queries and back off. For gaps, run `./hourwing status --json` from the extracted native archive root (add `--bearer-token-file /path/to/admin.token` in strict mode). Check `primary_caught_up` and `secondary_caught_up` in `data.tablets[]` and wait for coverage. `/-/ready` can still return `200`. |
| Query `422` (`cost_limit`) | The query exceeds a sample, series or memory budget. | Narrow the query or its time range. |

**Remote Write retries.** Back off and resend the whole request with the same tenant and product route, protocol, timestamps and byte-for-byte identical compressed body, including on `429`. Each tablet deduplicates exact retries while it retains the receipt (defaults of `600 s`, `65,536` entries and `8 MiB`). Capacity can evict them earlier. After eviction, expiry, repacking or recompression, a retry can overwrite a later correction at the same timestamp. If that is possible, check the stored values first.

**Remote Write 2.0 `429`.** `X-Prometheus-Remote-Write-Samples-Written`, `X-Prometheus-Remote-Write-Histograms-Written` and `X-Prometheus-Remote-Write-Exemplars-Written` count confirmed floats, histograms and exemplars for this attempt. All three are zero for an ingress rate refusal. Zero applies only to that type on this attempt. A previous timed-out write may have committed. Counts cannot identify failed points, so do not split retries by count. A concurrent storage or receipt verification failure can produce `503` without counts. Check Prometheus' `retry_on_http_429` setting before relying on automatic retries.

**OTLP/HTTP.** On `200` check `partial_success.rejected_data_points` (JSON `partialSuccess.rejectedDataPoints`) for conversion losses. An error on one chunk can leave earlier chunks committed. Retry identity and receipt limits apply per converted chunk. Check for conflicting updates before replaying the request.

The default crash detection interval is `8 s`. Recovery can take longer and requires a quorum, an eligible replacement and valid leases. See the [fail-closed contract](docs/configuration.md#5-durability--fail-closed-contract).

### Online expansion under load

On 2026-12-12, historical revision `0aa1d76` ran in release mode on one Apple M4 Pro with 48 GiB of memory. The probe wrote the same 200,000 active series every five seconds and ran two dashboard queries per second while adding one storage process at a time.

| Stage | Write p99 | Query p99 | Replica pairs verified |
| --- | ---: | ---: | ---: |
| 3 nodes | 125.51 ms | 75.84 ms | 64 / 64 |
| 3 → 4 | 135.31 ms | 76.28 ms | 64 / 64 |
| 4 nodes | 182.24 ms | 97.14 ms | 64 / 64 |
| 4 → 5 | 431.37 ms | 195.84 ms | 64 / 64 |
| 5 nodes | 431.46 ms | 358.60 ms | 64 / 64 |
| 5 → 6 | 909.23 ms | 542.06 ms | 64 / 64 |
| 6 nodes | 354.33 ms | 292.92 ms | 64 / 64 |

Across the three joins, write p99 was **909.23 ms** and read p99 was **542.06 ms**. Of 26 scheduled cycles, 0 missed the deadline. No read or write requests failed. All 5,600,000 acknowledged samples matched on readback, including two warm-up cycles.

Offered load was fixed at 40,000 samples/s on a single host. Each stage had fewer than 100 requests of each type, so each stage’s p99 is its maximum. Neither this single-host 3→6 run nor the 2026-12-30 shared-cluster comparison (five worker nodes, three storage, RF=2) satisfies the independent-host `M1-G7` (10M series, power-loss recovery) or `M1-G8` (3→6 hosts) gates. [Reproduce the run](docs/evidence/2026-12-12-release-expansion.md) · [Raw measurements](docs/evidence/2026-12-12-release-expansion.json)

---

## Core Capabilities

- **High-cardinality series directory & churn governance**. Tablets pack series IDs and labels into [read-only anonymous paged runs](docs/design-proposals/high-cardinality.md#temporary-pages-in-the-product-engine) with complete slot-local time-bounds pruning and a writable tail for new series. [`GET /api/v1/status/cardinality`](docs/evidence/2026-12-20-w8-churn-governance.md) and the `#governance` console page report Top-N active series, new-series rates, and changing-label churn attribution per tenant, product, metric and label. See the linked report for dated single-host write-overhead measurements. Actual overhead varies with workload and is not guaranteed to match historical figures. The console supports 5-, 15- and 60-minute windows (default 15 minutes). Governance windows align to whole-minute buckets including the current in-progress minute (15 minute buckets for the default `15m` / `900s` window), so a single response covers at most 899 whole seconds (rather than an exact rolling 900 seconds) and reports `coverage.coverage_status: "current_minute_in_progress"` (`window_complete: false`) even when history and baseline are complete. Reported `new_series_per_sec` and `attributed_per_sec` divide by the requested `window_seconds` (for example `900`), not `coverage.covered_seconds`. Active and new series counts reflect the observed coverage and can be incomplete when window or baseline coverage is incomplete. Distinct value counts per label can be estimated (exact up to 32 values, then 256-byte HyperLogLog; see [docs/configuration.md](docs/configuration.md#4-cardinality-quotas)). Write-quota `429` replies name the limit and are separate from query-concurrency `429`. Their contributor hints cover that product on the rejecting node's primary tablets over the last 15 whole-minute buckets (including the current minute), so top contributors do not pinpoint the over-limit tablet. In a cross-tablet write, other tablets can still commit.
- **Prometheus 3.16.0 PromQL (2,434/2,434 in both modes) + Distributed Alert Queries**. Passes the upstream PromQL evaluation corpus (23,312 checks, 0 diffs) and all 539 compliance tests in both single-node and distributed cluster modes ([PromQL report](docs/evidence/2026-12-15-promql-p0.md)), with exponential and custom-bucket native histograms (Remote Write 1.0 & 2.0). Storage nodes push down multi-label (`≤ 8`) counter windows, `count`/`group`, instant selectors, and instant/range classic histogram bucket sums with whole-query fallback, cutting inter-node body bytes by `99.07%` on [churning alert queries](docs/evidence/2026-12-20-w3-churn-alerts.md).
- **Tenant and product isolation**. Select a scope such as `acme:checkout` via `/r/<route_key>/api/v1/...`, `X-Hourwing-Route-Key` or `X-Scope-OrgID`. Enable strict Bearer authorization (`require_route_key: true`) and per-tenant and per-product cardinality quotas (`HTTP 429`). Each scope has isolated L0 sections and L1 parts; storage reserves dedicated lanes for control/heartbeats, replication and WAL decode. Experimental tenant scheduling is off by default. Its latency isolation effect remains unverified in this preview and is deferred to a later phase ([isolation report](docs/evidence/2026-12-20-w5-tenant-isolation.md)).
- **Cluster durability (RF=2) & recovery under load**. A cluster acknowledges fresh writes after both replicas sync their write-ahead logs and the primary commits. See the [client responses and retry rules](#what-clients-see-during-cluster-failures) for Remote Write and OTLP/HTTP. Verification includes [TLA+/TLC model checking](specs/tla/README.md) and deterministic fault matrices (including `v3` planned stop, short return and long backfill). The cluster uses Raft Pre-Vote and relative slow-disk evacuation. Distributed storage and cluster crates enforce `#![forbid(unsafe_code)]`.
- **Manifest-Atomic Retention TTL**: Configure `--retention-period 30d` or `retention_period` in `cluster.json` (mutable across restarts) to atomically expire and unlink old L0/L1 parts without write amplification.
- **One binary with optional roles**. Start with the default `--role all`. Clusters can run stateless gateways (`--role gateway`) separately from storage nodes (`--role storage`). Gateways accept both reads and writes. Storage nodes also execute parts of eligible queries.
- **Built-In Self-Monitoring & Operator CLI**: Enable `--self-monitoring` (or `"self_monitoring": true`) to store telemetry in Hourwing's isolated `hourwing-internal` scope with zero external dependencies, inspect live Raft/tablet topology via `GET /api/v1/status/cluster` or `hourwing status`, and scrape `/metrics` from an independent external Prometheus.
- **Production Operations Built In**: `/-/healthy`, `/-/ready`, `/health`, Prometheus `/metrics`, graceful `SIGTERM` HTTP drain that hands Raft leadership to another voter, and zero external runtime dependencies.

---

## Installation & Building from Source

### Prebuilt Binaries & Container Images

Tagged releases (`v*.*.*`) publish archives for `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` and `aarch64-apple-darwin` with `SHA256SUMS` on [GitHub Releases](https://github.com/hourwing/hourwing/releases), and a `linux/amd64` and `linux/arm64` image at `ghcr.io/hourwing/hourwing:<version>` (see [`.github/workflows/release.yml`](.github/workflows/release.yml)). If hosted macOS ARM64 runners are unavailable at release time, the `v0.1.0` preview publishes Linux (`x86_64`/`aarch64`) prebuilt archives and dual-architecture container images only, marks prebuilt macOS (`aarch64-apple-darwin`) archives unverified, and macOS users can [build from source](#building-from-source). The Linux archives need glibc 2.31 or later: RHEL 9, Amazon Linux 2023, Debian 11 and Ubuntu 20.04 qualify. Run `hourwing --version` to check a binary before a [rolling upgrade](docs/compatibility.md).

Verify the archive against `SHA256SUMS` and run `./hourwing --version` from its extracted root. Image and Helm users also need the native archive for the **same Hourwing version and the OS and architecture of the host running the tools**. The image and chart omit these scripts.

- Keep `tools/backup/online.py` and `offline.py` together. Both use Python 3.9+ and the standard library. [Online V2](docs/online-backup.md) restore also needs the OpenSSL CLI. Release archives omit `docs/`; run `python3 -B tools/backup/online.py <subcommand> --help` (`cut`, `export-node`, `assemble`, `verify`, `restore-plan`, `restore`, `cleanup`) or `python3 -B tools/backup/offline.py <subcommand> --help` (`create`, `verify`, `restore-plan`, `restore`) for each subcommand's required flags (top-level `python3 -B tools/backup/online.py --help` and `python3 -B tools/backup/offline.py --help` list subcommands only). For example, verify a bundle with `python3 -B tools/backup/online.py verify --hourwing-bin "$PWD/hourwing" --backup "$BUNDLE" --sha256 "$D"` using the independently saved digest. Use [offline backup](docs/offline-backup.md) only on a stopped managed host.
- The peer TLS helper ([`deploy/helm/create-peer-tls-secret.sh`](deploy/helm/create-peer-tls-secret.sh)) needs a POSIX shell and configured `kubectl`. Run `HOURWING=./hourwing ./deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring` from the extracted root for the target namespace (see the script header for revocation and `HOURWING_CA_DIR` options). Keep the CA key offline.

### Kubernetes

The [Helm chart](deploy/helm/hourwing/README.md) runs three to six storage nodes in a StatefulSet and optional gateways in a Deployment. Peers find each other by the DNS names of their pods, so pods can be rescheduled. Raising `storage.replicas` adds storage nodes online. Each release also publishes the chart at `oci://ghcr.io/hourwing/charts/hourwing` (inspect its README without a source checkout via `helm show readme oci://ghcr.io/hourwing/charts/hourwing --version <release>`). To try it on one machine, follow the [kind test](deploy/helm/test/README.md).

### Building from Source

Requires Rust `1.88.0` (pinned by `engine/rust-toolchain.toml` and `engine/Cargo.lock`). Linux and macOS builds enable `jemalloc` by default (pass `--no-default-features` to build with the system allocator):

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing
```

---

## Configuration & Native Cluster Deployment

For the complete schema, validation rules, strict Bearer RBAC (`tokens.json`), cardinality quotas, and Docker environment variables, see **[docs/configuration.md](docs/configuration.md)**.

### 1. Create Peer TLS Identities & `cluster.json`

Nodes and gateways talk to each other over mutual TLS 1.3. Create a cluster CA and one identity per process on a trusted machine:

```bash
hourwing cert --out ./hourwing-tls   # ca.pem, ca.key, crl.pem, node-1/, node-2/, node-3/, gateway/
```

Copy only `node-N/` to storage node N and `gateway/` to each gateway (each holds `ca.pem`, `cert.pem`, a `0600` `key.pem` and the revocation list `crl.pem`), and keep `ca.key` offline. If a key leaks, [revoke its certificate](docs/configuration.md#revoking-a-certificate): running processes reread `crl.pem` and cut the holder off without a restart. Then share one `cluster.json` across all nodes and gateways:

```json
{
  "cluster": "prod-tsdb",
  "tablets": 32,
  "peers": {
    "1": "10.0.1.11:9301",
    "2": "10.0.1.12:9302",
    "3": "10.0.1.13:9303"
  },
  "retention_period": "30d",
  "self_monitoring": true,
  "self_monitoring_interval": "15s",
  "require_route_key": true,
  "auth_tokens_file": "tokens.json",
  "route_key_shared_k": {
    "prod:high-volume": 32
  },
  "cardinality_quotas": {
    "scopes": {
      "checkout:staging": { "max_active_series": 100000, "new_series_burst": 20000 }
    },
    "tenants": {
      "checkout": { "max_new_series_per_hour": 2000000 }
    }
  }
}
```

- **Immutable disk identity fields** include `cluster`, `tablets`, `peers` and `route_key_shared_k`. [New clusters](docs/configuration.md#fixed-size-storage-clusters) can start with three to six storage nodes and three voters. Four to six nodes are experimental. Existing clusters can [add one storage node at a time](docs/configuration.md#online-storage-expansion) through six using `join_peers`. Certificates can be rotated separately.
- **Restart-mutable policy fields**: `retention_period`, `self_monitoring`, `self_monitoring_interval`, `cardinality_quotas`, `require_route_key`, and `auth_tokens_file` (see [docs/configuration.md](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication) for strict Bearer auth).
- **Client authentication**: `require_route_key` with `auth_tokens_file` requires a Bearer token on every client request ([`tokens.json` format](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication)). Without it, a process serves anonymous clients only on a loopback `--listen` address and refuses to start on any other address unless run with `--allow-anonymous`. Minimal `tokens.json` example (replace `<admin-token>` and `<route-token>` with generated secrets; `access` is `"read"`, `"write"`, or `"read_write"`; grant `"route": "*"` only to platform operators for `hourwing status`, and scoped routes such as `"app:*"` to tenants):

```json
[
  {
    "bearer": "<admin-token>",
    "principal": "platform-ops",
    "grants": [{ "route": "*", "access": "read_write" }]
  },
  {
    "bearer": "<route-token>",
    "principal": "app-metrics",
    "grants": [{ "route": "app:*", "access": "read_write" }]
  }
]
```

### 2. Start Storage Nodes & Optional Stateless Gateways

Pass `--tablet-bootstrap` **only on the initial boot** of an empty data directory:

```bash
# Storage node (use --role all for converged mode, or --role storage for compute/storage separation)
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/node-1 \
  --tablet-node 1 \
  --role storage \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap

# Optional stateless compute/query gateway (zero disk, zero node ID, scale horizontally)
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/gateway \
  --listen 0.0.0.0:9200 \
  --threads 4

# Inspect live cluster health, Raft leader, RF=2 tablet watermarks, and self-monitoring status
# Run from the extracted native archive root (or use hourwing if installed on PATH).
# With require_route_key: true, pass a single-line raw Bearer token file with "route": "*" read access (not tokens.json).
./hourwing status --url http://127.0.0.1:9200 --bearer-token-file /path/to/admin.token
```

### Key CLI Flags

The [high-cardinality design](docs/design-proposals/high-cardinality.md) divides work by tablet, time range, access frequency and query operation. The goal is steady memory use at a fixed active load as historical identities accumulate. The engine can page large directories to disk. Memory use over long periods of series churn still needs verification.

Choose [local memory targets](docs/configuration.md#process-memory-targets) per process. The default sizes caches and request concurrency from 60% of visible capacity. On a shared host, divide that allowance among processes. Series directories and other allocations can push RSS above the target. See the [hot and historical workload](docs/evidence/2026-12-12-memory-tiers.md).

| Flag | Default | Description |
| --- | --- | --- |
| `--memory-percent N` | `60` | Use 1–90 percent of visible capacity to size local budgets. |
| `--memory-budget-mib N` | Unset | Lower the target in MiB. |
| `--label-cache-mib N` | Unset | Lower the shared label cache allowance. Zero uses time-index scans. |
| `--role all\|storage\|gateway` | `all` | Selects converged node, dedicated storage node, or stateless compute gateway. |
| `--tablet-cluster-dir DIR` | — | Persistent data directory (`all` / `storage` modes). |
| `--tablet-config FILE` | — | Shared `cluster.json` manifest path. |
| `--tablet-node ID` | — | Local storage node ID matching `peers` (`all` / `storage` modes). |
| `--peer-tls-dir DIR` | — | This process's peer TLS identity from `hourwing cert` (`ca.pem`, `cert.pem`, `key.pem`). |
| `--tablet-bootstrap` | `false` | First-boot disk & Raft genesis flag (omit on restarts). |
| `--retention-period DUR` | From `cluster.json` | Overrides `retention_period` (`ms`/`s`/`m`/`h`/`d`/`w`, e.g. `30d`). |
| `--self-monitoring` | From `cluster.json` | Enables built-in self-monitoring into `hourwing-internal`. |
| `--self-monitoring-interval DUR` | `15s` | Overrides self-monitoring interval (`>= 500ms`). |
| `--listen IP:PORT` | `127.0.0.1:9201` | Client HTTP listener address. |
| `--peer-listen IP:PORT` | Manifest address | Peer RPC listener of a storage node, such as `0.0.0.0:9301` when `peers` names hosts by DNS. |
| `--allow-anonymous` | `false` | Allows a non-loopback `--listen` without strict authentication. Use only when every client that can reach the listener is trusted, for example behind an authenticating proxy. |
| `--threads N` | CPU cores | Tokio worker thread count. |
| `hourwing status` | `--url http://127.0.0.1:9201` | Operator CLI (`--json`, `--bearer-token-file PATH`). |
| `hourwing cert --out DIR` | — | Creates the cluster CA and node/gateway identities; never overwrites, reissues a deleted identity from the same CA. |

---

## HTTP API Summary

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/write` · `POST /r/<tenant>/api/v1/write` | Prometheus Remote Write 1.0 & 2.0 (Snappy Protobuf; floats, native histograms and exemplars) |
| `POST /api/v1/otlp/v1/metrics` · `POST /r/<tenant>/api/v1/otlp/v1/metrics` | OTLP/HTTP metrics (protobuf or JSON; gzip, deflate or zstd) |
| `GET\|POST /api/v1/query`, `/api/v1/query_range` | Instant & range PromQL evaluation (also scoped under `/r/<tenant>/api/v1/...`) |
| `GET\|POST /api/v1/query_exemplars` | Exemplars of the selected series, as in Prometheus |
| `GET\|POST /api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series` | Label & series discovery |
| `GET /api/v1/metadata`, `/api/v1/status/tsdb`, `/api/v1/status/cardinality`, `/api/v1/status/cluster` | Metric metadata, TSDB status, Top-N cardinality & churn attribution, and live cluster/Raft/slow-disk/tablet topology |
| `GET /r/hourwing-internal/api/v1/query` | Built-in engine self-monitoring metrics (isolated from user tenants when `--self-monitoring` is enabled) |
| `GET /health`, `/-/healthy`, `/-/ready`, `/metrics` | Liveness, readiness, and external Prometheus scrape metrics |

---

## Repository Layout & Documentation

- `engine/`: Rust workspace (11 crates: `hourwing`, `hourwing-cluster`, `hourwing-tablet-store`, `hourwing-tablet-contract`, `hourwing-promql`, `hourwing-pacifica`, `hourwing-router`, `hourwing-faultfs`, `hourwing-encoding`, `hourwing-remote`, `hourwing-loadgen`). See [engine/README.md](engine/README.md).
- `deploy/docker-compose/`: One-command 3-node RF=2 cluster + stateless gateway + Prometheus + Grafana quickstart.
- `specs/tla/`: TLA+ formal specification and bounded TLC verification runner ([specs/tla/README.md](specs/tla/README.md)).
- `bench/`: Repeatable benchmark harnesses and product-path comparison scripts ([bench/product-path/README.md](bench/product-path/README.md)).
- `docs/`: [Documentation index](docs/README.md), [Configuration reference](docs/configuration.md), gate definitions ([docs/gates.json](docs/gates.json)), and evidence reports.
- `ROADMAP.md` & `CHANGELOG.md`: [Release criteria](ROADMAP.md#releases) and [release changelog](CHANGELOG.md).

---

## Contributing, Conduct & Security

- Read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md) before opening a pull request.
- Report security issues privately per [SECURITY.md](SECURITY.md).
- Licensed under the [Apache License 2.0](LICENSE).
