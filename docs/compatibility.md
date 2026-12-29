# Compatibility and Upgrade Policy

This page states what one Hourwing release promises about the next and the previous one. It applies from `v0.1.0`. The mechanism behind it is described in the [rolling upgrade design](design-proposals/rolling-upgrades.md).

**For adjacent minor releases**, upgrade one node at a time. The rollback boundary is the actual increase in `data.raft.cluster_version`. Before that can happen, upgrade incompatible gateways or take them out of service. After the increase, rolling back to the previous minor requires a compatible backup.

## Releases

Hourwing follows [Semantic Versioning](https://semver.org/). Before `1.0`, a minor release (`0.y.0`) may contain breaking changes, and a patch release (`0.y.z`) contains fixes only. Breaking changes are listed under **Breaking** in the [changelog](../CHANGELOG.md).

| Upgrade path | Supported |
| --- | --- |
| Patch to patch within a minor release | Rolling upgrade, rollback at any time |
| One minor release to the next (`0.y` to `0.y+1`) | Rolling upgrade, rollback until the cluster version is raised |
| Skipping a minor release | Not supported: upgrade through each release in turn |
| Builds before the `v0.1.0` release, including release candidates | Keep every node and gateway on one revision. Rolling upgrades and downgrade safety are unsupported. |

Some development builds negotiate the same protocol number while supporting
different Raft commands. A successful handshake between two such builds
cannot guarantee log compatibility. For example, a node without
`CancelRebalance` stops on that command, which can cost the cluster quorum
if another member is already down. For a preview change, stop the whole
cluster and make a complete backup before replacing binaries. Rehearse
recovery on an isolated copy first. After the first release, new commands
require a cluster version gate.

**The switch to the control-plane WAL before `v0.1.0` is one-way.**
At startup the new build converts a supported legacy Raft JSON image to the
checkpoint and segment layout below. Read-only inspection leaves it unchanged.
This preview change does not raise `cluster_version`. An older loader that
expects a top-level catalog cannot open the new manifest. To go back, restore
the complete pre-migration backup with its matching build and reconcile
subsequent writes. Never replace just `raft-state.json` or delete segments.

The `v0.1.0` baseline reads earlier full-row WAL frames, single-tablet compact float frames and fixed-depth V2 catalogs. For development directories with multi-tablet WAL frames (`WalFrameKind::CoalescedBatch`, kind `6`), check the recovery build before opening the disk.

| Recovery build | Handling of a valid kind `6` frame |
| --- | --- |
| Before `c79ecccb` | Can mistake it for a torn tail in the active WAL segment and silently truncate the segment at that frame. |
| From `c79ecccb` up to but excluding `240885db`, including [`c649f37c`](evidence/2026-12-15-engine-performance-and-catalog.md) | Rejects the unknown kind with an intact header checksum and leaves the segment unchanged. |
| From `240885db` | Can read these frames. The `v0.1.0` baseline retains recovery support and rejects new kind `6` writes in non-test builds. |

Keep the pre-upgrade backup. Support for one frame kind alone cannot establish directory compatibility.

### Rust callers using development snapshots

The storage crates have two source changes before the first release.
Construct a `SeriesIdBitmap` from an owned `RoaringTreemap` with
`SeriesIdBitmap::from(tree)`. Snapshots now share the tree until mutation.
`StagedSliceParts<'a, F>` borrows the header and chunks used to write the
parts. Keep those objects alive and pass the same inputs back to the same
open pool when installing. Discard a stale reservation and stage it again
after a reopen or epoch change. Neither change alters the WAL or part
encoding.

Backfill progress now includes the epoch and sequence at the last
timestamp. An upgraded process can reopen a timestamp-only cursor and
restart its unfinished window. Completed history that a previous build
already discarded cannot be reconstructed. Older builds cannot resume
the new cursor. A page digest binds the request position and the reply's
continuation flag. Use `write_backfill_page` with `install_backfill_page`
for incremental transfers and keep all nodes on the same preview revision.

### Container images

Container images at `ghcr.io/hourwing/hourwing` are tagged with the release (`0.1.0`) and its minor line (`0.1`), never `latest`, so pulling an image cannot skip a minor release.

## Peer Protocol (Node to Node, Gateway to Node)

Each peer connection negotiates the newest protocol version in both peers' ranges. Every release speaks the protocol of the previous minor release. Peers with no shared version refuse the connection and report both ranges. A gateway must also support the active cluster version to use the routing catalog.

The peer protocol is internal. Only Hourwing processes may use it, and its frames may change between releases within these rules.

A release may add peer RPC methods within one protocol version when their caller copes with a peer that answers `unknown peer RPC method`. [Exemplars](design-proposals/otlp-and-exemplars.md) travel in the primary and replica write frames and use `EXEMPLAR_READ` for queries. Pre-release builds that used a separate best-effort write RPC cannot be mixed with the durable format. Use the same development revision across the cluster.

Peer protocol `1` has method-specific fallbacks. On an unknown method, `READ_WINDOW_NODE` (`33`) falls back to ordinary series reads, `CARDINALITY_STATUS` (`34`) can use legacy status with less detail, and `PRE_VOTE` (`35`) treats the reply as a grant.

Missing `NODE_ADMIN` (`36`) support can prevent forwarded drain, removal or voter relocation. [Online backup](online-backup.md) requires `BACKUP_SNAPSHOT` (`37`) V2 on every active storage node and stable membership. The cut fails if a participant lacks V2 support. There is no V1 fallback.

Heartbeat `StoragePresence` also carries optional serde-default `sync_health` and `disk_usage` summaries used by leader-side relative slow-disk detection and disk-watermark placement protection; nodes without them remain eligible. Graceful node drain and learner removal persist `CpRequest::SetNodeDrain` / `CpRequest::RemoveStorageNode` and optional `draining_nodes` / `removed_nodes` sets (omitted when empty) in the replicated catalog; older builds fail closed on unknown Raft commands instead of diverging. Online voter relocation uses OpenRaft two-phase joint consensus (`change_membership(..., retain=true)`) with dynamic check-quorum across every active voter configuration (`specs/tla/MembershipRelocation.tla`).

[Certificate revocation](configuration.md#revoking-a-certificate) leaves the protocol unchanged: each process checks the CA's `crl.pem`, a standard X.509 v2 CRL (RFC 5280), during the TLS handshake and rereads it while it runs. `hourwing cert` now also writes `crl.pem` into the CA and identity directories. A build without revocation ignores the file, so it keeps accepting a revoked certificate until it is upgraded.

## Cluster Version (Raft Commands and Disk Formats)

The control plane records a cluster version in its replicated log. It decides which Raft commands and which on-disk formats any node may write.

- A release runs the cluster version of the previous minor release and its own. Until the version is raised, every node writes only what the previous release reads.
- The leader can propose a raise when **all storage nodes and all Raft members**, including learners, have announced support for the next version within the detection window (default `8 s`). A stopped node's announcement can still count until it expires. Joint consensus or a removed learner still in Raft membership delays the raise.
- After the raise, a release that cannot run the new version refuses to start on the cluster's disks, a node that cannot run it stops instead of applying the raise, and a node can join only with a release that runs it. A refused join changes nothing: the leader logs `node N has not announced a build that runs cluster version V`, and the node joins once it restarts on a release that runs it.
- Persisted control-plane types refuse unknown fields, so a node never applies a command it only partly understands. A node that meets one stops with an error instead of diverging from the others.

Use `hourwing status --json` or `GET /api/v1/status/cluster` to check `data.raft.cluster_version` and `data.nodes[].build`. The default status table omits builds. Check a binary with `hourwing --version`. The current binary in release mode supports peer protocol `1` and cluster version `1` only.

Gateways do not participate in the raise. Before the last participant can announce support, upgrade any incompatible gateway or remove it from traffic. Otherwise it will refuse the newer routing catalog and may return `503`.

## On-Disk Formats

| Data | Format | Promise |
| --- | --- | --- |
| Control-plane state | `raft-state.json` contains a checkpoint and generation. Recovery also requires the matching `raft-wal-<20-digit generation>.log` in the same directory. | The next minor release must read this state. Nodes write the previous release's format until the cluster version is raised. |
| Tablet storage (WAL segments, L0 and L1 parts, manifests, coverage) | Binary files with a magic number and format version each | Read by the next minor release; a new format is written only after the cluster version that introduces it is raised |
| Node identity (`tablet-identity.json`) | JSON | Read by every release of the same major version |

A release refuses data it cannot read with an error that names the format and the version it found. It never rewrites data in an older format.

The [managed offline backup](offline-backup.md) copies the entire stopped host
directory. [Online V2](online-backup.md) exports a self-contained Raft JSON
image at the frozen cut. Its archive format is unchanged.

## HTTP API

| Endpoints | Stability |
| --- | --- |
| Prometheus-compatible: `/api/v1/write`, `/api/v1/push`, `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/metadata`, `/api/v1/read`, `/api/v1/export`, `/api/v1/status/tsdb` | Follow the Prometheus HTTP API and Remote Write specifications (Remote Write returns HTTP `204` on success, and Remote Write 2.0 `429` responses report [confirmed counts per type](configuration.md#4-cardinality-quotas), which can include partial commits). A change of behaviour is a breaking change and comes only in a minor release, after one release with a deprecation warning in the changelog |
| OpenTelemetry and exemplars: `/api/v1/otlp/v1/metrics`, `/api/v1/query_exemplars` | OTLP/HTTP metrics (returning HTTP `200`, with `partial_success` when unconvertible data points are rejected, while a chunk failure can leave earlier chunks committed and fail the request), converted with the names Prometheus 3 uses by default, and Prometheus' exemplar API. Same rules as the Prometheus-compatible endpoints. Only accepted exemplars (valid and within per-request count and scratch budgets; invalid or over-budget exemplars are dropped and counted) are durably persisted in the tablet WAL and L0/L1 parts on both replicas (or local disk in single-node mode), follow retention TTL, and survive full restarts |
| Health and telemetry: `/-/healthy`, `/-/ready`, `/metrics` | Status codes are stable. Metrics may be added in any release; a metric is renamed or removed only in a minor release |
| Operator: `/api/v1/status/cluster`, `/api/v1/status/cardinality`, `/api/v1/series/count`, `/api/v1/notifications` | Fields (such as `raft.slow_disk` in `/api/v1/status/cluster`) may be added in any release; a field is renamed or removed only in a minor release |
| Internal: `/internal/*` | No promise; for tests and operations tooling |

Configuration follows the same rules: `cluster.json` keys and command-line flags are removed or renamed only in a minor release, and the `cluster.json` fields that form a node's disk identity (`cluster`, `peers`, `tablets`) never change meaning. A peer address is an `IP:PORT` or a `HOST:PORT` from `v0.1` on, and the disk identity records it as written, so a manifest that names peers by host name cannot be renamed to IP addresses later, or the reverse.

A manifest whose `peers` lists only node 1 selects [single-node mode](configuration.md#single-node-mode) from `v0.1` on. It adds no Raft command and no disk format, so it needs no cluster version; development snapshots without it refuse such a manifest at startup. A single-node directory never becomes a cluster directory, or the reverse.

Log lines are not an interface. `--log-format`, `--log-level` and the JSON keys `timestamp`, `level`, `target` and `message` follow the configuration rules, but messages, fields and targets may change in any release. Build automation on the status API and `/metrics`.

## Downgrades

| Adjacent minor releases | Downgrade |
| --- | --- |
| Before the cluster version is raised | Stop a node with `SIGTERM`, start the previous release on the same disk, as in an upgrade |
| After the raise | The old release refuses disks at the new cluster version. Restore a pre-raise backup readable by the target release and reconcile writes since the backup cut. |

To keep the rollback window open, leave a storage node running the previous release that lacks support for the next cluster version. Check the actual cluster version before each rollback step. Stopping the last upgraded process may be too late.

## How It Is Tested

On a version tag, the workflow requires one non-empty matching `## [X.Y.Z]` section in [CHANGELOG.md](../CHANGELOG.md) before pushing any image digest, chart or GitHub Release. The Release uses those validated notes. Manual runs only build and check artifacts. With no earlier release, the release gate replaces the build with itself and [CI](../.github/workflows/ci.yml) skips the cross-release check. Debug tests simulate version changes. Neither exercise demonstrates interoperability between published releases.

Nothing is published until the new release passes the rolling-upgrade gate in [`release.yml`](../.github/workflows/release.yml). The gate starts a three-process cluster on the newest earlier release and replaces one process at a time with the new binary under continuous writes. Each process receives `SIGTERM`, stays down for 1 s in one run and 10 s in another, then restarts on the same disk.

**A refusal burst lasting 1 s or longer fails the gate.** The probe groups refusals less than 1 s apart. It also fails if a returning node copies history it already holds, the primary or secondary counts across nodes differ by more than one after a step, or an acknowledged write is missing ([probe](../bench/product-path/README.md#rolling-upgrade-gate-rolling-upgradepy), [report](evidence/2026-12-13-rolling-upgrade.md)). When a previous release exists, CI runs the 10-second case from that release. All three processes share one host. The gate cannot establish resilience to independent host, network or disk failures.
