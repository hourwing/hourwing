# Compatibility and Upgrade Policy

This page states what one Hourwing release promises about the next and the previous one. It applies from `v0.1.0`. The mechanism behind it is described in the [rolling upgrade design](design-proposals/rolling-upgrades.md).

**In short**: upgrade one node at a time to the next minor release while the cluster keeps serving. Until the last storage node runs the new release you can go back the same way. After that the cluster switches on the new release's formats, and going back means restoring a backup.

## Releases

Hourwing follows [Semantic Versioning](https://semver.org/). Before `1.0`, a minor release (`0.y.0`) may contain breaking changes, and a patch release (`0.y.z`) contains fixes only. Breaking changes are listed under **Breaking** in the [changelog](../CHANGELOG.md).

| Upgrade path | Supported |
| --- | --- |
| Patch to patch within a minor release | Rolling upgrade, rollback at any time |
| One minor release to the next (`0.y` to `0.y+1`) | Rolling upgrade, rollback until the cluster version is raised |
| Skipping a minor release | Not supported: upgrade through each release in turn |
| Builds before `v0.1.0` | Use one revision across the cluster. Neither rolling upgrades nor downgrade safety are supported between development snapshots. |

Some development builds negotiate the same protocol number while supporting
different Raft commands. A successful handshake between two such builds
cannot guarantee log compatibility. For example, a node without
`CancelRebalance` stops on that command, which can cost the cluster quorum
if another member is already down. For preview upgrades, stop all members
and back up the whole cluster before changing binaries. Test recovery on a
copy first. After the first release, new commands require a cluster version
gate.

The preview builds in the [December 15 report](evidence/2026-12-15-engine-performance-and-catalog.md) and the `v0.1.0` baseline can read earlier full-row WAL frames, single-tablet compact float frames, early-dev multi-tablet coalesced WAL super-frames (`WalFrameKind::CoalescedBatch = 6`), and fixed-depth V2 catalogs. In `v0.1.0`, the write path does **not** emit `WalFrameKind::CoalescedBatch` (kind `6`) by default (coalesced frame emission is deferred until after `v0.1.0`); `v0.1.0` retains read and recovery compatibility for any kind `6` frames written by earlier development snapshots. For data directories that already contain compact float frames, early-dev kind `6` frames, or adaptive catalog leaves, builds including `c79ecccb` (2026-12-13) or later safely fail closed on kind `6` without truncating the WAL segment, whereas builds predating `c79ecccb` treat an unknown frame kind in the active tail segment as a torn tail and silently truncate it. Keep the pre-upgrade backup for rollback.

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

Each peer connection negotiates its protocol version: the client offers the range of versions it speaks and the server picks the newest one both speak. Every release speaks the protocol of the previous minor release, so storage nodes and gateways of two neighbouring releases talk to each other during an upgrade. A pair that shares no version refuses the connection with an error that names both ranges.

The peer protocol is internal. Only Hourwing processes may use it, and its frames may change between releases within these rules.

A release may add peer RPC methods within one protocol version when their caller copes with a peer that answers `unknown peer RPC method`. [Exemplars](design-proposals/otlp-and-exemplars.md) travel in the primary and replica write frames and use `EXEMPLAR_READ` for queries. Pre-release builds that used a separate best-effort write RPC cannot be mixed with the durable format. Use the same development revision across the cluster.

Within peer protocol version `1`, the `v0.1.0` baseline includes optional methods that degrade cleanly against peers answering `unknown peer RPC method` (or `unknown Raft RPC`): `READ_WINDOW_NODE` (`33`, falls back to ordinary series reads), `CARDINALITY_STATUS` (`34`, omits older peers' local sketches during mixed upgrades), `PRE_VOTE` (`35`, treats an unknown-RPC error as a pre-vote grant so rolling upgrades do not stall elections), `NODE_ADMIN` (`36`, forwards authenticated operator node drain, learner removal, and online voter relocation requests to the Raft leader), and `BACKUP_SNAPSHOT` (`37`, coordinates two-phase online consistent backup cuts and snapshot cleanup across active storage nodes). Heartbeat `StoragePresence` also carries optional serde-default `sync_health` and `disk_usage` summaries used by leader-side relative slow-disk detection and disk-watermark placement protection; nodes without them remain eligible. Graceful node drain and learner removal persist `CpRequest::SetNodeDrain` / `CpRequest::RemoveStorageNode` and optional `draining_nodes` / `removed_nodes` sets (omitted when empty) in the replicated catalog; older builds fail closed on unknown Raft commands instead of diverging. Online voter relocation uses OpenRaft two-phase joint consensus (`change_membership(..., retain=true)`) with dynamic check-quorum across every active voter configuration (`specs/tla/MembershipRelocation.tla`).

[Certificate revocation](configuration.md#revoking-a-certificate) leaves the protocol unchanged: each process checks the CA's `crl.pem`, a standard X.509 v2 CRL (RFC 5280), during the TLS handshake and rereads it while it runs. `hourwing cert` now also writes `crl.pem` into the CA and identity directories. A build without revocation ignores the file, so it keeps accepting a revoked certificate until it is upgraded.

## Cluster Version (Raft Commands and Disk Formats)

The control plane records a cluster version in its replicated log. It decides which Raft commands and which on-disk formats any node may write.

- A release runs the cluster version of the previous minor release and its own. Until the version is raised, every node writes only what the previous release reads.
- The control-plane leader raises the cluster version once every storage node, including nodes that joined as Raft learners, has announced within the last 8 seconds a release that runs the new version. A stopped node holds the raise back.
- After the raise, a release that cannot run the new version refuses to start on the cluster's disks, a node that cannot run it stops instead of applying the raise, and a node can join only with a release that runs it. A refused join changes nothing: the leader logs `node N has not announced a build that runs cluster version V`, and the node joins once it restarts on a release that runs it.
- Persisted control-plane types refuse unknown fields, so a node never applies a command it only partly understands. A node that meets one stops with an error instead of diverging from the others.

`hourwing status` and `GET /api/v1/status/cluster` show the cluster version (`raft.cluster_version`) and each node's release (`nodes[].build`). `hourwing --version` prints the same for a binary before you install it, for example `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`.

## On-Disk Formats

| Data | Format | Promise |
| --- | --- | --- |
| Control-plane state (`raft-state.json`) | JSON image of the Raft log, vote, snapshot and catalog | Read by the next minor release; written in the previous release's format until the cluster version is raised |
| Tablet storage (WAL segments, L0 and L1 parts, manifests, coverage) | Binary files with a magic number and format version each | Read by the next minor release; a new format is written only after the cluster version that introduces it is raised |
| Node identity (`tablet-identity.json`) | JSON | Read by every release of the same major version |

A release refuses data it cannot read with an error that names the format and the version it found. It never rewrites data in an older format.

## HTTP API

| Endpoints | Stability |
| --- | --- |
| Prometheus-compatible: `/api/v1/write`, `/api/v1/push`, `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/metadata`, `/api/v1/read`, `/api/v1/export`, `/api/v1/status/tsdb` | Follow the Prometheus HTTP API and Remote Write specifications (Remote Write returns HTTP `204` on success, and `429` with written counts on Remote Write 2.0 quota or identity-paging pause rejections). A change of behaviour is a breaking change and comes only in a minor release, after one release with a deprecation warning in the changelog |
| OpenTelemetry and exemplars: `/api/v1/otlp/v1/metrics`, `/api/v1/query_exemplars` | OTLP/HTTP metrics (returning HTTP `200`, with `partial_success` when unconvertible data points are rejected, while storage failures on converted chunks fail the request), converted with the names Prometheus 3 uses by default, and Prometheus' exemplar API. Same rules as the Prometheus-compatible endpoints. Only accepted exemplars (valid and within per-request count and scratch budgets; invalid or over-budget exemplars are dropped and counted) are durably persisted in the tablet WAL and L0/L1 parts on both replicas (or local disk in single-node mode), follow retention TTL, and survive full restarts |
| Health and telemetry: `/-/healthy`, `/-/ready`, `/metrics` | Status codes are stable. Metrics may be added in any release; a metric is renamed or removed only in a minor release |
| Operator: `/api/v1/status/cluster`, `/api/v1/status/cardinality`, `/api/v1/series/count`, `/api/v1/notifications` | Fields (such as `raft.slow_disk` in `/api/v1/status/cluster`) may be added in any release; a field is renamed or removed only in a minor release |
| Internal: `/internal/*` | No promise; for tests and operations tooling |

Configuration follows the same rules: `cluster.json` keys and command-line flags are removed or renamed only in a minor release, and the `cluster.json` fields that form a node's disk identity (`cluster`, `peers`, `tablets`) never change meaning. A peer address is an `IP:PORT` or a `HOST:PORT` from `v0.1` on, and the disk identity records it as written, so a manifest that names peers by host name cannot be renamed to IP addresses later, or the reverse.

A manifest whose `peers` lists only node 1 selects [single-node mode](configuration.md#single-node-mode) from `v0.1` on. It adds no Raft command and no disk format, so it needs no cluster version; development snapshots without it refuse such a manifest at startup. A single-node directory never becomes a cluster directory, or the reverse.

Log lines are not an interface. `--log-format`, `--log-level` and the JSON keys `timestamp`, `level`, `target` and `message` follow the configuration rules, but messages, fields and targets may change in any release. Build automation on the status API and `/metrics`.

## Downgrades

| Situation | Downgrade |
| --- | --- |
| Before the cluster version is raised | Stop a node with `SIGTERM`, start the previous release on the same disk, as in an upgrade |
| After the raise | Not supported. The previous release refuses to start (`raft-state.json is at cluster version N, and this build runs cluster versions …`). Restore from a backup taken before the raise |

To keep the option to roll back for longer, leave at least one storage node on the previous release: the leader does not raise the cluster version while any storage node runs a release that cannot run the next one.

## How It Is Tested

On a version tag, the workflow requires one non-empty matching `## [X.Y.Z]` section in [CHANGELOG.md](../CHANGELOG.md) before pushing any image digest, chart or GitHub Release. The Release uses those validated notes. Manual runs only build and check artifacts. With no earlier release, the rolling check replaces the build with itself.

Nothing is published until the new release passes the rolling-upgrade gate in [`release.yml`](../.github/workflows/release.yml). The gate starts a three-process cluster on the newest earlier release and replaces one process at a time with the new binary under continuous writes: `SIGTERM`, an outage of 1 s in one run and 10 s in another, then a restart on the same disk. It fails if a burst of refused writes lasts more than one second, a returning node copies history it already holds, primary and secondary counts differ by more than one after a step, or an acknowledged write is missing ([probe](../bench/product-path/README.md#rolling-upgrade-gate-rolling-upgradepy), [report](evidence/2026-12-13-rolling-upgrade.md)). CI runs the 10-second case from the newest release on every change. All three processes share one host, so the gate checks the protocol and the formats, not the network or separate disks.
