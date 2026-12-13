# Design Proposal: Single-Node Mode

- **Status**: Implemented: a manifest with one peer, `hourwing start --single-node`, the status fields and the guards that keep a cluster at two replicas.
- **Roadmap**: "Single-Node Mode" under Release, Ecosystem & Security and the first product promise in [`ROADMAP.md`](../../ROADMAP.md).
- **Builds on**: the [cluster architecture decisions](cluster-architecture-decisions.md) (one engine, one Raft catalog) and the [rolling-upgrade design](rolling-upgrades.md) (what needs a cluster version).
- **Verified in**: unit tests of the manifest, the voters, the planner, the certificates and the command line, the process test `single_node_mode_keeps_acknowledged_writes_and_never_reinitializes_a_lost_disk`, the G6 seed matrix and the [report](../evidence/2026-12-13-single-node-mode.md).

## 1. Problem

Small installations and evaluations want one process. The removed `hourwing-engine` was a separate single-node engine with its own formats, and the roadmap does not bring it back. The closest existing option, `hourwing start`, runs three storage processes and a gateway on one machine. It still pays for two `fdatasync` calls per write and three processes, while the machine stays a single failure domain.

A single-replica mode has one real danger: it must never look like a cluster, and a cluster must never quietly become it after a failure.

Like a notebook with no photocopy: writing in it is quick and simple, but losing it loses the notes, so the cover says so and nobody may file it with the copied ones.

## 2. Design

### 2.1 What turns it on

A manifest whose `peers` lists exactly node 1. Only a genesis manifest can say so. The manifest is part of each disk's identity (`tablet-identity.json`), so editing `peers` later is refused as a topology change, in both directions.

- **Voters**: node 1 alone (`genesis_voters`). A one-voter Raft group commits after its own log sync. Raft messages from any other sender are refused.
- **Catalog**: `storage_nodes = {1}`, and every tablet has `primary = 1` and no secondary. The specs come from the same builder as the development cluster, which already supported one node.
- **Planner**: with fewer than two storage nodes there is no failover target and nothing to plan, so it returns at once and reports no stuck tablets.
- **Certificates**: `hourwing cert --nodes 1` issues the CA, `node-1` and the gateway identity. Peer RPC still uses mutual TLS.

### 2.2 The write path

The primary appends a batch to its WAL and runs `fdatasync` before replication starts, exactly as in a cluster. With no secondary, no frame is sent: the batch counts as replicated because the primary's own sync has already made it durable. The commit step still refuses any position beyond the tablet's local durable sequence, so the committed prefix never passes what is on disk.

A cluster keeps its second disk. A missing secondary is accepted only when the genesis manifest has one peer. Everywhere else the write fails with `503`, checked at three independent points: when a write group is admitted (`RF=2 secondary required`), in the route check that runs before the commit advance and again before the reply (`RF=2 write placement unavailable`), and in the replication step (`RF=2 secondary required`). A planner bug or a stale route cannot make a two-replica cluster acknowledge after one disk.

### 2.3 What it refuses

| Situation | Behavior |
| --- | --- |
| A one-peer manifest with `join_peers` | Refused at startup. The directory cannot grow into a cluster. |
| `hourwing start` without `--single-node`, or `hourwing join`, on a single-node directory | Refused with an explanation before anything in the directory changes. |
| `hourwing start --single-node` on a cluster directory | Refused: the saved manifest has more than one peer. |
| A cluster that loses nodes or replicas | Stays at two replicas and refuses writes it cannot place on two disks. Only a genesis manifest selects one replica. |
| The node's data directory or enrollment marker is missing after the first start | Refused: `lost its data`. Restore the directory or start a new one. An empty replacement would silently drop every acknowledged write. |
| `--peer` or `--tablet-count` differs from the first start | Refused: both are part of the disk identity. |

### 2.4 Operation

- One process serves the HTTP API, the PromQL engine and storage (`role all`). No gateway is needed. Gateways and the Helm chart are tested only against clusters of three to six nodes.
- `SIGTERM` stops at once: there is no other node to hand tablets to. Writes fail while the process is down. Clients retry, as they do for any `503`.
- The default is 8 tablets, fixed at first start (power of two in 2..=4096). One process gains little from more, and every extra tablet adds per-batch work on the write path.
- Startup logs a warning, `/api/v1/status/cluster` reports `replication_factor: 1` and a `durability` sentence, and `hourwing status` prints `RF=1 | WARNING`.

### 2.5 Compatibility

There is no new Raft command, no new on-disk format and no cluster version raise. A build without single-node mode refuses a one-peer manifest at startup, so a rollback fails closed instead of opening the directory under different rules. The HTTP change only adds two status fields. A single-node directory and a cluster directory never convert into each other. Moving data between them needs an export and import, which is outside this design.

### 2.6 What the models cover

The TLA+ models are unchanged. Single-node mode adds no step between nodes, and the dual-disk invariant does not apply by design. Local durability rests on the WAL and store crash tests (`M1-G5`) and on the process test, which kills the node with `SIGKILL` and `SIGTERM` and reads back every acknowledged sample. The G6 seed matrix runs again because the voters now come from the genesis manifest.

## 3. Alternatives

- **Restore `hourwing-engine`.** Rejected: two engines, two formats and two sets of tests for one product.
- **Recommend `hourwing start` for small installations.** Kept for users who want two copies on two disks, but it is not a lighter option.
- **Grow a single-node directory into a cluster by adding a secondary later.** Deferred. It needs a full history copy and a cluster-version-gated transition from one replica to two. Until then, the guards keep the two kinds of directories apart.
- **Put the entry point in the managed host (`managed.rs`).** Not done: changing its settings changes what every managed directory persists. `single.rs` follows the same directory conventions: owner-only mode, `host.lock`, one rename that publishes `state/`, an `initialized.json` receipt and a first-start marker.
