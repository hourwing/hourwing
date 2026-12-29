# Design Proposal: Rolling Upgrades

- **Status**: Implemented: per-connection peer protocol negotiation, the replicated cluster version, its barriers and the raise. The public promises are in the [compatibility policy](../compatibility.md).
- [Rolling restart and recovery tests](../evidence/2026-12-13-rolling-upgrade.md)
- **Builds on**: [cluster architecture decisions](cluster-architecture-decisions.md) D1 (what the Raft log holds) and the [interim WAL replica design](interim-wal-replicas.md) (planned shutdown and return).
- **Verified in**: TLA+ `ClusterVersion.tla` (two positive configurations, eight mutations, two reachability probes), unit tests of the handshake, the state machine and the voter image, a three-process rolling upgrade test, a four-process test of an online join across a raise and the [rolling-upgrade probe](../../bench/product-path/README.md#rolling-upgrade-gate-rolling-upgradepy), a release gate ([report](../evidence/2026-12-13-rolling-upgrade.md)).

## 1. Problem

Every process of a cluster had to run the same build. A peer connection started with a fixed preface, `HWPEER05` until this change, that encoded the protocol version, and a process that read any other preface closed the connection. Each protocol change was therefore a full-cluster restart, as `HWPEER04` and `HWPEER05` were, and the availability work of P0 stopped at the first upgrade: the planned shutdown that keeps a node's tablets writable is of no use if the node it hands over to cannot talk to the restarted node.

A second, quieter problem sat under the first. Every type the control plane stores in its Raft log and snapshots read missing fields with `serde(default)` and ignored unknown ones. A newer build that adds a field to a command, say a drain flag on a membership change, writes entries that an older build parses as the old command with the flag dropped. The two builds then apply different commands from the same log and their state machines fork without any error. Compatibility cannot rest on default values.

## 2. Design

Two version numbers, with different scopes:

| | Peer protocol version | Cluster version |
| --- | --- | --- |
| Decides | Message formats on one peer connection | Raft commands and on-disk formats any node may write |
| Chosen by | Both ends of each connection, at the handshake | The control-plane leader, through a Raft entry |
| Range in a build | `peer_protocol()`, at least the current and the previous release | `cluster_versions()`, at least the current and the previous release |
| Changes | Each connection independently | Once, for the whole cluster, after every storage node is upgraded |
| Rollback | Always: a connection simply negotiates down | Until the raise |

Like a meeting where everyone first agrees which language to speak (the protocol), and the minutes of the meeting are kept in the old language until every participant has learned the new one (the cluster version).

### 2.1 Peer protocol negotiation

A connection starts with the preface `HWPEER\r\n`, which never changes again, followed by the client's range of peer protocol versions (`min:u16 max:u16`). The server answers with the newest version both ranges hold and its own range (`version:u16 min:u16 max:u16`), or with version 0 when they share none, and then closes the connection. The client checks that the answer lies in both ranges. Both sides then use that version for every frame of the connection. A server logs each refused handshake with its reason, at most once a minute per sender, and the client's error names both ranges.

- A build speaks at least its own release's version and the previous release's, so during a rolling upgrade every pair of processes shares one.
- A server answers nothing to a connection that does not start with the preface. A build from before negotiation sends `HWPEER05`, which is refused like any foreign protocol; the reverse direction fails with an error that names the likely cause, a build without negotiation.
- Gateways take part only through this handshake: they have no disk and no Raft state. A gateway that is older than the cluster version in force cannot read the routing catalog and refuses client requests with an error that tells the operator to upgrade it (section 2.5).
- Version 1 is the first negotiated version. Its frames are those of `HWPEER05`. Moving from a build with the fixed `HWPEER05` preface requires a full-cluster restart.

### 2.2 The cluster version

The replicated catalog holds `cluster_version` (first version 1; catalogs written before it existed are read at version 1). A build runs a range of cluster versions: it reads and applies every command and on-disk format of those versions, and it writes those of the version in force.

1. **Nothing newer than the version in force is written.** A command, a catalog field or a disk format introduced by cluster version `v + 1` is written only after the raise to `v + 1` has applied on the writer. A new field of a persisted type must be omitted while it holds its default (`skip_serializing_if`), so before the raise the previous release reads everything (TLA+ `FormatGate`, mutation `MutV1`).
2. **Unknown fields are refused.** The Raft commands, snapshots, voter image, local checkpoint manifest and WAL records use `serde(deny_unknown_fields)`. A build stops before applying a command with an unknown field. Rule 1 keeps such entries out of a supported rolling upgrade.
3. **The raise.** The leader proposes `RaiseClusterVersion { version, checked }` with the next version once its own build runs it and every storage node and every Raft member, learners included, has announced within failure detection (8 s) a build that runs it (TLA+ `ProposeRaise`). Storage nodes announce their builds every second with `PRESENCE`. The entry names the nodes it checked; the state machine applies it only if they include every storage node and Raft member at that point in the log, so a learner that joined after the leader looked cannot be left behind (`MutV5`, `MutV6`). A raise is always an entry of its own, and it raises by exactly one.
4. **Barriers.** A build never applies an entry that would take the cluster version beyond its range, never installs a snapshot at such a version, and never opens a voter image at one (TLA+ `Apply`, `InstallSnapshot`, `Start`; `MutV2`–`MutV4`). The store records the reason and returns an error that stops OpenRaft's state machine, and the process stops serving and exits with that reason. It never skips the entry, which would fork the state machine, and it never applies part of it.
5. **Joins.** A node that joins later, as a Raft learner through `join_peers` (P1), must announce a build that runs the cluster version in force, checked by a leader that has applied the whole log (`MutV7`, `MutV8`). Raft cannot veto a membership change once it is in the log, so this check happens before the proposal, and the leader proposes no raise between the check and the membership change: the join holds a lock that the raise only tries. A refused join leaves membership and placement unchanged and is retried every half second, so the same disk joins once it restarts on a build that runs the version. The barrier of rule 4 is the backstop: a build that cannot run the version stops at startup or at the first snapshot.

The rule "every storage node and Raft member" covers the voters, the learners that P1 adds, and storage nodes that are in the catalog but not in the Raft membership. A node that is down holds the raise back, because it has no current announcement; an operator who removes a node for good removes it from the catalog first.

### 2.3 What a rolling upgrade looks like

1. Stop one node with `SIGTERM`, the planned shutdown: its primaries move to their secondaries with a revoked lease and an acknowledgement, and interim replicas take its secondaries.
2. Replace the binary and start it on the same disk. It recovers voter state from the checkpoint in `raft-state.json` and the matching generation of the control-plane WAL, negotiates the previous release's protocol with the other nodes, copies the writes it missed and takes its tablets back.
3. Repeat for every storage node. Gateways can be upgraded at any point, before or after.
4. Once the last storage node announces the new build, the leader raises the cluster version (one log line, `raised the cluster version to N`). Until then any node can go back to the previous release by the same steps. After it, the previous release refuses to start on these disks and the new formats may be written.

The status API shows `raft.cluster_version`, each node's `build`, and on the leader every node's announced build and its age.

### 2.4 Formal model

`specs/tla/ClusterVersion.tla` models the log as a sequence of data, raise and join entries and the state machine as a function of it. Builds run versions `b - 1` and `b`. Nodes stop, change builds (upgrade or roll back), restart, report their builds, apply entries one at a time, install snapshots, and any running member may propose from the state it has applied, which can lag the log. Reports can be stale: a node can restart on another build before the leader notices it was down.

- **Invariants**: `NoMisread` (no node reads an entry, snapshot or disk its build cannot read), `FormatGate` (no data entry is newer than the version in force where it was written) and `RaiseCoversMembers` (the version never exceeds the build of a member that kept or upgraded its build).
- **Positive configurations**: `ClusterVersion.cfg`, an upgrade from build 1 with two voters and a learner, and `ClusterVersionDowngrade.cfg`, all nodes on build 2 at version 1 with rollbacks before and after the raise.
- **Mutations**, each caught: `MutV1` writing the build's newest format, `MutV2` applying past a raise beyond the build, `MutV3` installing an unreadable snapshot, `MutV4` starting on an unreadable disk, `MutV5` a raise that ignores learners, `MutV6` applying a raise checked before a learner joined, `MutV7` a join of an old build after the raise, `MutV8` a join checked by a proposer that has not applied a raise.
- **Reachability probes**: `ProbeV1` reaches a complete upgrade (learner joined, all nodes upgraded, version raised, an entry of the new format applied everywhere) and `ProbeV2` a rollback before the raise.

### 2.5 Wire compatibility inside a version

Within one negotiated peer protocol version, message bodies are either binary formats with their own magic and version byte (`HWPW`, `HWRP`, `HWRD`, enrollment and slice frames) or JSON. Both ends of a connection share the negotiated version, so a sender uses only formats of that version. JSON replies that the previous release must read keep their fields; new optional fields are added only with a new peer protocol version or are ignored by readers. The routing catalog is the exception that proves the rule: it is the replicated catalog itself, so a gateway that cannot run the cluster version in force reports `the cluster runs cluster version N, and this build runs cluster versions …; upgrade this process` instead of a parse error.

## 3. What Is Not Covered

- **Storage formats are per node.** WAL segments, part files and manifests are written and read by one node; a new storage format follows rule 1 (written only after the raise) and every build reads the formats of its whole cluster-version range.
- **Skipping releases**: an upgrade goes through each release in turn; a build is only guaranteed to run the previous release's versions.
- **Preview builds.** The [release guarantees](../compatibility.md) start with `v0.1.0`. Before that release, keep all nodes and gateways on one revision. Startup can migrate a legacy voter image even at cluster version 1. Builds that require the old JSON image cannot reopen the migrated directory, so the rollback window above does not apply.
- **Mixed builds for long periods**: supported only for the duration of a rolling upgrade. Features of the new cluster version stay off until the raise.

## 4. Order of Work

1. TLA+ model, mutations and probes, run by `specs/tla/run_tlc.py`.
2. Handshake with version ranges, `deny_unknown_fields`, `cluster_version` and `RaiseClusterVersion`, barriers, `PRESENCE` with build reports, status fields.
3. Three-process rolling upgrade test with a process that acts as the next release (`HOURWING_TEST_VERSIONS`, debug builds only).
4. Join check on the online-expansion path and a four-process test: a node of the previous release cannot join after the raise and joins from the same disk on the next release.
5. The rolling-upgrade probe (P0 exit criterion) against the previous tag, as a release gate: `bench/product-path/rolling-upgrade.py`, run by `release.yml` with 1 s and 10 s outages before publishing and by CI from the newest release.
