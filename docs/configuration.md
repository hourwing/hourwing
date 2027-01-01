# Hourwing Configuration Reference

This reference covers the managed cluster (`start` and `join`), single-node mode (`start --single-node`), individually configured servers (`--tablet-config`), stateless gateways (`--role gateway`), the single-process development cluster (`--tablet-cluster-dir` alone), and Docker containers.

---

## 1. CLI Modes & Flags

Hourwing ships as a single binary (`hourwing`) supporting several runtime roles and operator commands.

### Managed cluster

On Linux or macOS, run `hourwing start` in the foreground. It initializes three independent product storage processes with separate directories and mutual TLS, then serves client traffic through one loopback gateway. The storage processes are also the three Raft voters. Each write still needs both replica WALs synced before acknowledgement. **One machine is a single failure domain.** Adding storage leaves the three original voters on that machine.

Choose the network **before** the first start. The example below uses loopback. For remote storage follow [the private-network example](#add-a-storage-process-on-another-host) instead.

```bash
hourwing start --dir ./hourwing-data --wide-tenant large
```

After `Hourwing ready`, run in another terminal from the same directory. Give built-in self-monitoring one 15-second interval to write its first samples.

```bash
hourwing status
curl -fsS 'http://127.0.0.1:9201/r/hourwing-internal/api/v1/query?query=hourwing_self_up'
hourwing join --cluster ./hourwing-data --node 4
hourwing join --cluster ./hourwing-data --node 5
hourwing join --cluster ./hourwing-data --node 6
```

Each command waits for the corresponding addition to finish. The supervisor starts a new local process. The leader moves existing series with their tablets, including historical samples, using the [online expansion protocol](#online-storage-expansion). The gateway and existing storage processes stay running. Keep using the same client endpoint throughout. The command requires all expected members, healthy replica pairs, active primary leases and a completed expansion plan. **Repeat the same node number** after a timeout. The 120-second command timeout leaves the replicated plan running. Wait for success before adding another member.

| First start option | Default | Meaning |
| --- | --- | --- |
| `--dir` | `./hourwing-data` | New directory or an empty private directory with mode `0700`. Keep its entire contents private, including the signing key and each node's disk. |
| `--listen` | `127.0.0.1:9201` | Loopback client HTTP address. Use `hourwing status --url http://IP:PORT` for an alternate port. |
| `--peer` | `127.0.0.1:9301` | First storage RPC address. Reserve six consecutive ports. Only port offsets for locally assigned storage IDs are used. |
| `--tablet-count` | 64 | Power of two from 8 to 4096. Tablet count stays fixed as storage grows. |
| `--wide-tenant NAME` | unset | Set `route_key_shared_k` to 32 for one named tenant. Send both writes and reads through `/r/NAME`. Other routes keep their normal shuffle width. |
| `--retention-period` | unlimited | Set retention for all storage members, including later joins. |
| `--memory-percent`, `--memory-budget-mib` | 60%, no additional cap | Divide the smaller of the host/container percentage and optional MiB cap into seven equal shares, one for the gateway and up to six local storage processes. Each share needs at least 16 MiB. Unused shares stay available to the host. These [process targets](#process-memory-targets) govern engine allocations and do not bound total RSS. |

Stop the foreground supervisor with Ctrl-C or SIGTERM. Restart with `hourwing start --dir ./hourwing-data`. First-start settings and assigned addresses are pinned. A second supervisor on that directory is refused. Restore a lost member's original directory before restarting. Never delete a member or edit its enrollment marker to force a new bootstrap. Disk loss, drain, removal, voter relocation and automatic changes to the original peer addresses are outside this command's scope.

#### Add a storage process on another host

Use the same build on both machines. In this example the first machine has private address `10.0.0.1` and the new one has `10.0.0.4`. Substitute real private addresses bound to the interfaces. Allow mutual peer connectivity on the chosen RPC ports, restricted to the participating hosts. Keep the gateway on loopback. For a separately managed client endpoint, strict access control or separate voter hosts, use the [manual topology](#distributed-storage--all-in-one-node).

1. Start a **new** cluster on the original host with reachable RPC addresses.

   ```bash
   hourwing start --dir ./hourwing-data --peer 10.0.0.1:9301 --wide-tenant large
   ```

2. After readiness, use a second terminal on the original host to authorize exactly one member. Check the destination IP and port first. Publishing the reservation pins that address.

   ```bash
   hourwing join --cluster ./hourwing-data --node 4 --peer 10.0.0.4:9301 --out ./invite-4
   ```

3. Transfer **only** the new `invite-4` directory over a trusted private channel, retaining mode `0700` and owner-only key access. It contains topology and the identity of node 4. The CA signing key stays on the original machine. Protect this directory as a credential. Keep it outside version control and give it to a single process on the specified machine. Preparing the invitation does not complete admission.

4. On the new host, run the storage process in the foreground. Use the same invitation and data directory on restarts. Options `--memory-percent` and `--memory-budget-mib` here apply to this individual process.

   ```bash
   hourwing join --cluster ./invite-4 --dir ./hourwing-data
   ```

5. Confirm completion on the original host. Use the same procedure with IDs 5 and 6, one at a time. Existing managed learners accept later, append-only peer additions after matching authenticated proposals from two distinct original voters. Each keeps its own updated manifest, so the original invitation can be used again on restart.

   ```bash
   hourwing join --cluster ./hourwing-data --node 4
   hourwing status --json
   ```

The `--cluster` argument names a local private **directory**. There is no public join endpoint. The regression uses separate processes, certificates and data directories on loopback. Independent-machine throughput and resilience remain [M1-G8 work](../ROADMAP.md#p1--scale-out-add-storage-nodes-under-load-v10-gate).

### Single-node mode

For evaluation and small installations that accept a single copy of the data, run one storage process that keeps the only replica of every tablet:

```bash
hourwing start --single-node --dir ./hourwing-single
```

**Writes require only local WAL durability (no second replica; a fresh write syncs its data and commit records locally, while an exact retry can reuse an in-window receipt without appending), and losing this disk loses acknowledged writes.** The process serves the HTTP API itself; there is no gateway. Startup logs a warning, `hourwing status` prints `RF=1 | WARNING`, and `/api/v1/status/cluster` reports `"replication_factor": 1` and a `durability` sentence (clusters report `2`). The first start decides the mode for the life of the directory.

| Option | Default | Meaning |
| --- | --- | --- |
| `--dir` | `./hourwing-data` | New directory or an empty private directory with mode `0700`. Keep its entire contents private: it holds the CA signing key. Back it up as one unit. |
| `--listen` | `127.0.0.1:9201` | Client HTTP address. A non-loopback address requires `--allow-anonymous`. |
| `--peer` | `127.0.0.1:9301` | Mutual-TLS RPC address of the node's own control plane. Private or loopback. **Fixed on first start.** |
| `--tablet-count` | `8` | Power of two in 2..=4096. **Fixed on first start.** One process gains little from more tablets. |
| `--retention-period` | unlimited | Saved on first start. A later value overrides it for that run. |
| `--memory-percent`, `--memory-budget-mib` | 60%, no additional cap | The [process target](#process-memory-targets) of this one process. |
| `--threads`, `--allow-anonymous`, `--log-format`, `--log-level` | As in the [flag reference](#complete-cli-flag-reference) | |

Stop the process with Ctrl-C or `SIGTERM`. It exits at once because no other node can take its tablets, and writes fail until it is back. Restart with the same command. A second process on the directory is refused. The directory holds `host.lock`, `initialized.json` and `state/`, which contains the one-peer `cluster.json`, the `tls/` identities and the data directory `node-1/`.

- **A lost disk stays lost.** Once node 1 has enrolled, a missing `state/node-1` or enrollment marker stops startup with `lost its data`. Hourwing never starts an empty replacement, which would silently drop every acknowledged write. Restore the whole directory from a backup or start a new one.
- **No path to or from a cluster.** `hourwing start` without `--single-node` and `hourwing join` refuse a single-node directory before changing anything. A one-peer manifest rejects `join_peers`. A cluster never drops to one replica: only a first start with one peer selects this mode. There is no in-place conversion in either direction.

### Distributed Storage / All-in-One Node

```bash
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/node-1 \
  --tablet-node 1 \
  --role all \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap
```

### Stateless Compute / Query Gateway

Zero local disk, zero Raft voting, zero node ID — scale horizontally behind a load balancer:

```bash
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/gateway \
  --listen 0.0.0.0:9200 \
  --threads 4
```

### Peer TLS Identities

```bash
hourwing cert --out DIR [--nodes N]
hourwing cert --out DIR --revoke node-N|gateway|CERT_FILE
```

The default is three storage nodes. For a new six-node cluster, run `hourwing cert --out DIR --nodes 6`. This creates `DIR/ca.pem` and `DIR/ca.key` (a private ECDSA P-256 CA valid for 10 years), an empty certificate revocation list `DIR/crl.pem` signed by the CA, and directories `node-1` through `node-N` and `gateway`. Each contains `ca.pem`, `cert.pem`, `key.pem` (5-year certificates, keys written `0600`) and a copy of `crl.pem`. Node certificates name `node-N.hourwing` and work as server and client. The shared gateway certificate names `gateway.hourwing` and works only as a client. Existing files are never overwritten, except `crl.pem` by `--revoke`. Repeating the command with the same node count reissues any missing identity directory from the same CA. Issuing a certificate does not change membership. `--nodes 1` issues the identities for a manually configured [single-node](#single-node-mode) manifest.

All peer RPC (Raft, replication, primary writes, reads, status) uses TLS 1.3 with mandatory client certificates from this CA. A client checks that the server is `node-<target>`, and a server takes the caller's identity from its certificate, so a request cannot name another sender. Gateways may only call client and status methods. At startup a process refuses a certificate that does not chain to its `ca.pem`, does not name exactly its own identity, or is revoked by its `crl.pem`.

#### Revoking a Certificate

`--revoke` adds a certificate to the CA's revocation list. `node-N` or `gateway` names an identity directory in `DIR`; any other value is the path of a certificate file of this CA. The command needs `DIR/ca.key`. It rewrites `DIR/crl.pem`, replaces `crl.pem` in every identity directory of `DIR`, and moves a named identity directory to `DIR/revoked/`, so that the next `hourwing cert --out DIR --nodes N` issues a replacement with a new key. Revocations accumulate, and revoking a certificate again changes nothing.

Every node and gateway rereads `crl.pem` in its `--peer-tls-dir` every two seconds. Once it applies a list, it refuses handshakes with a revoked certificate and closes its established connections with one, in both directions; its other connections continue and nothing restarts. Copy the new `crl.pem` into the identity directory of every process that does not read it from `DIR`.

- **Leaked node key**: revoke the node. The other processes cut it off as in a network partition. Allow for [failure detection and replica repair](#5-durability--fail-closed-contract). Stop it, issue its replacement identity, and start it on the same data directory: it rejoins and catches up.
- **Leaked gateway key**: all gateways share one certificate, so revoking it stops every gateway until it restarts with the replacement identity. Clients that also write to storage nodes are not affected.
- **Planned rotation without a gap**: move the identity directory aside (for example `mv DIR/gateway DIR/gateway.old`), issue the replacement with `hourwing cert`, restart the processes that use it, then revoke the old certificate by file: `hourwing cert --out DIR --revoke DIR/gateway.old/cert.pem`.

A process keeps the list in force when `crl.pem` disappears, and refuses a new list that does not verify against its CA, such as one of another cluster (every cluster's CA carries the same name), or that drops a revocation it applied. Only a restart applies a shorter list. `hourwing_peer_crl_revoked` reports how many certificates the list in force revokes, `hourwing_peer_crl_refused_total` counts refused lists, `hourwing_peer_certificate_revoked` is 1 when the list revokes the process's own certificate, and `hourwing_peer_revoked_total{event="handshake"|"connection"}` counts refused handshakes and closed connections. A leaked CA key still requires a new CA, new identities and a restart of every process.

### Single-Process Development Cluster

```bash
hourwing --tablet-cluster-dir /tmp/hourwing-dev --listen 127.0.0.1:9201 --threads 4
```

Runs three in-process storage nodes (`--tablet-nodes`, default `3`) and `--tablet-count` tablets (default `8`) under one directory. Use it for local development and PromQL conformance replays; it is not a production topology. The removed single-node engine's `--data-dir` flag is rejected with an error that points to [single-node mode](#single-node-mode).

### Operator Inspection & Cluster Membership CLI

```bash
hourwing status [--url http://127.0.0.1:9201] [--json] [--bearer-token-file /etc/hourwing/admin.token]
hourwing drain --node ID [--url http://127.0.0.1:9201] [--wait] [--timeout 120] [--bearer-token-file PATH]
hourwing undrain --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]
hourwing remove --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]
hourwing relocate-voter --from OLD_ID --to NEW_ID [--expected-membership-log-id TERM:NODE:INDEX --expected-voters 1,2,3] [--url http://127.0.0.1:9201] [--bearer-token-file PATH]
hourwing backup-inspect --node-dir DIR
```

The operator CLI uses plain HTTP to a node or gateway (`POST /api/v1/cluster/nodes/<id>/{drain,undrain,remove}` and `POST /api/v1/cluster/voters/relocate`). `hourwing status` exits nonzero for unhealthy local or poisoned storage. Use `hourwing status --json` to inspect `data.raft`, including `blocked_reason`. `hourwing backup-inspect` validates a backup directory without modifying it or truncating WAL tails.

**Online retirement applies to individually managed storage processes.** The `hourwing start` supervisor and [Helm chart](../deploy/helm/hourwing/README.md#adding-storage-nodes) do not support shrinking the storage set. To retire voter 1 after learner 4 has fully joined, use a surviving endpoint (`--url`) and supply the admin token if required.

1. Run `hourwing relocate-voter --from 1 --to 4`. The CLI fetches and prints `--expected-membership-log-id` and `--expected-voters`. Reuse both on retry. Even if `config_completed=true`, the CLI can exit successfully with a pending handoff. Wait for `applied_voter_configs` to be `[[2,3,4]]`, `leader` to be one of those voters and `pending_handoff` to be `false`. Do not repeat a completed swap or stop node 1 during handoff.
2. Run `hourwing drain --node 1 --wait`. Wait for zero primaries and secondaries, caught-up pairs and no expansion or rebalance. `remove` also requires all donor and migration references to clear.
3. Run `hourwing remove --node 1`. At least three storage nodes and a strict majority of the original `peers` must remain active. Before removing a founder, the cluster reconciles `cluster_meta.json` on the remaining founders.
4. On a removal timeout, inspect `pending_removals`. Wait for cleanup or retry the same removal. Confirm 1 is in `removed_nodes` and absent from `storage_nodes`, `members` and `learners`. Disable automatic restarts and stop node 1 permanently. Keep its manifest entry. Never reuse its ID.

For the next join, add one to the highest active **or removed** ID. The manifest still requires consecutive entries through that ID, at most six in total and no more than the tablet count for an expanded cluster. See [backup after retirement](online-backup.md#multi-host-workflow).

```bash
hourwing --version
```

Prints the release, the peer protocol versions it speaks and the cluster versions it runs, for example `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`. Check a new binary this way before a [rolling upgrade](compatibility.md).

### Complete CLI Flag Reference

| Flag | Values / Format | Default | Scope | Description |
| --- | --- | --- | --- | --- |
| `--role` | `all` \| `storage` \| `gateway` | `all` | Cluster | `all` accepts client traffic. Dedicated `storage` nodes reject client data requests with HTTP 403. Both run a Raft voter or learner according to node ID. `gateway` is stateless and uses no disk, node ID or retention period. |
| `--tablet-cluster-dir` | Path | — | `all`, `storage` | Persistent data directory for WAL, L0/L1 parts, catalogs, manifests, and Raft state. |
| `--tablet-config` | Path (`cluster.json`) | — | Cluster | Path to the JSON cluster manifest shared across all nodes and gateways. |
| `--tablet-node` | `1..=6` | — | `all`, `storage` | Local storage ID listed in `peers` or `join_peers`. |
| `--peer-tls-dir` | Path | — | Cluster | This process's identity from `hourwing cert`: `ca.pem`, `cert.pem` and `key.pem` (`node-N` for storage node N, `gateway` for gateways), and the optional `crl.pem`, reread every two seconds ([revocation](#revoking-a-certificate)). |
| `--tablet-bootstrap` | Boolean flag | `false` | `all`, `storage` | Required **only on first boot** of an empty `--tablet-cluster-dir` to initialize disk identity and Raft genesis. Omit on restarts. |
| `--retention-period` | Duration (`ms`/`s`/`m`/`h`/`d`/`w`) | From `cluster.json` (none = infinite) | `all`, `storage` | Overrides `retention_period` in `cluster.json`. Safe to change across restarts; expires parts atomically via manifest publication. |
| `--self-monitoring` | Boolean flag | From `cluster.json` (`false`) | Cluster | Enables built-in self-monitoring emission into the isolated `hourwing-internal` RouteKey. |
| `--self-monitoring-interval` | Duration (`>= 500ms`) | `15s` | Cluster | Overrides `self_monitoring_interval` in `cluster.json`. Minimum `500ms`. |
| `--listen` | `IP:PORT` | `127.0.0.1:9201` | All | HTTP listener address for Remote Write, PromQL, status, and `/metrics`. |
| `--peer-listen` | `IP:PORT` | The node's address in `peers` or `join_peers` | `all`, `storage` | Peer RPC listener. Without it, a node listens on its manifest address and waits up to 60 s for a host name to resolve to an address of this host. Set an unspecified, private or loopback address such as `0.0.0.0:9301` when a host name can briefly resolve to a previous IP, as for a rescheduled Kubernetes pod. Peers still dial the manifest address. |
| `--allow-anonymous` | Boolean flag | `false` | All | Allows a non-loopback `--listen` while strict authentication is off. Without it, such a process exits at startup with `refusing anonymous HTTP access`. Use only when every client that can reach the listener is trusted, for example behind an authenticating proxy. |
| `--threads` | Positive integer | Available CPU cores (fallback `4`) | All | Tokio multi-thread worker count. |
| `--memory-percent` | `1..=90` | `60` | All | Fraction of detected memory used to size local caches and admission controls. |
| `--memory-budget-mib` | Positive integer | Unset | All | Lower the process target on shared hosts. |
| `--label-cache-mib` | Nonnegative integer | Unset | Storage | Lower the label index target. Zero exercises the time-index scan path. |
| `--log-format` | `text` \| `json` | `HOURWING_LOG_FORMAT`, else `text` | Servers | Format of the log lines on stderr. See [Logs](#logs). |
| `--log-level` | Filter, such as `info,openraft=warn` | `HOURWING_LOG`, else `info` with OpenRaft replication retries at `error` | Servers | Default level and per-target levels. See [Logs](#logs). |
| `--tablet-nodes` | Positive integer | `3` | Development | In-process node count for the single-process development cluster (only without `--tablet-config`). |
| `--tablet-count` | Power of two | `8` | Development | Tablet count for the single-process development cluster (only without `--tablet-config`). |

### Logs

Servers, gateways and the development cluster write `tracing` events from Hourwing and the embedded OpenRaft to stderr, one line per event. Text lines carry a UTC timestamp, the level, the target (the Rust module) and `key=value` fields:

```text
2026-12-13T03:32:46.503938Z  INFO hourwing_cluster::control_plane: leading the control plane term=2 epoch_change_wait_s=6.9 storage_last_heard=1 0.5 s ago, 2 0.0 s ago, 3 0.5 s ago
```

With `--log-format json` (or `HOURWING_LOG_FORMAT=json`) each line is one JSON object with `timestamp`, `level`, `target`, `message` and the event's fields at the top level, ready for Loki, Elasticsearch or `jq`:

```json
{"timestamp":"2026-12-13T03:32:46.503938Z","level":"INFO","message":"handed Raft leadership","successor":2,"target":"hourwing_cluster::product"}
```

`--log-level` (or `HOURWING_LOG`) takes a default level, `target=level` pairs or both, separated by commas. Levels are `error`, `warn`, `info`, `debug`, `trace` and `off`, and a target matches itself and every module below it. Spaces are ignored. A misspelt level or an empty entry stops the process at start-up with exit code 2 instead of silently changing what is logged. The default, `info,openraft::replication=error,openraft::engine::handler::replication_handler=error`, keeps lifecycle, placement, election and membership events and drops OpenRaft's per-retry replication warnings while a voter is down; its heartbeat log still reports the first failure and the recovery. Use `info,openraft=debug` to trace an election, or `warn` for a quiet process. Lines describe the state of the process, not a stable interface: read `/api/v1/status/cluster` and `/metrics` from tooling instead.

### Process memory targets

For capacity planning, measure the active working set, distinct historical identities, scrape rate and series matched per dashboard separately. The [high-cardinality design](design-proposals/high-cardinality.md) describes which costs can move to disk and how to test cache pressure without losing historical results.

The server calculates a target once at startup. Linux uses the smaller of physical RAM and the lowest visible finite memory limit in the standard cgroup v2 or v1 memory hierarchy. macOS uses physical RAM. When detection fails, the server uses a 1 GiB capacity and sets `hourwing_memory_capacity_detected` to zero. The target is the selected percentage of this capacity, capped by `--memory-budget-mib`. Targets below 16 MiB are invalid.

The target controls **cache, query buffers and request admission**. The process allocates on demand. The target does not cap RSS. Durable series definitions, the primary identity map, active-series tracking, part metadata, temporary query buffers, replication and allocator overhead can take extra memory. Check `process_resident_memory_bytes` on Linux and leave room for those costs, file cache and other services. A request larger than its estimated write credit pool can still run alone within the existing protocol limits.

Each independent process calculates its own target. For three processes sharing a 16 GiB host, `--memory-percent 20 --memory-budget-mib 3072` on each would give three 3 GiB targets if no tighter cgroup applies. Measure the actual workload before sizing a deployment. The single-process development cluster splits its cache targets among its local storage pools. These options stay out of the replicated manifest and can change on restart.

| Component | Share of the process target | Behavior under pressure |
| --- | ---: | --- |
| Label indexes | 1/8, optionally capped | Three quarters of the label budget covers incremental indexes. The rest holds frequently requested exact postings with LRU eviction. |
| Part page indexes | 1/32 | Evict least recently used entries and decode from the pinned part on a miss. |
| HTTP write credits | 1/8, up to 1 GiB | Wait under existing admission deadlines. |
| Primary queue credits | 1/16, up to 192 MiB | Limit concurrent retained batches. The existing overload error applies when full. |
| Accounted query bytes | 1/4 | Shared by local query coordination and storage readers. Reject an over-budget operation with HTTP 503 and `errorType=query_memory`. |
| HTTP PromQL | Slots derived from the same 1/4 | Run 1–32 queries. Waiting counts against the query deadline. Short queries can pass known large waiters at most twice in succession. |
| HTTP reads and peer reads | 1/8 in 64 MiB slots per lane | Each lane has 1–16 slots. Keep separate replication and control capacity. |
| [Exemplars](#8-otlp-metrics--exemplars) | Per-request limits | Protobuf decoding allows 16 MiB of exemplar scratch space. Each request can add up to 100,000 exemplars. Excess exemplars are dropped and counted. Reads use the shared query budget. |

The byte pool tracks decoded series, selected merge and evaluation buffers, peer payloads and pending HTTP bodies. A buffer remains charged while a response owns it. Read slots still enforce separate concurrency limits. On a memory rejection, lower concurrency or narrow the selector and time range. Monitor `hourwing_memory_query_limit_bytes`, `hourwing_memory_query_retained_bytes`, `hourwing_memory_query_peak_bytes` and `hourwing_memory_query_rejections_total`. Some library scratch space, allocator overhead and transient allocations before measurement remain outside this pool.

Storage also builds **temporary identity pages** on the data volume. Each tablet keeps a writable tail for new identities. Larger directories and primary lookup tables move into immutable file mappings. Readers keep their previous version until they finish. The system rebuilds these files from durable data after restart. A rejected build leaves the existing index readable. Check disk space and I/O errors if `hourwing_identity_page_failures_total` increases. The two `hourwing_identity_{directory,allocator}_paged_series` gauges count installed rows. `hourwing_identity_mapped_bytes` includes older mappings still held by readers. Mapped size and physical memory use differ, since the operating system can retain or reclaim file pages. Allow free disk space for overlapping generations.

Compare `hourwing_identity_heap_buffer_bytes` (selected label, hash and slot buffer capacities) with `hourwing_identity_overlay_series` (pending directory and allocator definitions), `hourwing_identity_dirty_definitions` (entries since the manifest cut) and `hourwing_tablet_maintenance_pending_durable_staging_rows` (rows awaiting checkpoint). One series may appear in several counts. The buffer gauge excludes tree nodes, pending definitions, old snapshots and allocator overhead.

Two more gauges describe the writable portion. `hourwing_identity_overlay_payload_bytes` sums label lengths, label descriptors and packed allocator keys. A label can appear in both indexes. `hourwing_identity_slot_patch_bytes` counts key and slot bytes for sparse entries and corrections to immutable slots. Both exclude tree overhead, allocation slack and pinned snapshots. Track their trends alongside RSS. For wide labels the new payload needed to trigger an early seal stops growing at twice the local byte threshold, even when the old file is much larger.

An append-only seal keeps up to six sorted files for each identity index. The next seal combines adjacent small files. New sparse IDs can reuse earlier files even when the ID ranges overlap. A lookup checks each relevant range. A correction to an older row or a changed identity mapping triggers a complete rebuild. Fingerprint filters share one allowance across the files. A lookup always verifies the full identity on a positive match.

Track the rates of `hourwing_identity_seal_written_bytes_total`, `hourwing_identity_seal_replaced_bytes_total` and `hourwing_identity_seal_reused_bytes_total`. They count logical file sizes at each successful online installation. Written counts the new file, replaced counts previous inputs folded into it and reused counts untouched files shared with the next generation. Reuse can count the same file on successive seals. Recovery and discarded preparations are excluded. Use disk and RSS telemetry for actual I/O and residency.

Long label sets can trigger a seal before the normal row threshold. The new payload must clear three limits at once, 1 MiB, four times the per-tablet byte threshold, and 1/32 of the previous image size. The byte check is conservative and can defer a cut.

When overlapping readers hold an older directory, new definitions can accumulate in an overlay. Starting at 512 entries or a smaller batch with enough label bytes, maintenance copies the writable tail outside the pool lock. It reuses immutable files and checks the directory generation before installing the result. A queued write keeps the new representation in its pending state until the corresponding WAL barrier. Older readers keep their original view. Check `hourwing_identity_overlay_series` during sustained dashboard refreshes and after writes settle.

**Reading the cold index metrics**

- `hourwing_series_bounds_header_bytes` counts the index and block headers that stay on the heap as packed time ranges move to files. A singleton can have zero payload and still require headers. The gauge covers the current catalog and excludes reference counts, allocator overhead and pinned old snapshots.
- Compare `hourwing_storage_compact_staging_rows` with `hourwing_tablet_maintenance_pending_durable_staging_rows`. A batch of at least 64 floats with the same timestamp, start timestamp and origin can share a header in memory. Each such row holds a series ID and the original floating-point bits. Both gauges count rows across primary and secondary tablets. The on-disk format, checkpoint limits and admission charges stay the same.
- Track `hourwing_storage_l0_parts` and `hourwing_storage_l1_parts` for the current manifest's file counts. A fixed series population can still produce many small files. `hourwing_storage_retry_ledger_entries` counts retained retry receipts, including expired entries awaiting eviction. `hourwing_storage_retry_ledger_charge_bytes` reports the logical 80-byte charge per entry. It excludes allocator and tree overhead. All four values are per storage node, counting primary and secondary copies.

- The first access through a mapped view charges the entire scratch image to `hourwing_identity_touched_bytes`. Successful positional reads bypass that view and its charge. A successful release adds the image length to `hourwing_identity_released_bytes_total`. These metrics and `hourwing_identity_mapped_bytes` include temporary series time indexes and label generations. Adding `hourwing_label_index_page_bytes` to mapped bytes would count those files twice. Repeated lookups can fault the same data back in. Compare these measurements with independently sampled RSS.
- `hourwing_series_bounds_packed_bytes` counts packed per-series time ranges in the live catalog. `hourwing_series_bounds_heap_bytes` counts the portion still backed by heap blocks. A background worker moves blocks to scratch files when this portion exceeds a quarter of the label budget. Read snapshots can keep older blocks alive. Check `hourwing_series_bounds_paged_bytes_total` for progress and `hourwing_series_bounds_failures_total` for failed transfers.
- At high cardinality the label index can replace individual value strings with compact fingerprints. Exact matches still check the stored labels. Pattern queries may scan more candidates. A cache miss, failed page build or fingerprint collision cannot establish that history is missing.

When a tablet exhausts the shared incremental index allowance it drops that accelerator for the lifetime of the directory. Single-clause equality queries can cache a complete posting for one required label. The cache is scoped to a specific directory version and tenant. A new definition invalidates that directory's posting keys. Earlier snapshots remain usable. Other selectors and oversized postings can scan the time indexes and staging rows. All paths check the actual labels and visibility. Cold data remains subject to the same retention policy, read fences, and dual-replica write acknowledgements.

With a shared label budget and scratch storage, maintenance can [move a sealed label generation](design-proposals/high-cardinality.md#retiring-a-sealed-label-generation) out of the heap. It writes an unnamed, rebuildable file. An unsuccessful build keeps the old index in place. A query can still read the full directory or the time indexes when a page cannot restrict every branch.

Inspect `hourwing_memory_*`, `hourwing_label_cache_*`, `hourwing_part_pages_cache_*` and `hourwing_series_directory_entries` on `/metrics`. The label index metrics count physical entries, including possible duplicates from staged branches.

| Gauge | What it measures |
| --- | --- |
| `hourwing_label_index_series` | Entries in the incremental indexes, including paged generations |
| `hourwing_label_index_paged_series` | Subset whose local numbers and postings are in scratch files |
| `hourwing_label_index_heap_bytes` | Estimated index heap including page descriptors and filters |
| `hourwing_label_index_page_bytes` | Logical lengths of current label index files. Touched pages can contribute to process RSS. |

Use the directory count and the replica watermarks for storage checks. See the [mixed hot and historical probe](evidence/2026-12-12-memory-tiers.md).

---

## 2. Cluster Manifest (`cluster.json`)

Every storage node and stateless gateway loads the same `cluster.json`. Unknown JSON keys are rejected (`deny_unknown_fields`) to catch configuration typos early.

### Fixed-size storage clusters

New clusters can start with three to six storage processes. Four to six are experimental. Nodes 1–3 vote and elect the control-plane leader. Later nodes follow the catalog as non-voting Raft learners. Every storage node can own primaries and secondaries and serve reads and writes. A storage learner counts toward RF=2 durability when it holds a data replica. It cannot supply a missing control-plane vote. Inspect `data.raft.members`, `data.raft.learners` and `data.nodes` in `/api/v1/status/cluster`.

For a large tenant on six fresh nodes, use 64 tablets and set `"route_key_shared_k": {"large": 32}` before bootstrap. Use the same named route on writes and reads, e.g. `/r/large/api/v1/write` and `/r/large/api/v1/query`. This spreads the route across all tablets, increasing fanout for each batch. Measure the batch size and per-node headroom, including during failover. The anonymous default scope still uses four macro-segments. The bundled Compose example starts three storage nodes.

### Online storage expansion

Experimental, one node per step from three through six. Run the same expansion-capable build everywhere, including gateways. Keep the original `peers`, `cluster`, `tablets` and `route_key_shared_k` unchanged. A fresh deployment needs at least eight tablets to reach six nodes. For a wide tenant, 64 tablets give finer placement choices. A narrow tenant or a single hot tablet can still concentrate work on a subset of machines.

1. Check both replicas of every tablet are healthy and caught up and all primaries hold leases. Leave disk and I/O headroom for temporary third copies and ongoing WAL writes. Keep all existing processes running.
2. On the CA host, use `hourwing cert --out "$CA_DIR" --nodes 4` with the existing certificate directory. Give the new host only its own `node-4` directory. Keep the CA signing key off the storage hosts.
3. Add the following top-level field to the existing manifest. Replace the example socket with the new host's reachable private RPC address. Publish the complete file atomically to each gateway first, then each storage process and the new host. The watcher polls every 500 ms. Existing storage disks pin accepted additions in `tablet-joins.json`. Never delete or renumber a manifest entry or change an accepted address, even after retiring a node.

```json
{
  "join_peers": {
    "4": "10.0.0.4:9300"
  }
}
```

4. Start only node 4 with a fresh data directory, the shared manifest and the new certificate. For example, use a private peer socket in the manifest and a loopback HTTP listener on the new machine.

```bash
hourwing --tablet-cluster-dir "$NEW_DATA_DIR" --tablet-config "$CLUSTER_JSON" \
  --tablet-node 4 --peer-tls-dir "$NODE_TLS_DIR" --role all \
  --listen 127.0.0.1:9201 --tablet-bootstrap
```

5. Check `/api/v1/status/cluster` on an existing ingress. Wait for `data.raft.storage_nodes` to include 4, `data.raft.expansion` to be null, `data.raft.members` to remain `[1,2,3]`, and `data.raft.learners` to include 4. Confirm the original and new nodes are healthy, the new node has primaries and active series, and the tablets have two caught-up replicas. A configured address or a learner alone does not indicate completion.
6. Repeat with `--nodes 5` and then `--nodes 6`, appending one entry per step and keeping all earlier entries in `join_peers`. Use the matching `--tablet-node` and certificate on each new host. Restart enrolled nodes from their original disks without `--tablet-bootstrap`.

The leader checks peer agreement over mutual TLS before admitting each learner. Its placement plan uses active series per tablet at admission and primary counts. The target first takes secondary writes while streaming retained history under the repair budget. The incumbent continues to serve reads. The old backup remains a donor until the active pair verifies coverage. For a primary move the old holder revokes its lease, the leader advances the epoch and the old primary becomes the backup. Stable tablet IDs keep queries and late samples on the same history. The metadata quorum (`cluster_meta.json`) stays on the fixed founding `peers` set; `hourwing remove` therefore enforces that a strict majority of founding `peers` remains active and merges/backfills `cluster_meta.json` onto the remaining founding peers before retiring a founding node. The cluster can resume the plan from Raft after a restart.

During an addition each node can defer a scheduled checkpoint and compaction pass for up to 12 seconds while it has fewer than 250,000 staged rows and fewer than 24 closed WAL segments. The next pass is eligible as soon as either threshold is reached. The WAL still syncs for every group commit. Monitor `hourwing_tablet_maintenance_expansion_deferrals_total`, `hourwing_tablet_maintenance_pending_durable_staging_rows` and `hourwing_tablet_maintenance_closed_wal_segments` during and after the move. Keep room for temporary WAL growth alongside the retained replica.

During a handoff the HTTP path can refresh stale routes and retry some unavailable operations. Its four-second internal retry budget respects shorter query deadlines and preserves the original write identity. Every write still requires two durable copies. A slow or failed peer can still cause errors. Check per-stage latency, lag and coverage before each step. If admission stalls, compare manifest prefixes, certificates and node logs. Keep the accepted addresses and disks in place. Do not undo a join by editing the manifest. For a fully joined node, follow [online retirement](#operator-inspection--cluster-membership-cli).

### Placement after a return

The leader advertises a short retry hint during a planned departure, a replica
change or the last three seconds before detecting a missing owner when a
replacement is feasible. An ingress that sees an unavailable route can ask the leader once for a
fresh snapshot even on a fixed-size cluster. When it detects a transition, it
uses the same four-second retry budget as an online join. This hint conveys no
read or write authority. Attempts still use current leases, the same write
identity and two durable copies. This handoff retry does not cover quota refusals.

After a Remote Write `5xx`, client timeout or disconnect, the request may have
committed in full, in part or on no tablet. A [process crash trial](evidence/2026-12-13-local-pressure.md#abrupt-process-loss)
found points visible after `503`. An explicit Hourwing `408` means the server timed out
reading the body before ingestion. Waiting for admission can instead return `503`.

Back off and resend the same tenant and product route, protocol, timestamps and
complete compressed body. Each tablet deduplicates by request identity while it
retains the receipt (defaults of `600 s`, `65,536` entries and `8 MiB` per tablet).
Capacity can evict entries before expiry. Repacking, recompression, expiry or
eviction can make a retry overwrite a later correction at the same timestamp.
Reconcile such conflicts before retrying.

Each tablet also keeps local evidence for up to 32 recent replication frames, counted by `hourwing_storage_replica_replay_entries`. This lets the current primary repair a missing acknowledgement after the ordinary client receipt has expired. The secondary checks the write identity, digest, sequence, epoch history and durable prefix before replying. An unproved frame cannot advance the primary. These records stay on the receiving replica and do not extend the client retry window.

An explicit join takes priority. Otherwise the leader waits for four seconds of stable
placement in the same term. Every storage member must be healthy, installed at the
catalog epochs and able to participate in redistribution. A pending learner, retained
donor, departing member, incomplete replica or another move postpones the next batch.

For each role, the target is at most one tablet of difference between the most and
least loaded members. Primaries move first. The planner prefers promotion of an existing
complete copy and uses active series counts to choose among eligible tablets. It then
repairs the distribution of secondaries. A batch moves at most 32 tablets to one node.
The replicated plan uses the existing copy, coverage verification, lease revocation
and epoch change protocol. The three voters and the identity of each tablet stay fixed.

The status field `data.raft.expansion.kind` identifies an addition (`expansion`)
or a redistribution among existing nodes (`rebalance`). A new leader can use
earlier heartbeats for failure detection. Assigning an owner or returning a
copy requires a fresh placement announcement in its own term. A departing node
opts out. For senders without a term, a new announcement must arrive after
the detection interval has elapsed. Check `data.nodes[].repair.stalled_installations`
for assignments failing to install for at least ten seconds. The warning does
not authorize a promotion or change any coverage requirement.

During a planned handoff the old primary revokes its local lease permanently
for that epoch. For a remote primary, the leader first blocks renewals and
returns a fresh challenge. Only the still-running caller can echo it for the
same tablet, owner and epoch. A delayed shutdown message alone cannot cut
short a lease granted to a restarted process. Losing the reply or changing
leaders can cost a full lease wait. A timed-out Raft ownership change also
keeps renewals fenced until the change is visible or a later log entry has
applied in the same leadership term.

If a rebalance target goes offline, the leader can cancel the intent after
the replicated catalog marks that member unavailable and every affected
tablet has two healthy, fully covered owners elsewhere. Pending donors,
epoch changes and migrations prevent cancellation. An interrupted admission
keeps its plan. Check membership,
both role counts, valid leases and both copies' coverage before declaring a rollout
complete. After initial readiness, `/-/ready` can stay green even during a tablet failover.
Skew in series count or request rate alone does not trigger a move. The planner does
not drain disks or track free space. Leave capacity for the additional copy.
Use the same pre-release revision on all nodes. Earlier development builds cannot
replay the new redistribution command after it has entered the Raft log.

Active-series accounting is scoped to the current primary tablets. A handoff drops
the outgoing tablet's activity index and rebuilds only newly promoted tablets.
Expiry releases empty indexes and shrinks sparse ones. Durable historical definitions,
temporary identity pages and paged label indexes grow with distinct historical IDs. A cold
catalog traversal uses up to eight 64 KiB read windows for immutable packs. A writer
buffers up to 64 KiB before writing sequentially and syncing the pack.

Compare `hourwing_active_series` with `hourwing_series_directory_entries`.
The first counts identities active in the two-hour window. The second
includes retained history and local replica copies. Both can include system
traffic. The [activity index](design-proposals/high-cardinality.md#separating-activity-from-history)
shares a bitmap among nearby IDs with the same scope and deadline.
`hourwing_cardinality_buffer_bytes` measures per-tablet activity hash tables
and group buffers. It excludes expiry tree nodes, reservations and allocator
overhead. A busy writer can cause this optional gauge to be absent on a scrape.

Online maintenance can move cold identity and time-index data to scratch
files earlier when few IDs are active. A single node uses its exact active
count. Cluster nodes also estimate recent IDs in the local checkpoint stream,
including secondary copies. The estimate only affects scheduling. It can run
low after a restart or high for part of a 15-minute interval. In both modes each tablet can seal a label generation at
8,192 to 65,536 entries depending on its local share. One maintenance pass
can page up to eight generations with at most 65,536 rows in total. The public active count and quota checks still cover
primary tablets only. Compare
`hourwing_identity_heap_buffer_bytes` and `hourwing_series_bounds_heap_bytes`
with the rate of `hourwing_identity_seal_written_bytes_total`. Earlier cuts
can mean more scratch writes. A large checkpoint brings the next visit
forward to help drain staging under sustained writes. A visit that could
not acquire the pool lock or found another maintenance pass active waits
250 ms before retrying. A planned deferral does not trigger this retry.

On both deployments the maintenance loop checks page pressure at intervals
of 10 to 80 ms, depending on the ratio of mapped bytes to the label budget.
Only touched bytes above one quarter of the budget trigger a sweep.
`hourwing_identity_released_bytes_total` counts entire retired mappings,
including untouched ranges. The same file can contribute more than once.
Measure RSS and physical disk traffic independently.

The temporary identity indexes can also read sealed records by file offset.
Each file can hold one private descriptor, shared by all its readers. The
process reserves at most a quarter of its open-file limit, capped at 1,024
descriptors. On macOS this is the same pool used for remapping. A full pool
or a failed positional read falls back to the original mapping. The reader
holds that mapping only for the copy. This path can still bring cold pages
into RSS. The files remain anonymous and can be
rebuilt from durable data.

### Diagnosing storage latency

Scrape `/metrics` on the ingress and storage processes. The fixed `stage` label on
`hourwing_operation_seconds` identifies request handling, queueing, WAL admission,
replication, commit, repair and file syncs. Durations overlap. For example, the peer
round trip includes its disk flush. Do not sum stage percentiles.

| Stage | What the timer measures |
| --- | --- |
| `series_route`, `body_digest`, `sort_digest` | Within `decode_route`, decode and route samples, hash the original request for retry IDs, then order series and hash tablet contents. |
| `primary_queue`, `primary_group` | Time before a request starts and time to run a group of requests, respectively. A group can include multiple requests. |
| `primary_prepare_wait`, `replica_prepare_wait` | Time waiting for the node's exclusive pool lock before preparing a WAL batch. |
| `primary_prepare`, `replica_prepare` | Work under that lock before the WAL flush, including series resolution on the primary. |
| `primary_resolve`, `primary_publish` | Resolve identities and reserve cardinality inside `primary_prepare`, then reacquire the lock and publish the primary WAL result after `primary_flush`. |
| `write_verify` | Final ingress lease checks after dispatch, including checks for partially accepted writes. |
| `verify_routing`, `verify_lock_wait` | Per primary, time spent obtaining the current routing snapshot and then waiting to read the storage pool during final ticket verification. Reads and writes both use this path. Nodes check in parallel. |
| `session_write_wait` | Waiting for shared permission to modify files on the real filesystem. A concurrent sync can delay the write. |
| `session_sync_wait` | Waiting for exclusive access before a file or directory sync. The timer stops before the system call. |
| `wal_prefix_wait` | Time spent asleep waiting for earlier WAL positions and reacquiring the lock, summed across wakeups in one call. Only calls that waited contribute an observation. |
| `sync_data`, `sync_all` | The actual filesystem sync operations. |

On a stable loopback cluster, consecutive large write groups with slow replica flushes may briefly wait to share a local WAL barrier. `hourwing_primary_write_shared_flush_hints_total` counts opportunities, including waits that expire without a partner. `hourwing_primary_write_maintenance_yield_microseconds_total` records how long checkpoint workers yield to these writes outside the storage lock. A worker yields for at most 40 ms per opportunity with a 240 ms budget per pass. A backlog of at least 24 closed segments or estimated staging weight of at least 1/16 of the node target disables this pacing. RF=2 still requires a durable primary append, durable replica confirmation, durable primary commit and a current lease before success.

Compare both the rate of observations and their duration. A high conditional P99
for a handful of WAL waiters can coexist with a low request P99. The session
metrics include foreground and maintenance work on the process.

```promql
histogram_quantile(0.99, sum by (instance, stage, le) (rate(hourwing_operation_seconds_bucket[5m])))
```

`hourwing_operation_max_seconds` records lifetime maxima. Each file or directory
sync over 100 ms increments `hourwing_storage_slow_syncs_total`. During recovery a
new slow sync doubles the byte charge on subsequent copied pages for two seconds,
halving the sustained allowance from 32 to 16 MiB/s while pressure continues.
The existing one-second burst credit and page boundaries still apply. The foreground
write acknowledgment rule and the timeouts stay unchanged.

### Full Annotated Example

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
  "dead_node_delay": "5m",
  "disk_high_watermark_percent": 85,
  "disk_critical_watermark_percent": 95,
  "require_route_key": true,
  "auth_tokens_file": "tokens.json",
  "route_key_shared_k": {
    "prod:high-volume": 32
  },
  "cardinality_quotas": {
    "scopes": {
      "checkout:staging": {
        "max_active_series": 100000,
        "max_new_series_per_hour": 500000,
        "new_series_burst": 20000
      }
    },
    "tenants": {
      "checkout": {
        "max_active_series": 1000000,
        "max_new_series_per_hour": 2000000,
        "new_series_burst": 100000
      }
    }
  }
}
```

### Field Reference & Mutability Rules

Hourwing persists topology identity in `tablet-identity.json` on first boot to prevent accidental cross-cluster disk mixing. Operational policies are stripped before identity checks so operators can tune them cleanly across restarts.

| Field | Required | Type | Mutable on Restart? | Validation & Behavior |
| --- | :---: | --- | :---: | --- |
| `cluster` | Yes | String | **Immutable** | Non-empty cluster name recorded in disk identity and status APIs. |
| `tablets` | Yes | Integer (`u16`) | **Immutable** | Power of two in `2..=4096` (e.g. `16`, `32`, `64`). `32` is recommended for 3-node clusters. |
| `peers` | Yes | Map from ID to `IP:PORT` or `HOST:PORT` | **Immutable** | Three to six consecutive IDs starting at 1 with distinct addresses (`port != 0`): private/loopback/RFC 6598 (`100.64.0.0/10`) IPv4/IPv6 sockets (or addresses matching `peer_allowed_cidrs` / `HOURWING_PEER_ALLOWED_CIDRS`), or DNS host names. A name is resolved for every new connection and only allowed addresses are used, so a node keeps its identity when its IP changes. Above three nodes, provide at least as many tablets as nodes. ID `1` alone selects [single-node mode](#single-node-mode) with one replica. |
| `join_peers` | No | Map from ID to `IP:PORT` or `HOST:PORT` | **Append only, live** | Consecutive IDs after `peers`, distinct addresses under the same rules. Six total storage nodes maximum. Rejected with a single peer. See [online storage expansion](#online-storage-expansion). |
| `peer_allowed_cidrs` | No | Array of CIDR strings | **Mutable** | Optional list of additional IPv4/IPv6 CIDR prefixes allowed for peer RPC addresses (for example `["21.0.0.0/8"]` in non-RFC-1918 enterprise VPCs). By default Hourwing allows loopback (`127.0.0.0/8`, `::1`), RFC 1918 private (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), RFC 6598 CGNAT (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`). Invalid CIDRs or `/0` prefixes fail closed at startup. Can also be appended via `HOURWING_PEER_ALLOWED_CIDRS` (comma-separated). Undeclared public IPs remain refused. |
| `route_key_shared_k` | No | Map `RouteKey -> u16` | **Immutable** | Number of shared macro-segments (`1..=32`) assigned to a newly created user RouteKey. Default is `4`. Set to `32` to stripe that route across the entire slot space. |
| `retention_period` | No | Duration string | **Mutable** | Human-readable TTL (`ms`, `s`, `m`, `h`, `d`, `w`; e.g. `"7d"`, `"30d"`, `"15m"`). Omitting disables TTL expiration. Overridden by `--retention-period`. |
| `self_monitoring` | No | Boolean | **Mutable** | Default `false`. When `true`, nodes periodically emit runtime & storage metrics into `hourwing-internal`. Overridden by `--self-monitoring`. |
| `self_monitoring_interval` | No | Duration string | **Mutable** | Default `"15s"`, minimum `"500ms"`. Overridden by `--self-monitoring-interval`. |
| `dead_node_delay` | No | Duration string | **Mutable** | Default `"5m"`. How long a storage node may stay away before the interim replicas that replaced it copy the history it held. A node that returns sooner copies only the writes it missed and takes its tablets back. Read by the control-plane leader. |
| `disk_high_watermark_percent` | No | Integer (`u8`) | **Mutable** | Default `85` (valid `50..=98`, strictly below `disk_critical_watermark_percent`). Once a storage node's data volume reaches this used percentage (or its watermark report is missing/stale), the control plane stops assigning new primaries, secondaries, spares, or returned donors to it while existing tablets keep serving (2 percentage-point clearing hysteresis). |
| `disk_critical_watermark_percent` | No | Integer (`u8`) | **Mutable** | Default `95` (valid `51..=99`). Once reached, the storage node rejects new writes fail-closed (`503`) before `ENOSPC` can poison its pool, and the leader evacuates its primaries and secondaries in bounded batches strictly onto healthy non-draining, non-slow, fresh-watermark peers (`>= 2` eligible healthy peers required; never falls back onto high/critical/slow/unknown peers, and `drain` preflight rejects requests that leave insufficient healthy targets). |
| `require_route_key` | No | Boolean | **Mutable** | Default `false` (relaxed mode). When `true`, strict multi-tenant mode requires a valid RouteKey and Bearer token on every tenant API call (`auth_tokens_file` becomes mandatory). |
| `auth_tokens_file` | When strict | Path string | **Mutable** | Path to Bearer token credentials JSON (resolved relative to `cluster.json`'s parent directory). Rejected if `require_route_key` is `false`. Never auto-bundled by `tools/backup/online.py`; provision independently on restored clusters. |
| `cardinality_quotas` | No | Object (`scopes`, `tenants`) | **Mutable** | Per-RouteKey (`scopes`) and per-namespace (`tenants`) cardinality caps enforced on the storage primary. |

> **Security & Network Note**: Peer RPC is encrypted and mutually authenticated with the TLS identities above. Hourwing still requires peer addresses to fall within loopback, RFC 1918 private, RFC 6598 CGNAT (`100.64.0.0/10`), IPv6 ULA (`fc00::/7`), or explicitly configured `peer_allowed_cidrs` / `HOURWING_PEER_ALLOWED_CIDRS`; keep peer ports off untrusted networks and keep `ca.key` offline. Certificates are not part of the disk identity, so a cluster can move to a new CA by issuing new identities and restarting every process. Online V2 backup bundles never embed peer TLS private keys, and `tools/backup/online.py restore` requires `--isolation source-stopped|isolated-network` plus a fresh independent CA via `--new-tls-dir` (see [online-backup.md](online-backup.md)).

---

## 3. Multi-Tenant Routing (`RouteKey`) & Strict Authentication

### RouteKey Extraction Precedence

Clients specify their tenant scope using any of three standard mechanisms (evaluated in order):

1. URL path prefix: `/r/<route_key>/api/v1/...` (e.g. `POST /r/checkout:prod/api/v1/write`)
2. HTTP header: `X-Hourwing-Route-Key: <route_key>`
3. Prometheus/Mimir-compatible header: `X-Scope-OrgID: <route_key>`

A user `RouteKey` takes the form `<namespace>` or `<namespace>:<subkey>` (for example, `checkout` or `checkout:staging`). In relaxed mode (`require_route_key: false`), requests without an explicit RouteKey map to the `default` scope.

Relaxed mode accepts reads and writes without credentials, so a process serves it only on loopback listeners. A non-loopback `--listen` such as `0.0.0.0:9201` requires strict mode below or `--allow-anonymous`. Health and readiness probes stay public in both modes.

### Strict Mode (`require_route_key: true`) & `tokens.json`

When `require_route_key` is `true`, every client request must present `Authorization: Bearer <token>` matching an entry in `auth_tokens_file`:

```json
[
  {
    "bearer": "hw_live_admin_replace_with_random_secret",
    "principal": "platform-ops",
    "grants": [
      { "route": "*", "access": "read_write" }
    ]
  },
  {
    "bearer": "hw_live_checkout_writer_secret",
    "principal": "checkout-prom-agent",
    "grants": [
      { "route": "checkout:*", "access": "write" }
    ]
  },
  {
    "bearer": "hw_live_checkout_reader_secret",
    "principal": "checkout-grafana",
    "grants": [
      { "route": "checkout:prod", "access": "read" }
    ]
  }
]
```

- **`route` patterns**:
  - `"*"` — platform administrator grant across all scopes (also authorizes `/api/v1/status/cluster` and `hourwing status --bearer-token-file`).
  - `"<namespace>:*"` — wildcard grant matching `<namespace>` and `<namespace>:<subkey>` strictly on namespace boundaries (`acme:*` never matches `acme_corp`).
  - `"<namespace>"` or `"<namespace>:<subkey>"` — exact RouteKey grant.
- **`access` levels**: `"read"`, `"write"`, or `"read_write"`.
- Unauthorized or out-of-scope requests fail closed with HTTP `401` / `403` before topology lookup, preventing cross-tenant enumeration.

---

## 4. Cardinality Quotas

Hourwing enforces **cluster-wide hard ceilings** per exact RouteKey (`scopes`) and per tenant namespace (`tenants`) across reachable logical `(scope_group, tablet_id)` shards (never multiplied by storage-node count):

- `max_active_series` — cluster-wide maximum concurrent active series (`L`). An identity remains active until 2 hours after its latest sample timestamp, rounded up to the next minute. When most IDs move to a newer minute, the previous bucket shrinks in stages; remaining IDs keep their original expiry and quota charge. In-flight renewals of already-active series pin capacity across minute-boundary expiry (`held_expiry`) so concurrent writers cannot overshoot `L`.
- `max_new_series_per_hour` — cluster-wide sustained token-bucket refill rate (`R`) for newly created series, allocated proportionally to each shard's burst slice (`b_i == 0 => r_i == 0`).
- `new_series_burst` — cluster-wide burst capacity (`B`) for newly created series. Tokens are pre-deducted into a frozen `held` pool on reservation inside the write lock (occupying `cap - held` capacity until durable settlement or explicit rollback on failure/deduplication; RPC timeouts after local WAL durability never refund). Restart and primary takeover start from an empty rate bucket rather than gifting a free restart burst.

This build runs cluster version `1` only. Each shard receives a deterministic conservative `u128` slice (`sum(l_i) == L`, `sum(b_i) == B`, `sum(r_i) == R`) computed from reachable shuffle-sharding / dedicated slots. Only after a future raise to cluster version `2` can the control-plane Raft A1 quota ledger (`CpQuotaLedger`) and storage-only internal scheduling RPC (`38`) dynamically rebalance idle and surplus shard slices via two-phase freeze/drain/commit transfers under a strictly monotonic cluster minute lower bound.

**Product Defaults (cluster-wide per scope / tenant when omitted):**
- `max_active_series`: `2,000,000`
- `max_new_series_per_hour`: `10,000,000`
- `new_series_burst`: `2,000,000`

**Handling write `429` responses**

- An ingress sample or byte rate limit rejects the Remote Write attempt before dispatch. Slow down before retrying.
- A storage cardinality refusal identifies the product or tenant and the tripped quota. A tablet can exhaust its share before the cluster hits its limit. Check `shard_limit` and `cluster_limit` where present. New-series rate errors report `requested`, `available`, `burst`, `refill_per_hour` and `retry_after_ms`, which can be `null`. The reason distinguishes `refillable_no_concurrency_estimate`, `zero_refill_rate`, `exceeds_burst_capacity`, `pending_inflight_reservations` and `waiting_for_cluster_budget`.
- Contributor hints cover only this product on the rejecting node's primary tablets. Churn attribution uses the last 15 whole-minute buckets (including the current in-progress minute, covering at most 899 whole seconds) and can be incomplete. Check `attribution_scope`. For active-series refusals, `top_metrics` uses active counts when available. Rejected-batch hints are separate. Use the cardinality API below for cluster-wide rankings.
- A replica can pause new or unverified series during identity-page recovery. Check disk space, I/O errors and `hourwing_identity_page_failures_total` and wait for recovery. Increasing quotas will not clear this pause.

Either storage refusal can reject the whole tablet batch, including existing series, while other tablets commit. Remote Write 2.0 `429` responses count confirmed floats, histograms and exemplars in `X-Prometheus-Remote-Write-Samples-Written`, `X-Prometheus-Remote-Write-Histograms-Written` and `X-Prometheus-Remote-Write-Exemplars-Written`. An ingress rate refusal sets all three to zero. Zero applies only to that type on this attempt. A simultaneous storage or receipt verification failure can return `503` without counts. Do not split the request by count. Follow the [same retry rules](../README.md#what-clients-see-during-cluster-failures) as for `503`.

**Churn Governance & Cardinality API (`/api/v1/status/cardinality`):**
- Enabled by default (`cardinality_quotas.governance_enabled: true`; set `false` to disable schema and windowed churn tracking while keeping cluster-wide cardinality quotas intact).
- Query `GET /api/v1/status/cardinality?window=15m&limit=10` (diagnostic auth) or route-scoped via `/r/<route_key>/api/v1/status/cardinality`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID` (all route channels enforce tenant read authorization before scope lookup, never falling back to global status, and hide node-internal `tracked_schemas`/`sketch_bytes` and peer IDs).
- Computes exact per-series churn attribution via per-ID minute XOR/OR bitmaps under a bounded 64 KiB dual-layer page budget and negotiated v2 paginated RPC `34`, separating `pure_churn_by_label`, `initial_distribution`, `recombination_new_series`, and `incomplete_new_series`, alongside S4 `coverage` completeness (`requested_window_seconds`, `bucket_start_ms`, `effective_start_ms`, `as_of_ms`, `covered_seconds`, `coverage_ratio`, `window_complete`, `baseline_complete`, `history_complete`, `current_minute_in_progress`, `coverage_status`) and categorized `failure_reasons`.
- **Window alignment, rate denominator & estimation semantics:** `window` defaults to `15m` (`900` s, clamped to `60s`–`3600s`; Console offers `5m`, `15m`, and `60m`) and aligns to whole-minute buckets (`ceil(window / 60s)` buckets ending at the current in-progress minute, anchored to the whole-second request cutoff `coverage.as_of_ms`). For whole-minute windows such as the default `15m` (`900` s), the 15 minute buckets span 14 completed minutes plus the elapsed portion of the current minute, so a single response covers `840`–`899` whole seconds (at most `899` whole seconds rather than an exact rolling 900 seconds; at most `window_seconds - 1` for any whole-minute window) and reports `coverage.coverage_status: "current_minute_in_progress"` (`window_complete: false`, `current_minute_in_progress: true`) even when `history_complete` and `baseline_complete` are both `true`. Reported `new_series_per_sec` and `attributed_per_sec` divide window counts by the requested `window_seconds` (for example `900`), not `coverage.covered_seconds`. `distinct_new_values` uses an exact-up-to-32 / 256-byte HyperLogLog sketch on `top_labels` (and as fallback in `churn_attribution` when exact per-series distinct counts are unavailable), and `coverage.as_of_ms` has whole-second granularity so writes within the same second can share the same timestamp.

---

## 5. Durability & Fail-Closed Contract

Both deployment modes use local write-ahead logs. The deployment mode fixes the data replica count. Adding storage nodes, changing the gateway role or restarting a node does not change it. The [proposal for selectable replication on new clusters](design-proposals/ingestion-and-durability.md#proposed-local-wal-policy) has no CLI flag or manifest field today. Neither mode requires Kafka.

- **Cluster writes (RF=2)**. Each affected tablet must sync fresh data to both replicas' WALs and commit on its primary. Remote Write returns `204 No Content` after receipt verification. [OTLP/HTTP](#8-otlp-metrics--exemplars) reports conversion losses separately. While routing marks the replica healthy, an exact retry can reuse a retained commit receipt without rechecking the secondary.
- **Per-tablet commit visibility & fail-closed reads**. Each tablet commits independently on its primary, so a single multi-tablet Remote Write batch is not atomically visible across tablets until the request is acknowledged; during failover or primary lease expiry, reads fail closed (HTTP `503`) instead of serving stale values. See the [Alerting Guide](alerting.md#freshness-failover--cross-tablet-visibility) for `query_offset` and rule-evaluator error monitoring recommendations.
- **Under-replicated cluster**. The cluster never downgrades to RF=1. New writes that cannot obtain a second durable copy fail closed (`503`).
- **Single-Node Mode** is the only one-replica configuration. It is chosen by a one-peer genesis manifest and never entered by a cluster. It requires only local WAL durability (a fresh write syncs its data and commit records locally, while an exact retry can reuse an in-window receipt without appending), and a lost disk loses acknowledged writes.
- **Cluster replica repair**. The default failure detector waits for more than 8 seconds without a heartbeat. Planned shutdown signals departure directly. Replacing a lost replica requires a quorum, an eligible live node and safe lease handoff, so detection alone gives no recovery deadline. Where possible the leader assigns an interim replica on another live node. The interim replica can accept new writes before it has the history. Each new write still needs two durable copies. The absent node keeps its data as a read-only donor. A node that returns within `dead_node_delay` copies only the writes it missed and takes its tablets back. After `dead_node_delay` the interim replica copies the history in bounded, resumable slices at up to 32 MiB/s per node and becomes a full replica. Reads that need history fail closed with a coverage error while no replica can supply it.
- **Backfill progress** is saved with each page. A reply is limited to 96 MiB even when all samples have the same timestamp. The limit applies to the encoded reply, not the process's memory. The cluster status API reports `primary_caught_up`, `secondary_caught_up` and `secondary_backfill_started` per tablet. Matching committed sequence numbers alone do not prove historical coverage.
- **Repair diagnostics** in `nodes[].repair` include rows, bytes and pages copied since process start, the last successful page time (`last_backfill_success_ms`, Unix milliseconds, zero before the first success), and the most recent failed attempt (`last_backfill_failure`). The failure records the tablet and the failed stage per source. An empty source map means no donor was available. A later success does not erase this history. Use the per-tablet coverage flags for current readiness and node logs for full error details.
- **Before the `v0.1.0` release**, keep all storage nodes and gateways on one revision, including for release candidates. Follow the [stop, backup and restore precautions](compatibility.md#releases) before changing builds.
- **Planned Shutdown**: `SIGTERM` moves the node's primaries to their secondaries (revoking its leases first, so the switch does not wait for them to expire), sets up interim replicas, hands Raft leadership to another voter and drains HTTP requests before the process exits. A crash waits for failure detection and lease expiry instead.
- **Readiness (`/-/ready`)**: A storage node or gateway answers `200` only after it has seen every tablet served by a healthy primary that holds a valid lease. This covers the catalog bootstrap and the first lease heartbeats. A newly elected control-plane leader keeps renewing current leases during its post-election silence window, so readiness does not wait for it. Once it has answered `200`, a process stays ready while its storage is healthy and it can reach the control-plane catalog, so a later failover of single tablets does not withdraw every process from the load balancer. `/-/healthy` reports only local storage health.
- **Physical Fault Domains**: Deploying three processes or Docker volumes on one physical machine verifies protocol logic and process-crash recovery (`SIGKILL`/`SIGTERM`), not physical disk or host failure. Production RF=2 durability requires placing nodes `1`, `2`, and `3` on three independent hosts with separate physical disks.

---

## 6. Docker Container Environment Variables

The official container entrypoint ([`deploy/docker-compose/entrypoint.sh`](../deploy/docker-compose/entrypoint.sh)) maps environment variables directly to `hourwing` CLI flags and automatically passes `--tablet-bootstrap` only when `$HOURWING_DATA_DIR/tablet-enrolled` does not yet exist:

| Environment Variable | Default | Maps To |
| --- | --- | --- |
| `HOURWING_ROLE` | `all` | `--role` (`all`, `storage`, or `gateway`) |
| `HOURWING_NODE_ID` | *(required for `all`/`storage`)* | `--tablet-node` (a storage ID from `peers`) |
| `HOURWING_DATA_DIR` | `/var/lib/hourwing` | `--tablet-cluster-dir` |
| `HOURWING_CONFIG` | `/etc/hourwing/cluster.json` | `--tablet-config` |
| `HOURWING_PEER_TLS_DIR` | `/etc/hourwing/tls/node-$HOURWING_NODE_ID`, or `/etc/hourwing/tls/gateway` for gateways | `--peer-tls-dir` |
| `HOURWING_LISTEN` | `0.0.0.0:9201` | `--listen` |
| `HOURWING_PEER_LISTEN` | *(unset)* | `--peer-listen` |
| `HOURWING_ALLOW_ANONYMOUS` | *(unset)* | `--allow-anonymous` (`true` or `1`). Required with the default `HOURWING_LISTEN` unless `cluster.json` enables strict mode. |
| `HOURWING_THREADS` | `2` | `--threads` |
| `HOURWING_MEMORY_PERCENT` | `60` | `--memory-percent` |
| `HOURWING_MEMORY_BUDGET_MIB` | Unset | `--memory-budget-mib` |
| `HOURWING_LABEL_CACHE_MIB` | Unset | `--label-cache-mib` |
| `HOURWING_RETENTION_PERIOD` | *(unset — uses `cluster.json`)* | `--retention-period` |
| `HOURWING_SELF_MONITORING` | *(unset — uses `cluster.json`)* | `--self-monitoring` (`true` or `1`) |
| `HOURWING_SELF_MONITORING_INTERVAL` | *(unset — uses `cluster.json`)* | `--self-monitoring-interval` |
| `HOURWING_LOG_FORMAT` | *(unset — `text`)* | Read by `hourwing` itself, as `--log-format` |
| `HOURWING_LOG` | *(unset — the default filter)* | Read by `hourwing` itself, as `--log-level` |
| `HOURWING_PEER_ALLOWED_CIDRS` | *(unset)* | Read by `hourwing` itself; comma-separated IPv4/IPv6 CIDRs appended to `peer_allowed_cidrs` (fail-closed on invalid CIDR or `/0`) |

---

## 7. Build-Time Allocator Configuration

Linux and macOS builds use jemalloc by default. Each process starts with `narenas_ratio:0.25,dirty_decay_ms:800,muzzy_decay_ms:0`. Fewer arenas share freed buffers across workers. Shorter decay lets the OS reclaim unused pages sooner after large writes. These settings control reuse and reclamation. The RSS of a busy service also includes live objects, stacks and mapped files and can exceed the [process target](#process-memory-targets).

The trade-off is more allocator contention or page faults under heavy concurrency. For a comparison under the same load and memory targets, set `_RJEM_MALLOC_CONF` before launching the process. For example, `_RJEM_MALLOC_CONF=narenas_ratio:4,dirty_decay_ms:10000,muzzy_decay_ms:0` restores the upstream ratios and decay times. Each process reads its environment at startup. To build with the system allocator instead, run the following commands from the repository root.

```bash
cd engine
cargo build --release --locked --no-default-features -p hourwing --bin hourwing
```

---

## 8. OTLP Metrics & Exemplars

**OTLP metrics.** OpenTelemetry SDKs and the Collector's `otlphttp` exporter (`otlp_http` from Collector 0.167, which still accepts the old name) write to `/api/v1/otlp/v1/metrics`, the path Prometheus uses; with the Collector, set the exporter's `metrics_endpoint` to it, because the exporter otherwise appends `/v1/metrics` to its `endpoint`. A tenant writes to `/r/<tenant>/api/v1/otlp/v1/metrics`, with the same tokens as remote write. Requests are protobuf (`Content-Type: application/x-protobuf`) or JSON (`application/json`), uncompressed or with `Content-Encoding: gzip`, `deflate` or `zstd`, up to 32 MiB as sent and 64 MiB decoded.

```yaml
exporters:
  otlphttp/hourwing:
    metrics_endpoint: http://hourwing:9201/api/v1/otlp/v1/metrics
    compression: gzip
```

Metrics get the names Prometheus 3 gives them by default: `http.server.duration` in `ms` becomes `http_server_duration_milliseconds`, a monotonic cumulative sum gains `_total`, `job` is `service.namespace/service.name` and `instance` is `service.instance.id`, and the other resource attributes go to `target_info`. Explicit-bucket histograms become `_bucket`, `_count` and `_sum` series, exponential histograms become native histograms. The [design](design-proposals/otlp-and-exemplars.md) lists every rule. Delta temporality is not accepted: convert it in the Collector, for example with the `deltatocumulative` processor.

HTTP `200 OK` means all converted chunks met the [write acknowledgement rules](#5-durability--fail-closed-contract). Check `partial_success.rejected_data_points` and `partial_success.error_message` (JSON `partialSuccess.rejectedDataPoints` and `partialSuccess.errorMessage`) for conversion rejections. Correct the rejected input instead of replaying accepted points.

Errors use `google.rpc.Status`. Fix malformed (`400`), oversized (`413`) or unsupported (`415`) requests. A body-read timeout (`408`) occurs before ingestion. A converted chunk can fail with `429` or `503` after earlier chunks committed. Retry identity is computed per converted chunk. Before replaying the whole request, address the refusal, back off and reconcile any same-timestamp corrections that a replay outside the retry window could overwrite.

**Exemplars.** Remote Write 1.0, Remote Write 2.0 and OTLP exemplars are accepted, and `GET` or `POST /api/v1/query_exemplars?query=…&start=…&end=…` returns them as Prometheus does, so Grafana can link a metric to its trace. Only accepted exemplars are durably persisted on disk through the same tablet storage path as samples:

- Valid exemplars travel inline with their series' tablet write through the shared WAL (`WAL_FLAG_HAS_EXEMPLARS`), RF=2 replication (or local disk in single-node mode), L0/L1 part files (format v3), compaction and HashSplit, streaming backfill, and retention TTL. Committed exemplars survive replica failover and full cluster restarts.
- Non-exemplar writes incur zero extra WAL, wire, or disk bytes, and PromQL sample/rate queries skip exemplar blocks completely.
- Exemplar labels follow Prometheus' rules: valid UTF-8, non-empty unique names, and at most 128 characters total across names and values; invalid exemplars or exemplars exceeding the per-request limit (100,000 exemplars / 16 MiB decoder scratch) are dropped without rejecting valid metric samples.
- `GET|POST /api/v1/query_exemplars` routes through `plan_query_fanout` to each tablet's serving primary (`EXEMPLAR_READ`), uses the tablet's inverted label index to prune candidates without touching other tenants' L0 sections, verifies every primary read lease before returning, and enforces the query memory allowance (8 MiB per tablet reply, 32 MiB before merge, 16 MiB HTTP response).

| Metric | Meaning |
| --- | --- |
| `hourwing_exemplars_accepted_total` | Exemplars durably committed on acknowledged writes |
| `hourwing_exemplars_dropped_total{reason}` | `invalid` labels, `request_limit` per-request count/scratch cap, or `rejected_tablet` on partial quota rejection |
