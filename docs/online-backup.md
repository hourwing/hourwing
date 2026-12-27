# Hourwing Online Consistent Cluster Backup & Restore (V2)

Hourwing supports **online consistent cluster backups without stopping client writes** via the V2 online backup protocol (`POST /api/v1/cluster/backup/v2/cut`, `GET /api/v1/cluster/backup/v2/status`, `POST /api/v1/cluster/backup/v2/cleanup`, `hourwing backup-inspect`, and `tools/backup/online.py`), complementing the stopped-cluster offline backup tool (`tools/backup/offline.py`).

Legacy V1 endpoints (`/api/v1/cluster/backup/cut`, `/api/v1/cluster/backup/cleanup`) and legacy V1 RPC 37 destructive stages are disabled on V2 nodes (no silent downgrade). `tools/backup/online.py verify` refuses legacy `hourwing-online-v1` bundles by default; pass `--legacy-integrity-only` only for forensic file-integrity inspection (which does not prove V2 cut consistency).

---

## 1. Consistency Contract & Coordinated V2 Cut

Let **Event `T`** be the moment the Raft leader coordinator receives the last valid `FrozenV2` reply and before it sends the first `HintsChunkV2` / `CaptureV2`. Every active storage node's write freeze, metadata freeze, and maintenance pause remain continuously active from `T` through the cluster's last `CaptureV2`, proved by a post-capture `CheckV2` round and leader ReadIndex barrier verification.

- **Included**: Every acknowledged write and metric metadata update committed before `T` (subject to active retention policy) and the exact Raft catalog / membership state at cut point `K`.
- **Excluded**: Writes initiated after `T`. Requests straddling `T` are reflected according to each tablet's actual committed state at `T` (cross-tablet request atomicity is not claimed).
- **Timestamps**: The V2 receipt separately records `t_observed_ms` (coordinator wall-clock at `T`), `unfrozen_at_ms`, `completed_at_ms`, and `freeze_ms`. Wall-clock fields are diagnostic only; consistency is proved by cut point `K` and monotonic per-node freeze generations.

### Cut Phases (`RPC 37` V2, `<cluster-dir>/backups-v2/<cut_id>/`)

1. **`ProbeCapabilitiesV2`**: Zero-side-effect probe across all active nodes `N`, verifying every node speaks V2 (`protocol_version = 2`) and shares a single cluster CA (`source_ca_sha256` and per-node `source_leaf_spki_sha256`).
2. **`ReserveV2`**: Exclusive `0700` `mkdir` of `<cluster-dir>/backups-v2/<cut_id>`, atomic `owner.json` (`cut_id`, 128-bit random `attempt`, per-node 128-bit `nonce`, `coordinator_node_id`) + `fsync`, monotonic non-reopenable write-freeze generation (`Reserved`), and warm-up L0 checkpoint before freezing writes.
3. **Catalog Proposal Barrier (`L`, `K0`)**: The Raft leader closes its `ProposalAdmissionGate`, drains in-flight catalog proposals, commits a `write_blank()` barrier entry `L`, and computes the canonical cut point:
   `K = (cluster_identity_digest, cluster_version, catalog_version, L, membership_log_id, membership_digest, catalog_digest, active_node_ids, topology_digest)`.
4. **`FreezeV2`**: Every node settles at `L`, confirms `K0`, pauses maintenance/retention publication and drains any in-flight maintenance step, freezes `cluster_meta.json` (`apply_local_metadata`) and fixes its snapshot under `persist_lock`, transitions `PrimaryWrites` (`Reserved -> Frozen`) draining all in-flight primary groups, and returns authoritative primary commit watermarks.
5. **Sharded `HintsChunkV2` & `CaptureV2`**: Per-node local secondary hints are sharded strictly below the `64 KiB` RPC 37 request frame limit (supporting 4096+ tablets with 64-bit sequences). Each node validates hints before advancing secondaries, checkpoints staging to L0, hard-links immutable `.part`/`.hwc` files, copies `MANIFEST`, active/closed WALs (including empty WALs), `tablet-enrolled`, `tablet-identity.json`, `raft-state.json`, optional `tablet-joins.json`, and optional `cluster_meta.json` into `payload/`, re-inspects the **archived** `payload/raft-state.json` to confirm `K_file == K0`, and transitions `Frozen -> Captured`.
6. **`CheckV2` & Leader Barrier Re-check**: Issued only after all `N` nodes finish `CaptureV2`. Every node transitions `Captured -> Checked` proving its local freeze stayed continuously valid and `K1 == K0`; the leader runs ReadIndex and verifies term, proposal gate, and `L` are unchanged.
7. **`ReleaseV2` (RAII)**: Immediately unfreezes primary writes, metadata, maintenance, and the leader proposal barrier before hashing begins.
8. **Async `FinalizeV2` / `FinalizeStatusV2`**: Outside the freeze window, each source node streams every `payload/` file computing SHA-256 and atomically publishes `<snap_dir>/complete.json` (outside `payload/`, never self-hashed). The coordinator polls until all `N` nodes complete and publishes the `hourwing-online-v2` receipt.

---

## 2. HTTP Endpoints

All backup endpoints are blocked under tenant-scoped `/r/<tenant>/...` paths (`404`) and require diagnostics/admin authorization when strict auth is enabled. Requests sent to a follower or stateless gateway are forwarded over mTLS peer RPC to the current Raft leader.

- `POST /api/v1/cluster/backup/v2/cut`: Optional body `{"cut_id": "<id>", "wait_ms": 5000}`. Returns `{"state": "pending", "attempt": "..."}` or `{"state": "complete", "receipt": {...}}`.
- `GET /api/v1/cluster/backup/v2/status?attempt=<attempt>` (or `POST` with `{"attempt": "..."}`): Idempotent async Finalize poll returning `pending`, `complete` (with full V2 `receipt`), or `failed`.
- `POST /api/v1/cluster/backup/v2/cleanup`: Body `{"cut_id": "<id>", "attempt": "<att>", "nodes": [{"node_id": 1, "nonce": "..."}, ...]}`. Atomically moves owned `<backups-v2>/<cut_id>` directories to `.trash/` and unlinks them only when `owner.json`, inode, and non-symlink checks pass. Reports any unreachable node IDs explicitly instead of guessing.

---

## 3. Multi-Host & Single-Host CLI Workflow (`tools/backup/online.py`)

V2 backup bundles (`format: "hourwing-online-v2"`) **never carry TLS private keys or `ca.key`** and never automatically read `auth_tokens_file`. Record the independent receipt digest `R` and bundle digest `D` in separate trusted storage.

### Run from the extracted native archive

On each tool host, verify the native archive against `SHA256SUMS` and enter its root. Match the deployment's exact Hourwing version and the tool host's OS and architecture. Image and Helm users need this archive too. Keep `tools/backup/online.py` and its import `offline.py` together. Both use Python 3.9+ with the standard library. Restore also needs `openssl` (`x509`, `pkey`, `verify`) on PATH. Run as the data owner with private staging directories and atomic no-replace rename support (Linux with `/proc/self/fd` and `renameat2`, or macOS with `renameatx_np`).

```bash
umask 077
./hourwing --version
python3 -B tools/backup/online.py --help
```

Set `W` to a private work directory outside the archive and data tree. Use a regular file containing the deployed `cluster.json` as `CFG`. Bind each inspection to the packaged binary below. For a managed `./hourwing start --dir "$LIVE"` cluster, use `$LIVE/state/cluster.json` and snapshot root `$LIVE/state`. Where snapshots live on separate volumes, run `export-node` with access to each node's own volume and its `backups-v2/<cut_id>` directory. HTTP access alone cannot export the files.

### Multi-Host Workflow

```bash
# 1. Trigger cut on any node or gateway; save cut receipt and record R (receipt_sha256)
python3 -B tools/backup/online.py cut \
  --url "$URL" --bearer-token-file "$TOKEN" \
  --cut-id nightly-01 --receipt "$W/cut.json"

# 2. On each storage host i, verify owner.json, complete.json (against R), and payload hashes
python3 -B tools/backup/online.py export-node \
  --receipt "$W/cut.json" --receipt-sha256 "$R" \
  --node "$i" --snapshot "$SNAP" --out "$W/export-$i"

# 3. Transfer each export-$i directory over your approved encrypted channel to the assembly host
python3 -B tools/backup/online.py assemble \
  --receipt "$W/cut.json" --receipt-sha256 "$R" \
  --node-dir "1=$A" --node-dir "2=$B" --node-dir "3=$C" \
  --config "$CFG" --backup "$W/bundle" \
  --hourwing-bin "$PWD/hourwing"

# Save the sha256 printed by assemble separately as D.
# 4. Verify the assembled V2 bundle offline (runs read-only `hourwing backup-inspect` on every node)
python3 -B tools/backup/online.py verify \
  --backup "$W/bundle" --sha256 "$D" \
  --hourwing-bin "$PWD/hourwing"

# 5. Clean up temporary per-node snapshots ONLY after bundle publish & verification pass
python3 -B tools/backup/online.py cleanup \
  --url "$URL" --bearer-token-file "$TOKEN" \
  --receipt "$W/cut.json" --receipt-sha256 "$R" \
  --backup "$W/bundle" --sha256 "$D" --hourwing-bin "$PWD/hourwing"
```

### Single-Host Convenience Command

```bash
python3 -B tools/backup/online.py create \
  --url http://127.0.0.1:9201 \
  --config "$LIVE/state/cluster.json" \
  --backup "$W/bundle" \
  --snapshot-root "$LIVE/state" \
  --hourwing-bin "$PWD/hourwing"
```

For strict auth add `--bearer-token-file "$TOKEN"`. Add `--keep-node-snapshots` to defer cleanup. By default `create` runs `cut -> assemble -> verify -> cleanup`. Cleanup runs **only** after the bundle is atomically published and re-verified; if cleanup fails on any node, the published bundle is preserved and the error is reported with retry instructions.

### Read-Only Node Inspection

```bash
./hourwing backup-inspect --node-dir /path/to/bundle/data/node-1
```

Validates `tablet-enrolled`, `tablet-identity.json`, `raft-state.json` (emitting cut point `K` and expected tablets), V1/V2 `MANIFEST`, live catalog packs, L0/L1 part checksums, and WAL frame CRCs without writing to disk, acquiring locks, or truncating torn tails.

---

## 4. Isolated Restore & Mandatory Fresh CA (B2 Protection)

Restoring a live backup under the source cluster's peer CA risks accidental cross-cluster mTLS connections with the original nodes. `online.py restore` therefore enforces **both**:

1. Explicit operational isolation acknowledgement: `--isolation source-stopped` (source cluster stopped and clients/peers isolated) or `--isolation isolated-network` (isolated DNS, peer, gateway, and client network).
2. Mandatory fresh independent CA: `--new-tls-dir` generated in a new empty directory via `hourwing cert --out "$NEW_CA" --nodes "$H"` (where `H` is the highest node ID in the configuration). `restore` rejects reusing the source CA fingerprint (`source_ca_sha256`), reusing any source leaf public key, mixed CAs across nodes, node identity mismatches, or `ca.key` placed inside any node identity directory.

```bash
# Issue a fresh independent CA on a protected host (new empty directory; keep ca.key offline)
./hourwing cert --out "$NEW_CA" --nodes 3

# Full restore (merges founding peers' cluster_meta.json offline into derived-metadata-manifest.json)
python3 -B tools/backup/online.py restore --hourwing-bin "$PWD/hourwing" \
  --backup "$W/bundle" --sha256 "$D" \
  --out "$W/recovered" \
  --isolation isolated-network \
  --new-tls-dir "$NEW_CA"

# Or single-node restore on target host i (verifies the entire bundle, publishes ONLY node-i & its own TLS)
python3 -B tools/backup/online.py restore --hourwing-bin "$PWD/hourwing" \
  --backup "$W/bundle" --sha256 "$D" \
  --node "$i" --out "$W/recovered-$i" \
  --isolation source-stopped \
  --new-tls-dir "$NEW_CA/node-$i"
```

`source-stopped` records your confirmation. First stop the original supervisor and all children, prevent automatic restarts, and check that the peer and client listeners are closed. Issue the replacement CA in a fresh directory. The output is a set of node directories, so do **not** use `hourwing start --dir` on it.

Start each restored storage node **without** `--tablet-bootstrap`, pointing `--peer-tls-dir` at its restored `tls/node-<i>` directory (which contains only `ca.pem`, `cert.pem`, `key.pem`, and optional `crl.pem`—never `ca.key` or another node's private key). Never boot removed node IDs. If `require_route_key: true`, provision `auth_tokens_file` separately through your secret manager.

```bash
./hourwing \
  --tablet-cluster-dir "$W/recovered/node-1" \
  --tablet-config "$W/recovered/cluster.json" \
  --peer-tls-dir "$W/recovered/tls/node-1" \
  --tablet-node 1 \
  --listen 127.0.0.1:9201
```
