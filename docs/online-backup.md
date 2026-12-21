# Hourwing Online Consistent Cluster Backup & Restore

Hourwing supports **online consistent cluster backups without stopping client writes** (`POST /api/v1/cluster/backup/cut` and `tools/backup/online.py`), complementing the stopped-cluster offline backup tool (`tools/backup/offline.py`).

---

## 1. How the Coordinated Consistent Cut Works

Taking an ad-hoc `cp` of live storage directories while writes and compaction are running risks torn WAL tails, unlinked L0/L1/catalog files, or cross-replica sequence skew between a tablet's primary and secondary.

`POST /api/v1/cluster/backup/cut` eliminates all three hazards with a bounded two-phase cluster cut over mutually authenticated peer RPC (`BACKUP_SNAPSHOT` RPC 37):

1. **Phase 1 — Prepare (zero write pause)**: Every active storage node flushes its pending durable staging rows into immutable L0 parts (`HWTBL0P1`) and publishes an updated durable `MANIFEST`.
2. **Phase 2 — Bounded Primary Quiesce & Hard-Link Cut (~5–25 ms typical)**:
   - **FreezePrimary**: Each storage node pauses claiming *new* primary write groups while allowing all in-flight primary writes and secondary `REPLICATE` frames to finish committing. New client writes queue transparently inside `PrimaryWrites` instead of returning errors. Each node enforces an automatic 5-second safety expiry so a crashed coordinator can never stall a node.
   - **CaptureSnapshot**: Once all nodes report zero in-flight primary writes (every RF=2 tablet pair aligned at identical `committed_seq`), each storage node creates a private (`0700`) snapshot directory `<cluster-dir>/backups/<cut_id>/`:
     - Copies `tablet-enrolled`, `tablet-identity.json`, optional `tablet-joins.json`, and atomically published `raft-state.json`.
     - Checkpoints any remaining delta rows, copies `MANIFEST` and active/closed `wal-*.log` segments, and **hard-links** all immutable `l0-*.part`, `l1-*.part`, and `catalog-*.hwc` files (falling back to copy across filesystems).
   - **UnfreezePrimary**: Always executed (including on error) to immediately resume queued client writes.
3. **Phase 3 — Verification, Bundling & Cleanup (`tools/backup/online.py`)**:
   - Verifies cross-node cut parity (`primary.epoch == secondary.epoch` and `primary.committed_seq == secondary.committed_seq` for every RF=2 tablet in the cut receipt).
   - Validates every node's `raft-state.json` and `MANIFEST` + V2 catalog packs (`CRC32C` headers & pack digests).
   - Copies the pinned immutable files into an owner-only (`0700`/`0600`) staged bundle with canonical SHA-256 `manifest.jsonl` (`format: "hourwing-online-v1"`), verifies every byte, publishes atomically (`RENAME_EXCL` / `RENAME_NOREPLACE`), and calls `POST /api/v1/cluster/backup/cleanup` to remove the temporary hard-link directories on the storage nodes.

---

## 2. HTTP Endpoints

All backup endpoints are blocked under tenant-scoped `/r/<tenant>/...` paths (`404`), require diagnostics/admin authorization when strict auth is enabled, and accept `POST` only (`405` otherwise):

- `POST /api/v1/cluster/backup/cut`: Triggers a coordinated online cut across all active storage nodes and returns the cut receipt JSON (`cut_id`, `catalog_version`, per-node `snapshot_dir`, and per-tablet `(tablet_id, epoch, role, durable_seq, committed_seq, checkpoint_cut_seq)`).
- `POST /api/v1/cluster/backup/cleanup`: Body `{"cut_id": "<id>"}`. Deletes `<cluster-dir>/backups/<id>` on every active storage node after the backup bundle has been safely archived.

---

## 3. CLI Workflow (`tools/backup/online.py`)

### Create a verified online backup while the cluster stays live

```bash
python3 tools/backup/online.py create \
  --url http://127.0.0.1:9201 \
  --config /etc/hourwing/cluster.json \
  --tls-dir /etc/hourwing/tls \
  --backup /var/backups/hourwing/2026-12-21-online \
  [--bearer-token-file /etc/hourwing/admin.token]
```

The command prints the trusted bundle SHA-256 digest:

```text
create OK cut=cut-... files=84 bytes=4198400 sha256=<64-hex-digest>
```

Record the printed `sha256` digest separately from the backup storage.

### Verify an existing backup bundle offline

```bash
python3 tools/backup/online.py verify \
  --backup /var/backups/hourwing/2026-12-21-online \
  --sha256 <64-hex-digest>
```

### Restore into a fresh directory and boot the cluster

```bash
python3 tools/backup/online.py restore \
  --backup /var/backups/hourwing/2026-12-21-online \
  --out /var/lib/hourwing-restored \
  --sha256 <64-hex-digest>
```

Start each restored storage node **without** `--tablet-bootstrap` (every restored node directory already carries its enrolled identity, Raft state, `MANIFEST`, parts, catalogs, and WAL):

```bash
hourwing \
  --tablet-cluster-dir /var/lib/hourwing-restored/node-1 \
  --tablet-config /var/lib/hourwing-restored/cluster.json \
  --peer-tls-dir /var/lib/hourwing-restored/tls/node-1 \
  --tablet-node 1 \
  --listen 127.0.0.1:9201
```

Repeat for nodes `2` and `3` (and any additional storage learners present in `cut-receipt.json`).

---

## 4. Operational Notes & Guarantees

- **Pre-cut acknowledged write parity**: Every write acknowledged with HTTP `204` before the backup cut completed is guaranteed to be durable on both replicas inside the backup bundle.
- **No partial restore**: If any file is missing, truncated, tampered, or fails `CRC32C`/`SHA-256` validation, `verify` and `restore` fail closed and remove any temporary staging directory.
- **Multi-host deployments**: On multi-host clusters where each storage node's `<cluster-dir>/backups/<cut_id>` resides on a separate host, invoke `POST /api/v1/cluster/backup/cut` from the operator host, pull each node's pinned immutable `snapshot_dir` over your encrypted backup transport (`rsync`/`scp`/object-store uploader), validate `cut-receipt.json` parity, and then invoke `POST /api/v1/cluster/backup/cleanup`.
