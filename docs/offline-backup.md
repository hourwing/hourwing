# Offline backup and restore for one managed host

Use this runbook for an initialized `hourwing start --dir` cluster with three voters
and up to three additional **local** storage processes. Schedule downtime. Online
snapshots, remote joins, standalone product nodes and multi-host recovery are outside
this procedure. Keep the same Hourwing build, listener addresses and ports for the drill.

**Treat the backup as a copy of the cluster's credentials.** It contains the CA
private key, gateway and node identities, saved configuration and all tenant data
in plaintext. Use encrypted storage with access limited to the operator. Keep
backups, evidence and restored data outside the repository. Protect staging
directories and failed copies the same way. The tool provides no encryption
or redaction. Never start the backup payload or run two copies of the cluster
at once.

## Prepare and stop

Use Python 3.9+ with the standard library on Linux or macOS. Use a trusted local
filesystem with working `flock`, directory sync and atomic no-replace rename
(Linux `renameat2` or macOS `renameatx_np`). Run as the host directory's owner.
Use an output parent owned by that account or root. Group or world writable
parents require the sticky bit. Keep the entire path stable and exclude other
writers, including processes running as the same user.
Allow room for a full uncompressed copy per operation, including sparse files
at their logical size. There is no hard linking or deduplication.

Verify the native archive against the trusted release checksum for this host
and build. Use a dedicated shell in its root. Keep the archive separate from
the managed directory and backups. Check `./hourwing --version` and use
`./hourwing` for the CLI commands below.
The package includes `tools/backup/offline.py` alongside `online.py`. For live
clusters or separate volumes, see [online V2](online-backup.md).

Keep the extracted paths and permissions intact. For a node with a segmented
Raft WAL, the tool invokes only the native `hourwing` executable in the same
archive as the script. The archive directories, script and binary must belong
to you or root and deny group and other writes. The binary must be executable
and have no links. The tool checks the reported release and reader response.
Those checks cannot authenticate a substituted build. It never searches
`PATH`, consults `HOURWING_BIN` or runs a program from the payload.

Set `HOST_DIR` to the original managed
directory, `BACKUP_DIR` and `RESTORE_DIR` to two **new** sibling paths outside
it, and `EVIDENCE` to a new private directory for the drill. Use existing,
protected parents. Keep the paths disjoint. Set `GATEWAY` to the saved loopback
HTTP URL, normally `http://127.0.0.1:9201`.

1. Pause ingestion, wait for acknowledgements and finish any joins or moves.
   Disable automatic restarts. Keep writes paused until the drill is complete.
2. Record the build, cluster ID, storage node IDs, tablet count and health.
   Choose a tenant, a metric with known acknowledged samples and a fixed Unix
   time in seconds within retention. Set `TENANT`, `METRIC` and `AT` accordingly.
   The optional data check below uses curl and a tenant-scoped instant query.
   Keep this shell open for the comparison.

```sh
set -euC
umask 077
mkdir -m 700 "${EVIDENCE:?choose a fresh evidence directory}"
./hourwing status --url "$GATEWAY" --json > "$EVIDENCE/before-status.json"
sample_digest() {
    curl -q --noproxy '*' -fsSG "$GATEWAY/r/$TENANT/api/v1/query" \
        --data-urlencode "query=$METRIC" --data-urlencode "time=$AT" |
    python3 -c '
import hashlib, json, sys
body = json.load(sys.stdin)
rows = body["data"]["result"]
if body["status"] != "success" or not rows:
    sys.exit("expected a successful, nonempty sample query")
encoded = sorted(json.dumps(row, sort_keys=True) for row in rows)
print(hashlib.sha256(json.dumps(encoded).encode()).hexdigest())
'
}
sample_digest > "$EVIDENCE/before.sha256"
```

3. Stop on any error or unhealthy status. Check that all expected nodes are
   reachable, each tablet has two healthy, caught-up replicas and no expansion
   is pending. Press **Ctrl-C** in the supervisor terminal or send SIGTERM to
   the supervisor. Wait for it and all its children to exit. Stop join commands
   too. Do not delete lock files to get past a busy lock.

### If a bootstrap marker remains after a crash

The tool refuses `state/bootstrap-N.json` even when node N already has
`tablet-enrolled`. It also stops on `tablet-genesis-pending` in a node
directory. A crash can interrupt the supervisor between enrollment and
marker cleanup. **Leave the marker intact.** Keep writes paused and any
other copies stopped. Restart the original managed host with its saved
directory so the supervisor can finish enrollment or clear a stale marker.
Confirm health and replica coverage, stop cleanly, then create a fresh backup.
If recovery fails, preserve the original files for diagnosis. Never remove a
marker to force a backup or start a backup payload to repair it.

## Create and verify

```sh
python3 -B tools/backup/offline.py create --stopped \
    --dir "$HOST_DIR" --backup "$BACKUP_DIR"
```

Record the printed `sha256` value separately in a trusted location. Set `DIGEST`
to those 64 hex characters. A successful command prints counts and the digest.
Check the exit status before continuing. Verify again after any transfer,
preserving owner-only permissions.

```sh
python3 -B tools/backup/offline.py verify --backup "$BACKUP_DIR" --sha256 "$DIGEST"
```

For a read-only inventory, check the same files and count bytes with
`restore-plan`. Check free space and confirm shutdown separately.

```sh
python3 -B tools/backup/offline.py restore-plan --backup "$BACKUP_DIR" --sha256 "$DIGEST"
```

For a backup without a drill, restart the original with
`./hourwing start --dir "$HOST_DIR"`, check its health and resume ingestion.
For a restore, keep the original stopped and fenced from clients.

## Restore and check the data

```sh
python3 -B tools/backup/offline.py restore --stopped \
    --backup "$BACKUP_DIR" --sha256 "$DIGEST" --dir "$RESTORE_DIR"
```

Only after a successful restore, start the **restored** directory in another
terminal with `./hourwing start --dir "$RESTORE_DIR"`. Starting an absent directory
could initialize a new cluster. Wait for `Hourwing ready` and run the checks
in the original shell.

```sh
./hourwing status --url "$GATEWAY" --json > "$EVIDENCE/after-status.json"
sample_digest > "$EVIDENCE/after.sha256" &&
    cmp "$EVIDENCE/before.sha256" "$EVIDENCE/after.sha256"
```

Check the same cluster ID, membership, tablet count and replica health as
before. Leadership can change. Repeat the data check for important tenants
and time windows or reconcile against an independent acknowledgement ledger.
Retention still applies after downtime. One query only checks its selected data.

For a drill or a failed check, stop the restored supervisor and wait for its
children to exit. Restart the original, confirm health and then resume
writes. For recovery, keep the original fenced and direct writes only to the
verified restore. Writes after the backup point require separate reconciliation.

## Safety and format

- `--stopped` is the operator's confirmation. The tool never signals processes.
  Creation holds nonblocking exclusive locks on `host.lock`,
  `state/membership.lock` and every `state/node-N/tablet-process.lock` through
  publication. On a host without previous joins it may create the empty
  membership lock with mode 0600 and leave it in place. Locks are advisory.
  Restore cannot detect a running copy elsewhere.
- Use a dedicated managed directory with only `initialized.json`, `host.lock`
  and `state/` at its root. Unfinished initialization or joins, unexpected
  state entries, missing node stores or TLS material, links and special files
  fail closed. Keep logs and invitations elsewhere.
- A backup contains `data/` and `manifest.jsonl`. Version 1 records directories
  and files in sorted depth-first order with relative names, byte lengths and
  per-file SHA-256 hashes. The last line seals all preceding lines, including
  the format header. Verification regenerates the inventory from disk and
  compares every byte. It never follows paths supplied in the manifest.
  Without an independently trusted `--sha256`, someone who can replace both
  the data and the manifest can forge a matching backup.
- Creation and restore stream files to a private sibling staging directory,
  sync and reread the copy, then publish with an atomic no-replace rename.
  Staging, rename and cleanup use the same open parent directory. The tool
  checks directory identities and syncs the parent after publication. Outputs
  use 0700 directories and 0600 files. A crash or path change can leave a
  private `.hourwing-offline-*` directory. A sync or path check can fail
  **after** publication. Keep all affected copies isolated. Never start a
  partial or unconfirmed copy. Resolve the filesystem issue, verify the backup
  against the trusted digest and retry with a fresh destination.

## What verification covers

The tool checks managed identities, enrollment, membership, listener addresses,
wide tenant names, retention units and integer limits. An explicit memory cap
must allow at least 112 MiB for seven slots. The available host or container
memory, percentage budget and port availability still matter at startup.

Legacy Raft JSON images and backups remain readable without a native
subprocess. Images smaller than 256 KiB get a full JSON parse. For larger
images the tool streams UTF-8, checks balanced containers and strings, and
parses a bounded outer object with nested values omitted. It checks required
top-level fields in both cases. Syntax errors inside large nested values can
escape detection.

For `raft-state.json` with `hourwing_raft_wal` set to integer 1, the native
reader checks the embedded checkpoint and replays the active generation
from `raft-wal-<20-digit generation>.log` in the same locked node directory.
It checks the cluster version, record sequence and checksums without starting
a server, migrating state or repairing a tail. The tool checks for changes to
the Raft files through inventory verification. Every file, including any
accepted rotation remnants, stays in the version 1 inventory and the copy.
The reader does not need the full history of retired generations.

The native helper's `offline-raft-check --summary` mode reports only
`log_empty`, `vote` and `committed` for its current node directory. This
diagnostic can observe a complete record before it is synced. It cannot
certify shutdown, durability or a backup point. Use the locked procedure
above for backups.

An unknown or mixed format, a legacy image next to `raft-wal-` files, a
missing active segment or an incomplete record stops verification. Preserve
the files together. Never remove segments or substitute a checkpoint to pass
verification. Resolve the failure on the original host with the same build
under controlled recovery, check health and stop cleanly before retrying.

For `HWTBMAN1` it checks the header, frame boundaries and CRC32C checksums.
For `HWTBMAN2` it checks root size, checksum, reference bounds and catalog
pack names, lengths and magic. It does not decompress tablet frames or replay
the tablet WAL.

A matching trusted digest confirms that the copy matches the recorded bytes.
Corruption already present at creation can survive these checks. Validate
recovery independently by starting the restored directory with the same
Hourwing build, checking TLS, Raft, WAL and tablet recovery, and comparing
replica health and acknowledged samples with the evidence captured before
shutdown. Complete those checks before directing clients to the restore.

Run the synthetic tests without a cluster using
`python3 -B -m unittest discover -s tools/backup -v`.
