# Hourwing (Hourwing) engine (phase 1)

Single-node storage engine and server. Design: `DESIGN.md` (revision 3); every review finding
and its resolution: `DESIGN-REVIEW.md`; benchmark harness: `bench/README.md`.

## Crates

| Crate | Contents |
|---|---|
| `hourwing-encoding` | varints, lossless decimal, integer run codecs, byte-aligned XOR, columnar multi-series pages (zstd); `examples/codec_report.rs` |
| `hourwing-remote` | Prometheus Remote Write 1.0, the Prometheus 3.16.0 Remote Write 2.0 message, sampled Remote Read, and Snappy block format |
| `hourwing-faultfs` | Filesystem boundary vendored from `codex/cx-faultfs` cfc61b0 (+ `Fs::lock_exclusive`): `RealFs` (F_FULLFSYNC on macOS), `FaultFs` (error injection), `CrashFs` (crash images) |
| `hourwing-engine` | WAL with group commit and fail-stop recovery, head (interned labels, series table, resident roaring postings), parts, catalog segments, manifest, store (generations, checkpoints, merges, recovery, export), selectors |
| `hourwing-promql` | PromQL parser, time-window planner, and evaluator for floats and native histograms |
| `hourwing` | Server binary with Remote Write, Remote Read, native PromQL, metric metadata, label and series discovery, TSDB status and persisted parts, raw export, legacy series count, health, metrics, and checkpoint and merge controls |
| `hourwing-loadgen` | Benchmark generator (avalanche-shaped), ordered replayer, null sink, verifier |

## Build, test, run

Toolchain pinned by `rust-toolchain.toml` (1.88.0). From `engine/`:

```bash
cargo build --release
cargo test -j 2 -- --test-threads=2            # unit, property, crash-image, fault-injection tests
cargo clippy --workspace --all-targets          # clean
# SIGKILL loop against the real binary (DESIGN 11 item 7):
HOURWING_SIGKILL_ROUNDS=30 cargo test --release -p hourwing --test sigkill sigkill_loop -- --ignored --nocapture

target/release/hourwing --data-dir /tmp/hourwing-data --listen 127.0.0.1:9201
```

With `--listen 127.0.0.1:0`, the server prints the assigned address on its
`hourwing: listening on ...` stderr line.

The RF2 tools build with
`cargo build --release -p hourwing --bin hourwing-rf2-pair --bin hourwing-rf2-successor`.

## Standalone Remote Write

Send a Snappy block to `POST /api/v1/write` or `/api/v1/push` with
`Content-Encoding: snappy`. Choose the protobuf message using the media type.

| Content-Type | Accepted samples |
|---|---|
| `application/x-protobuf` or `application/x-protobuf;proto=prometheus.WriteRequest` | RW1 floats, classic histogram series, and exponential native histograms |
| `application/x-protobuf;proto=io.prometheus.write.v2.Request` | RW2 floats, classic histogram series, and exponential or custom-bucket native histograms using the Prometheus 3.16.0 schema (v2.0-rc.5) |

For RW1, older senders can omit either header. Unknown or ambiguous media types
return HTTP 415. Configure the real Prometheus sender to use RW2 for custom
native buckets. This preserves the original bucket boundaries.

Hourwing preserves the RW2 start timestamp of each float or native histogram
as signed Unix milliseconds. A zero value means the sender supplied no start.
Hourwing validates the whole request before publishing samples. Exemplars and
custom native buckets sent in RW1 return HTTP 400 for the entire batch. HTTP 204 confirms the sample WAL has
been synchronized. RW2 reports separate numbers of floats, histograms and
exemplars in the three `X-Prometheus-Remote-Write-*-Written` headers.
When writes repeat the same series and timestamp, the later write wins,
including its start timestamp and any change between float and histogram. Within one RW1 time
series containing both fields at the same timestamp, the last histogram wins.

## Supervised Remote Write to a fixed replica pair

The fixed-pair HTTP handler accepts RW1 floats and exponential native histograms, and RW2
floats, exponential and custom-bucket histograms, and sample start timestamps. It accepts
one nonempty sample batch per supervised session, up to 1 MiB of uncompressed protobuf.
The supervisor supplies the stream, epoch, ordered pair and batch sequence. A retry of the
same batch key and bytes recovers the two original receipts. Reusing a sequence with
different bytes or a different protocol fails. RW2 reports sample and histogram counts
after both members have made the batch durable. If only the primary stored it, replay the
original batch to repair the secondary before submitting another sequence.

The operational fixture uses `hourwing-rf2-pair` with an inherited Unix socket.
`append` takes uncompressed RW1 and `append-v2` takes uncompressed RW2. Starting
`hourwing --data-dir …` selects the single-node server.
[Fixed-pair commands and tests](../rf2-successor/README.md#现行固定副本对的样本写入)

## Three-process Tablet regression

The normal `hourwing` binary can run one Tablet node per process. Give all three processes the
same manifest and peer key file. The manifest has a cluster name, a power-of-two tablet count,
and three distinct peer addresses. For example:

```json
{"cluster":"local-tablet","tablets":32,"peers":{"1":"127.0.0.1:19301","2":"127.0.0.1:19302","3":"127.0.0.1:19303"}}
```

Generate the key using `(umask 077 && openssl rand -hex 32 > peer.key)`. Use a separate disk
directory and client listen address per node. On first boot of a new cluster, start nodes 1–3
with `--tablet-bootstrap`. Node 1 initializes the Raft membership. An elected leader records
the initial Tablet placement through Raft. Reopen a node with the same manifest, key, ID and
directory, omitting `--tablet-bootstrap`. Reserve the bootstrap flag for the initial cluster.

```sh
target/debug/hourwing --tablet-cluster-dir /tmp/hourwing-1 \
  --tablet-config tablet.json --tablet-node 1 --tablet-peer-key-file peer.key \
  --tablet-bootstrap --listen 127.0.0.1:19201 --threads 2
```

The client bind defaults to loopback. Peer addresses accept loopback and private addresses.
The peer key authenticates a trusted cluster on a private network. Peer traffic is cleartext,
so use an isolated network or encrypted private tunnel when crossing hosts. Prometheus
Remote Write and PromQL use the normal `/api/v1/write` and `/api/v1/query` endpoints, including
`/r/<route_key>`. The local experiment provides the HTTP checkpoint and compaction operations.

The regression runs in the default Cargo suite. To retain the evidence from a focused run,
run this from `engine/` on a host that permits real loopback TCP:

```sh
HOURWING_PRODUCT_TEST_DIR="$(mktemp -d)" CARGO_BUILD_JOBS=1 \
  cargo test --locked -j 1 -p hourwing --test tablet_product -- --nocapture
```

The test leaves its three disks and process logs in the specified empty directory and prints
PIDs, socket addresses, WAL sizes and per-replica durable/committed watermarks. It kills the
current Raft leader, exercises Tablets with both replicas still online, then restarts the old
leader from its original disk and checks snapshot catch-up plus reads and writes through both
client entrances. Query fanout fails if a required primary or part of its committed coverage
is unavailable. A failed multi-tablet write can leave some of its sub-batches committed.

The three-process manifest accepts an optional `cardinality_quotas` object. Set `scopes`
by exact RouteKey and `tenants` by namespace. Use the same quota settings on each node.

```json
{
  "cardinality_quotas": {
    "scopes": {"checkout:staging": {"max_active_series": 10000, "new_series_burst": 2000}},
    "tenants": {"checkout": {"max_new_series_per_hour": 50000}}
  }
}
```

Each storage primary meters the identities it owns. A fresh identity consumes one token, even
when its sample is historical. An identity occupies an active slot until two hours after its
latest sample timestamp, rounded up to the next minute. Future samples count immediately. A
known identity can resume without spending a token. If it became inactive, it needs an active slot.
Either quota can return HTTP 429 through any current product ingress. At restart the primary
reconstructs active identities from disk and refills new-series tokens from an empty bucket.
Omitted limits use the product defaults of 2 million active identities, 10 million new identities
per hour, and a 2 million token burst for each scope and tenant on each storage node.

Use `"route_key_shared_k": {"ingest:capacity": 32}` in the three-process manifest to
choose how many of the 32 shared macro-segments a new user RouteKey can write to.
Other RouteKeys default to four. With 32 configured tablets, each macro-segment
maps to one tablet, so a width of 32 covers the entire group. Use the same
placement map on every node. The chosen width is committed in Raft at RouteKey
creation. The manifest is part of the disk's topology identity and is supplied
unchanged when reopening that disk.

This mode uses static placement. Automatic replica replacement, migration and full machine
failure acceptance are later work. Cross-process reads transfer bounded raw rows from the
requested time window to the query coordinator. The per-entry metric metadata cache stays
local. The `hourwing-tablet-cluster` replay binary and the in-process `--tablet-cluster-dir`
experiment remain available.

## Three-host Remote Write and queries

Run one `hourwing` process on each of three Unix hosts in the same private network.
Give each member its own durable directory. B initially orders writes for both
logical shards. A and B persist the data, and C records the committed batches
and both data receipts. When B fails first, A checks its last published batch
against C, then A and C persist the decision to use A as coordinator. When A
fails first, B and C can choose B. C can confirm new batches while its disk
still lacks old samples. Each new 204 requires durable receipts from both active data members.

Give all three nodes the same cluster name and three fixed private member addresses.
Create three independent keys with `openssl rand -hex 32`, one for each pair AB, AC
and BC. Place each key only in the config files for its two members. For example,
A's config has this shape (replace the two placeholders with the generated keys).

```json
{
  "cluster_id": "metrics-lab",
  "members": {"A": "10.0.0.11:19301", "B": "10.0.0.12:19301", "C": "10.0.0.13:19301"},
  "peer_keys": {"B": "<AB key>", "C": "<AC key>"}
}
```

On B, use the AB and BC keys under `A` and `C`. On C, use AC and BC under
`A` and `B`. Restrict each config to its service account. Member connections
authenticate both ends and carry plaintext sample data. Use an isolated network
or an encrypted private link between hosts.

Set `NODE` to the local member letter and `STORE` to its dedicated data
directory. Run initialization once on each new, empty directory. On subsequent
starts use the same config, role and disk.

```sh
hourwing --cluster-config ./member.json --cluster-node "$NODE" --cluster-dir "$STORE" --cluster-init
hourwing --cluster-config ./member.json --cluster-node "$NODE" --cluster-dir "$STORE" --listen 0.0.0.0:9201
```

Prometheus can use one URL ending in `/api/v1/write`. Its HTTP 204 includes
`X-Hourwing-Commit-Proof` with the batch digest, sequence, epoch and native
shard receipts for both data members. RW2 also returns the standard written-count
headers. A retry of the same protocol and bytes returns the same certificate.
The three-member deployment seals the commit history in groups of 64 and
checkpoints native WAL receipts in groups of 256 per store. A request can cross
the former 1,024-batch boundary on the same disks. Each decoded protobuf batch
may use up to 8 MiB. Each member admits up to 1 GiB of decoded original bodies.
The active coordinator retains those bodies for exact retries and for repairing C. Each member has
a read-only inspection command.

```sh
hourwing --cluster-config ./member.json --cluster-node "$NODE" --cluster-dir "$STORE" --cluster-status
```

Compare `sequence` and `chain` on the active coordinator and C to identify their
common committed prefix. Epoch 1 uses B/A, epoch 2 uses B/C, and epoch 3 uses A/C.
Inspect `fence` for the last AB commit, `coverage` for samples each disk
actually holds, and `shard_watermarks` for its native disk receipts. A witness
entry on C records an old batch's identity while its samples remain on A and B.

To upgrade an existing three-member deployment, stop the members, preserve
their directories and configs, and restart all three with the new binary at
the same addresses. Startup verifies the old journal, original packet files
and native receipts. The first new journal publication seals the eligible
prefix. Existing certificates and their WAL positions keep their original
values. The new native manifest and segmented journal require the new binary
on subsequent starts. Cold open still reads the retained history and rebuilds
in-memory indexes for certificates and receipts.

The public listeners serve instant and range PromQL, sampled Remote Read, metric
descriptions, label discovery and series enumeration. They read the active
coordinator's complete data after checking the committed head with C. If the required members cannot establish
a complete view, the read returns HTTP 503. Keep the client URL stable with
your own routing or movable IP. Keep the private member addresses fixed.

If B stops during a write, A may already hold an AB certificate that C has
yet to record. A can offer that certificate to C if it directly extends C's
old head. If A has only an unfinished local write, the A/C pair completes it
at the same sequence and digest before publishing a complete read. Retrying
a previously confirmed batch returns its original certificate. C records one
successor for the old head and rejects the competing choice across restarts.
Before a new proposal freezes the old pair, its surviving member probes its
partner three times and C independently checks the partner over its own member
connection. A healthy reply to C keeps the original pair in service. A pair
that already recorded its fence resumes it from disk. This also works with
zero committed requests. Start all three initial members together, since a
prolonged absence during initial startup can consume the one pair change.
This mode permits one change of data pair. Enrolling an empty replacement disk
and failure of C as the initial witness still require separate recovery work.

### Compact a stopped member's archived write requests

Stop the target member and use its existing configuration and data directory.

```sh
hourwing --cluster-config ./member.json --cluster-node "$NODE" --cluster-dir "$STORE" --cluster-compact-archive
```

The command holds the regular member lock and verifies enrollment, native receipts and any existing C history projection. For each eligible committed request it checks a single zstd frame against the original protobuf and the batch digest, syncs the replacement and its directory, and then removes the loose copy. It keeps a loose original if the replacement saves no allocated disk blocks. C can also compact the old requests its history store has already applied. An unfinished batch retains its input. The JSON report gives original logical bytes, file lengths and allocated bytes before and after compaction. Re-running it on the same disks is supported.

A compacted disk needs a binary that reads this format. Earlier binaries expect loose originals on disk. A stop may interrupt reads or double-replica acknowledgments depending on which other members are available. Exact retries and B-to-C history transfer use the original bytes recovered from the archive. Admission and C's history repair still check a 1 GiB budget in decoded bytes. Physical space saved by this operation is available to the filesystem. [End-to-end compaction checks](../rf2-successor/verify-cluster-archive.py)

### Online history repair on C

Run the same repair-capable binary on all three members. Start C with history
repair enabled, using its existing configuration and data directory. A and B
use their ordinary cluster startup command.

```sh
hourwing --cluster-config ./member-C.json --cluster-node C --cluster-dir "$STORE" \
  --cluster-repair-history --listen 0.0.0.0:9201
curl -sS http://127.0.0.1:9201/api/v1/status/cluster
```

After the new pair seals the old generation, C fetches the original committed requests
from the surviving A or B, one batch at a time. C checks each request against its own commit record.
It builds two local read stores in commit order using those old requests and its
own copies of new writes. This preserves late samples, histogram buckets and the
order of metric descriptions. Live writes continue to use the two active data disks
and receive HTTP 204 only after both members have persisted the batch.

On C, the status endpoint reports the number of old batches, raw protobuf bytes
and points planned and installed. `repair.through_sequence` includes the new
batches already replayed locally. When `independent_head` matches the latest
acknowledged sequence and chain, C can serve that complete cut by itself.
The existing `coverage` and `shard_watermarks` fields describe the original
replica stores. Allow disk space on C for the repaired read stores and old
request bodies in addition to its native replica data.

If the active coordinator also stops, direct the same client address to the running C. PromQL, Remote Read,
label and series discovery, and metric descriptions use the verified local data.
New writes return 503 with only C available. A newly restarted C validates its
disk and needs the active coordinator to confirm the current head before it can resume independent
reads. This protects clients from accepting an older restored disk as current.

## Local two-shard server

On Unix, create a new directory with four enrolled stores, then start the server.
Using the same directory on subsequent starts reopens the existing layout.

```sh
hourwing --shard-dir ./shards --init-shards
hourwing --shard-dir ./shards --listen 127.0.0.1:9201
```

Point an ordinary Prometheus Remote Write client at `/api/v1/write`.
The fixed layout hashes the complete canonical label set with unseeded
XXH3-128 modulo 4,096. Labels with empty values are omitted. The remaining
labels are sorted by name and written as `name 0xFF value 0xFF` per label,
using the same bytes as the store's XXH3-64 label hash. Slots 0–2,047 use
shard 0, and slots 2,048–4,095 use shard 1.

`ROOT/layout-v1.json` initially records format `1` and four distinct nonzero
`store_ids` in shard 0 primary, shard 0 secondary, shard 1 primary, shard 1
secondary order. Its `routing` object records `hash` as `xxh3-128`,
`label_bytes` as `canonical-name-ff-value-ff-v1`, `slots` as `4096` and
`shard_starts` as `[0, 2048]`. Opening a layout with missing or incompatible
routing identity fails. Request receipts keep the existing SHA-256 fingerprint
of the uncompressed protobuf, including the RW2 domain prefix where applicable.

The server returns HTTP 204 after both stores in every touched pair have
acknowledged the batch durably. Clients can retry an identical uncompressed
protobuf with the same protocol, including after a restart. RW2 keeps its
native bucket boundaries and sample start times, and resolves labels through
its per-request symbol table.

Use `/api/v1/query`, `/api/v1/query_range` or sampled Remote Read at
`/api/v1/read` for data from both shards. A PromQL request evaluates over one
committed view from each shard. If a write stopped partway through persistence,
data reads and other writes return 503 until the sender retries the original
request. If a replica is missing on reopen and there is no pending write, a
write confined to the healthy pair can still succeed. Data queries that need
the full set return 503 while coverage is incomplete.

Dashboard clients can list metric names, label values and series at the same address.
The following requests list metrics, populate a `job` selector and find series for the
selected job. The discovery endpoints also accept form-encoded POST.

```sh
curl -fsS http://127.0.0.1:9201/api/v1/label/__name__/values
curl -fsSG http://127.0.0.1:9201/api/v1/label/job/values --data-urlencode 'match[]=up'
curl -fsSG http://127.0.0.1:9201/api/v1/series --data-urlencode 'match[]=up{job="api"}'
```

`/api/v1/labels`, `/api/v1/label/<name>/values` and `/api/v1/series` take one
committed view across both shards. They apply selectors and the inclusive time
window to actual samples, including histogram samples. A window between samples
returns an empty list. The two replicas contribute one logical result. A positive
`limit` applies to the combined distinct results and produces a warning when it
truncates them. Incomplete coverage returns HTTP 503 for the whole discovery request.
[Discovery verification](../rf2-successor/README.md#双分片标签与序列发现)

This local mode runs the four stores in one process. It accepts up to 1 MiB of
decoded protobuf per request, and retains up to 1,024 distinct write receipts
per shard. At capacity the pair continues to recognize previously recorded
requests. Independent fault domains and automatic failover remain cluster milestones.
[Four-store HTTP verification](../rf2-successor/README.md#本机双分片-rf2-的普通-http-验收)

### Metric descriptions after restart

When a Remote Write sender advertises a metric family, Hourwing stores its admitted
type, help text and unit. Restart the server on the same directories to retrieve them.
For example, if the sender advertises `hw_room_temperature_celsius` as a gauge
with help text `机房温度（摄氏）` and unit `celsius`, this request returns all three fields.

```sh
curl -fsSG http://127.0.0.1:9201/api/v1/metadata \
  --data-urlencode 'metric=hw_room_temperature_celsius'
```

The two-shard server routes a description by its family name alone. It saves two
copies on that shard before acknowledging the request. A series with additional
labels can send its samples to a different shard. If a write stops partway through,
a metadata read returns HTTP 503 until an identical request completes it. A missing
replica also makes the catalog unreadable. Requests confined to both disks of a
healthy shard can still write while the other shard is unavailable.

Each store that has accepted a description keeps a checksummed `METRIC_METADATA`
file bound to its store ID. Keep the entire store directory when moving an offline
copy. When upgrading from a memory-only catalog, have the sender advertise its
descriptions once more. Opening the updated store with the earlier binary is unsupported.
[Restart and sender verification](../rf2-successor/README.md#指标说明重启保留)

### Reading a replacement replica

Stop the old writer before taking a recovery cut. For a local two-shard store,
`hourwing fence --shard-dir ROOT SHARD FLOOR` checks the committed sample receipt
and metadata size before fencing the old secondary. A pending write blocks the cut.
Complete that write through the original HTTP endpoint with the identical packet
before retrying. For an independently enrolled fixed pair, use
`hourwing fence --data-dir OLD_SECONDARY --contract OLD_CONTRACT --role secondary --floor FLOOR`.

The recovery seed carries the admitted descriptions, series catalog and persisted
samples for one shard. A shard containing only metric descriptions can move as
soon as its fence is durable. The installer binds the descriptions to each target
store ID. The supervisor supplies the successor contract, role and independently
registered configuration and seed digests. Start the local inspector for that generation.

```sh
hourwing --successor-dir "$GENERATION" --contract "$CONTRACT" --role secondary \
  --config-sha "$CONFIG_SHA" --seed-sha "$SEED_SHA" --listen 127.0.0.1:9201
```

Use the normal `/api/v1/metadata`, `/api/v1/query`, `/api/v1/query_range`, and
sampled Remote Read endpoints. Results cover this replica's shard. The HTTP
inspector binds to loopback, holds the source disk lock and returns 403 to writes,
checkpoint and merge. Allow temporary space for one copy of the generation during
startup. A hard stop during that copy can leave a temporary directory. Upon reaching
the listening state the inspector has removed the temporary file names.
[Seed and cold-read verification](../rf2-successor/README.md#新副本读回指标说明)

### Changing one local shard pair

Stop the two-shard Hourwing process and leave the Prometheus sender configured
with its existing URL. From the repository root, run the following commands for
the shard you are replacing. They require Python 3, OpenSSL 3 and the two
Hourwing executables from the same build.

```sh
python3 -B rf2-successor/shard-handoff.py prepare --shard-dir "$SHARDS" --shard 0 \
  --binary "$HOURWING" --installer "$SUCCESSOR_INSTALLER"
python3 -B rf2-successor/shard-handoff.py activate --shard-dir "$SHARDS" --shard 0 \
  --binary "$HOURWING" --installer "$SUCCESSOR_INSTALLER"
"$HOURWING" --shard-dir "$SHARDS" --listen 127.0.0.1:9201
```

Use the previous listen address when restarting. Each shard can move once from
epoch 1 to epoch 2. The old secondary becomes the new primary and a newly enrolled
store becomes the secondary. Preparation fences the old writer, captures its
committed history and installs the complete seed on both replacement stores.
Both voters must sign the same configuration. Activation publishes the new pair
in format `2` of the root layout. Keep the original root, the operator's records
and the replacement directories together. Each phase can be retried after an
interruption. A pending Remote Write request must finish on the old pair before
preparation can proceed.

The sender can queue writes during the stop. If the ordinary server is restarted
between preparation and activation, queries requiring the fenced shard return
503. After activation, a new batch must reach both new replicas before the server
returns 204. Replaying an identical pre-cut batch uses the old pair's signed
receipt history. The ordinary query and Remote Read endpoints cover samples from
both epochs. The default procedure copies the complete seed to both stores
before writes resume. [Operator and verification commands](../rf2-successor/README.md#本机换成员后继续用原采集地址)

### Resuming writes while copying history

For a shard with existing samples, add `--defer-history` to the preparation
command. B installs the complete verified history. C installs the series and
metric catalogs and a signed inventory of the old sample blocks. Run the same
`activate` command and restart Hourwing on the original address. New writes,
including late samples, go to both B and C. Prometheus gets a success response
after both copies are durable. During repair, each read uses one eligible member
per shard at the same committed position. A retry of an old batch uses the
receipts in the signed handoff.

Inspect the remaining blocks and copy one or all of them while the server runs.
Use the loopback URL of the server attached to the same shard directory.

```sh
curl -sS http://127.0.0.1:9201/api/v1/status/coverage
python3 -B rf2-successor/shard-handoff.py repair --shard-dir "$SHARDS" --shard 0 \
  --binary "$HOURWING" --installer "$SUCCESSOR_INSTALLER" --url http://127.0.0.1:9201 --all
```

Use `--seq SEQUENCE` to copy a single block. A received block becomes readable
after its hash, time bounds, samples and series IDs have been checked and its
manifest entry is durable. Repeating the transfer is safe. If B is unavailable,
C can serve a query whose input windows avoid its missing history. An overlapping
PromQL, Remote Read or series discovery request returns 503. The TSDB rankings
require full history. The block inventory needs access to all four physical
stores. `/api/v1/status/coverage` reports each member and the inclusive sample
time bounds of its missing blocks in Unix milliseconds.

Both phases of membership activation still require a stopped receiver. This
includes copying and verifying the full local seed on B. Both new members keep
inherited blocks individually verifiable across restarts. Compaction applies
to the new generation's writes. This local mode supports one change of generation
per shard. Recovery across independent machines and its timing remain open.
[Reproduce the history gap](../rf2-successor/README.md#边采集边补历史)

### Two-shard database status

Open `http://127.0.0.1:9201/tsdb-status` on the server started above. The
built-in page shows the largest metrics by resident series count, the persisted
blocks on both primaries and the block file sizes on each of the four replicas.
Use the page controls to move through the inventory or refresh it. An incomplete
read displays the HTTP error and hides the previous figures until a successful refresh.

```sh
curl -fsS 'http://127.0.0.1:9201/api/v1/status/tsdb?limit=10'
curl -fsS http://127.0.0.1:9201/api/v1/status/tsdb/blocks
```

Each API request captures a committed view across both shards. The status
response counts each resident series once, combines the posting counts for
identical label pairs and applies `limit` to the global rankings. Ties use label
byte order. `chunkCount` counts encoded Hourwing pages. With the original
Prometheus 3.16.0 frontend, route its API requests to this server to see all
four cardinality tables at the UI origin's `/tsdb-status`.

The inventory returns the primary blocks in `data.blocks`. Each has a numeric
`shard`, an `id` qualified by shard and role, and a `ulid` stable across reopen.
The four entries in `data.hourwing.replicas` count and size the parts published
in each replica's own manifest. Their sum, `physicalSizeBytes`, covers persisted
part files. WAL, catalogs and temporary merge files have separate storage costs.
Both APIs return HTTP 503 if a partially written request still needs recovery or
a required replica is unavailable.
[HTTP and browser verification](../rf2-successor/README.md#双分片数据库状态与持久块)

## Prometheus query API

Standalone Hourwing evaluates PromQL against its local store. Both `/api/v1/query`
and `/api/v1/query_range` accept GET and form-encoded POST. POST body values take
precedence over URL values. The combined form and URL parameters can use up to 64 KiB.

- `query` is the PromQL expression. Instant queries accept `time`, which defaults to
  the current time. Range queries require `start`, `end` and a positive `step` of
  at least 1 ms. They evaluate at `start` and each subsequent step through `end`
  and accept scalar or instant-vector expressions. Samples use a millisecond
  grid. Timestamps accept Unix seconds or RFC3339. In a range query, `step()`
  preserves a fractional millisecond in the requested step and `range()`
  preserves the fractional seconds in RFC3339 bounds. `step`, `timeout` and
  `lookback_delta` use seconds or Prometheus duration units such as `1m30s`.
- The default selector lookback is five minutes. A positive `lookback_delta`
  can override it. Selectors, range selectors, `offset`, `@` and subqueries use the bounds
  calculated by the evaluator's planner. The default subquery resolution is
  one minute. Local export resolves duplicate writes and preserves stale markers
  for PromQL evaluation. Each instant or range query pins one view of the local
  store for all its selectors, including lookups performed by `info()`.
  A batch published while the query runs becomes visible to the next query.
- The success envelope contains `data.resultType` and `data.result`. The
  instant endpoint can return a vector, matrix, scalar, or string. The range
  endpoint returns a matrix. Float values use numeric Unix seconds paired with
  strings, including `NaN`, `+Inf` and `-Inf`. Native histograms use
  `histogram` or `histograms` with count, sum and populated buckets. A series
  can contain both sample types across a range. A positive `limit` truncates
  the number of vector or matrix series and adds a warning when it does so.
  Omission or zero leaves the result uncapped by that parameter.
- `stats=true` and `stats=all` include Hourwing execution timings. Other nonempty
  stats values include the same timings with a deprecation warning. Sample and
  per-step statistics are unavailable. Additional form parameters are ignored.
- A selector such as `start_timestamp(requests_total)` returns the stored start
  time in seconds. `rate`, `increase`, `irate` and `resets` use counter starts
  by default. Send `X-Prometheus-Use-Start-Timestamps: false` on a query to
  evaluate it with start times disabled.
- Range and subquery windows, resolutions and offsets accept duration
  expressions. For example, `count_over_time(m[step()+1s])` uses the outer
  query step. Selectors also accept `anchored` and `smoothed`, and the
  histogram trimming operators are `</` and `>/`.
- `integral(power_watts[5m])` returns energy in watt-seconds between the
  first and last float samples in the window. It uses the trapezoid rule by
  default. A second argument of `0` selects the left endpoint and `1` the
  right endpoint. A mixed float/histogram window contributes only its floats
  and includes an info annotation in the response.
- Use `fill(0)`, `fill_left(0)` or `fill_right(0)` in a binary vector
  expression to supply missing matches. `limitk` selects up to a given
  number of series per group and `limit_ratio` samples by label-set hash.
  `sort_by_label` orders instant vectors naturally, so `rack2` comes before
  `rack10`. Dotted and Unicode metric and label names are accepted unquoted
  where the Prometheus 3.16.0 unquoted-name grammar permits them.
- `histogram_quantiles(http_request_duration_seconds, "quantile", 0.5, 0.95)`
  returns a labeled sample for each requested quantile of a native histogram.
  For classic histograms, pass the `_bucket` vector with its `le` label.
  Range functions include `mad_over_time`, `double_exponential_smoothing`
  and the `ts_of_*` functions for the times of first, last, minimum and maximum samples.
- Hourwing implements a PromQL subset including arithmetic and vector
  matching, aggregations, rate and over-time functions, label transforms,
  classic and native histogram functions, and linear regression. See the
  [pinned compatibility suite and first-release checks](bench/promql/README.md).
  `deriv(gauge[5m])`
  returns the fitted slope per second. `predict_linear(gauge[5m], 1h)`
  estimates the value one hour after evaluation. Both require at least two
  samples in the selected window. An unsupported or malformed expression returns
  HTTP 400 with `errorType: bad_data`. A failure during evaluation returns 422
  with `errorType: execution`. The server allows 11,001 evaluation points per
  time grid, 64 storage selections with up to 64 matchers each, 100,000
  series across its storage selections, 2 million matching raw rows, 2 million evaluator sample
  charges, 10 million evaluator work units, 16 MiB of materialized label text,
  and a 16 MiB JSON response. Excessive range resolution returns 400. A query
  exceeding a runtime budget returns 422 with `errorType: cost_limit`.
  Each selection charges a series once if it has a raw row in the requested
  storage window. Historical label matches outside that window cost no series slots.
  Raw rows count before same-timestamp conflict resolution.
- Two PromQL requests can run concurrently, including responses in flight.
  A busy server returns 503 with `errorType: unavailable`. The evaluation
  deadline is 30 seconds by default and `timeout` can lower it. Expiration
  returns 503 with `errorType: timeout`. A storage call already in progress
  keeps its slot until it returns.
  [Prometheus 3.16 query API](https://github.com/prometheus/prometheus/blob/v3.16.0/web/api/v1/api.go)

To check queries during writes, run this from `engine/` with the official
Prometheus 3.16.0 executable. It writes equal pairs into temporary local databases
and checks their difference through both query endpoints. It also reads a gauge
after 100,000 other series have left the five-minute window.

```sh
python3 -B bench/promql/query_consistency.py --binary target/debug/hourwing \
  --prometheus "$PROMETHEUS" --output "$NEW_EVIDENCE_DIR"
```

## Prometheus UI and Remote Read

The stock Prometheus browser UI can use Hourwing's native read-only APIs for
Query, TSDB Status, and the related status and navigation pages. Route these
requests on the UI origin to standalone Hourwing.

### Start the local UI

From `engine/`, build the single-node executable with
`cargo build --locked --release -p hourwing --bin hourwing`. Pass the absolute
path to `target/release/hourwing` as `--engine-bin` in the
[Hourwing UI offline preview](https://github.com/hourwing/hourwing-ui/blob/main/README.md#本机离线预览).
The UI checkout or its Git archive includes the upstream Prometheus 3.16.0
static assets and the benchmark pages. The preview runs one Hourwing engine,
the benchmark service, and a loopback Nginx proxy.

The preview creates its demo database in `$preview/state/data` and uses
`$preview/benchmarks` for temporary benchmark databases. Reuse the same
`--state-dir` to reopen the demo database. To open an existing standalone
database directly, pass its original directory to `hourwing --data-dir`.

At `http://127.0.0.1:18080`, open `/query` and try
`hourwing_demo_signal{instance="s0000"}`. Open `/tsdb-status` for counts and
rankings. **Consoles** opens `/bench/`, whose public report includes the original
[one-hour result](http://127.0.0.1:18080/bench/report-2026-11-24.html#service-hour).

### Native endpoints

- Query uses `/api/v1/query`, `/api/v1/query_range`, `/api/v1/parse_query`,
  `/api/v1/format_query`, and `/api/v1/query_exemplars`. Parsing returns the query
  syntax tree and formatting returns normalized PromQL, both for Hourwing's
  supported language subset. The server returns an empty exemplar
  list for a valid selector query and HTTP 204 when the expression has no selector.
- Discovery and TSDB Status use `/api/v1/labels`, `/api/v1/label/<name>/values`,
  `/api/v1/series`, `/api/v1/metadata`, and `/api/v1/status/tsdb`. The separate
  `/api/v1/status/tsdb/blocks` endpoint provides a persisted-part inventory.
  `/api/v1/features`, `/api/v1/notifications`, `/api/v1/notifications/live`, and
  `/-/ready` supply the UI capability, notification, and readiness checks.
  Keep the Prometheus admin API disabled for this setup.
  [Prometheus 3.16 TSDB Status page](https://github.com/prometheus/prometheus/blob/v3.16.0/web/ui/mantine-ui/src/pages/TSDBStatusPage.tsx)
- Under `/api/v1/status/`, `buildinfo` and `runtimeinfo` describe Hourwing's
  running process, `flags` and `config` report effective Hourwing settings,
  `self_metrics` uses the same 20 values as `/metrics`, and `walreplay` reports
  the WAL replay bounds for the current startup.
- `/api/v1/targets`, `/api/v1/scrape_pools`, `/api/v1/rules`, `/api/v1/alerts`,
  and `/api/v1/alertmanagers` return empty collections because the standalone
  server receives remote writes and runs no scraper, rule evaluator, or alert
  dispatcher. A scrape-pool detail request returns an error because there is
  no matching pool.

Prometheus can also evaluate queries against the standalone Hourwing store
using Remote Read.

```yaml
scrape_configs: []
remote_read:
  - url: http://127.0.0.1:9201/api/v1/read
    read_recent: true
```

- `POST /api/v1/read` consumes a Snappy block containing `prometheus.ReadRequest`.
  The server selects `SAMPLES` when the client offers it or leaves response types
  empty. It returns `ReadResponse` with one result per query in request order.
  Native histograms keep their integer or float counts, schema, spans, bucket
  data and custom boundaries. The sampled Remote Read protocol has no field
  for the start timestamp. Use `start_timestamp(metric)` through PromQL to
  inspect it. The float-only `/api/v1/export` format returns
  HTTP 400 when the selected samples include a histogram.
  Each query applies all its label matchers and includes both millisecond endpoints.
  Successful responses use `Content-Type: application/x-protobuf`,
  `Content-Encoding: snappy` and `X-Prometheus-Remote-Read-Version: 0.1.0`.
  An unsupported response negotiation or malformed query returns 400.
  [Prometheus 3.16.0 protobuf schema](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/remote.proto)
- Remote Read permits 1 MiB compressed and 4 MiB decoded input, up to 32 queries and
  64 matchers per query, and 100,000 selected series, 2 million matching raw rows, and
  32 MiB uncompressed response per request. Exceeding these limits returns 413
  before returning any query results. The standalone server allows four concurrent
  Remote Read and metadata requests combined, including responses in flight.
- `GET /api/v1/metadata` returns the Prometheus JSON map from metric family to
  distinct `type`, `help` and `unit` records advertised in successful Remote Write
  requests, including metadata-only requests. It accepts `metric`, `limit` and
  `limit_per_metric`. The persistent catalog admits up to eight distinct records per
  family, 8 KiB per record, 64 KiB per request and 1 MiB across all families
  (both shards combined). The charge includes 128 bytes per record plus the UTF-8
  family, help and unit bytes. Excess descriptions are skipped and valid samples
  are accepted. A name with only samples is discoverable through
  `/api/v1/label/__name__/values`. Its metadata lookup returns an empty `data` object.
  For Prometheus 3.16.0, enable RW1 `metadata_config.send`, or start the RW2 sender
  with `--enable-feature=metadata-wal-records` as in the
  [real sender verification](../rf2-successor/README.md#指标说明重启保留).

Standalone Remote Read uses the same storage snapshot and duplicate resolution as the raw export API.

### Standalone discovery

- `/api/v1/series` and `/api/v1/labels` accept GET query parameters and POST
  `application/x-www-form-urlencoded`. `/api/v1/label/<name>/values` accepts
  the upstream GET method and retains Hourwing's POST support. POST form
  values take precedence for scalar parameters. Selectors from both sources are
  combined.
- Series requests require `match[]`. Label requests accept it optionally. The
  matchers within a selector are ANDed and repeated selectors are ORed. Each
  selector must contain a matcher that rejects an empty value. Matchers test
  missing labels as empty strings and returned label values contain only
  values actually present. Quoted metric and label names in braces and
  `U__` label name escaping are accepted. Stored label names are nonempty
  UTF-8 strings and textual regexes use Hourwing's bounded Prometheus-style
  regex compiler. [Prometheus discovery API](https://github.com/prometheus/prometheus/blob/v3.16.0/docs/querying/api.md#querying-metadata)
- `start` and `end` accept Unix seconds or RFC3339 with optional fractions.
  Unix seconds round to the nearest millisecond and RFC3339 fractions are
  truncated to milliseconds. An omitted bound is open. Discovery requires
  an actual sample in the inclusive range. It reads staged, sealing, sealed,
  and persisted data, including data restored by WAL replay and reopen.
- `limit` caps the number of distinct results after selection. Zero or omission
  leaves the request uncapped by this parameter. The response includes a
  warning when results are truncated. Label names and values sort
  lexicographically and series order is unspecified. Empty results use
  `data: []`. Invalid selectors, limits, forms and reversed time ranges
  return HTTP 400 with `errorType: bad_data`.
- Discovery accepts 64 KiB total form and query input, up to 32 selectors,
  64 matchers per selector and 128 per request. The discovery scan allows
  2 million matching candidates and 50 million visited sample rows, and label
  requests can collect up to 500,000 distinct results. Discovery and both TSDB
  status routes share two in-flight slots and a 16 MiB JSON response limit.
  An exceeded query budget returns HTTP 422 with `errorType: cost_limit`.
  Unavailable slots return HTTP 503. Remote Read and writes have their own slots.

### Standalone TSDB status

- `GET /api/v1/status/tsdb` uses `limit=10` by default, including an empty
  parameter. It accepts integers from 1 to 10,000 and applies the limit
  independently to each ranking. Rankings run from greatest to smallest
  count with deterministic name-based tie breaking.
- `headStats.numSeries` and `numLabelPairs` count the resident series index
  and distinct label name/value pairs at the same publication cut. This
  includes catalog identities restored from disk. `minTime` and `maxTime`
  are inclusive sample bounds in milliseconds across all visible tiers.
  `chunkCount` counts encoded columnar pages in published memory and disk
  parts. Rows still in staging or being sealed contribute to the timestamp
  bounds as soon as they are visible. An empty store returns zero counts,
  empty rankings, and Prometheus's empty-head time sentinels
  (`minTime = INT64_MAX`, `maxTime = INT64_MIN`). The snapshot can
  include published writes awaiting durable acknowledgement, as with export.
- The rankings count series per metric, distinct values per label, and
  series per name/value pair from the index. `memoryInBytesByLabelName`
  estimates the equivalent size using Prometheus 3.16's default string label
  representation. Each pair contributes its name and value byte lengths
  plus their length prefixes, multiplied by the number of series in that
  posting. Each prefix adds one byte for a string shorter than 255 bytes
  and four bytes otherwise. This metric covers encoded label strings across
  series. [Prometheus postings statistics](https://github.com/prometheus/prometheus/blob/v3.16.0/tsdb/index/postings.go#L204) · [Default label representation](https://github.com/prometheus/prometheus/blob/v3.16.0/model/labels/labels_stringlabels.go#L574)
- `GET /api/v1/status/tsdb/blocks` lists the current manifest's persisted
  Hourwing parts in `data.blocks`. The native `id` is the part filename.
  `ulid` encodes the persisted 64-bit store ID followed by the 64-bit part
  sequence in standard Crockford base32. It is stable across reopen and
  unique for each store ID and part sequence. Its timestamp bits are part
  of the store ID. A merge publishes a new part with a new identity.
  `minTime` is the first sample's timestamp and `maxTime` is one millisecond
  after the last, giving the half-open interval expected by Prometheus
  clients. A part whose last sample is `INT64_MAX` returns HTTP 422 because
  its exclusive end cannot be represented in the wire type.
- Part `stats` count distinct series, all stored sample rows and encoded
  pages. Nonzero `numFloatSamples` and `numHistogramSamples` give the two
  sample counts separately. Separate parts can contain versions of the same
  sample before merge. `sizeBytes` is the on-disk part size. `version` is
  the validated Hourwing part format version. `compaction.generationMin`
  and `compaction.generationMax` give the inclusive generation range recorded
  in the part footer. Prometheus compaction levels and ancestry are
  unavailable for these parts. [Prometheus BlockMeta](https://github.com/prometheus/prometheus/blob/v3.16.0/tsdb/block.go#L164)

## Compatibility

To reopen an existing single-node database, pass its original directory to
`hourwing --data-dir DIR`. Hourwing reads the original float-only parts and
WAL. Parts with ordinary floats use format 1. A part with native histograms
uses format 2, and any part with a nonzero start timestamp uses format 3.
The WAL also distinguishes batches carrying start timestamps, so they survive
recovery before the first checkpoint. Use the new reader to reopen these files.
The server accepts existing remote-write payloads,
export requests and label and series queries. `/metrics` exposes `hourwing_*` names
alongside `cdb_*` aliases with identical values.

`hourwing-loadgen gen` writes manifest format `hourwing-loadgen/1` and records
`hourwing-loadgen` as the generator crate. The manifest fields, payload layout,
index layout and workload are compatible with `cdb-loadgen/1`. Rust replay and
verify can read both. Existing datasets keep their original checksums.
The SIGKILL test accepts `CDB_SIGKILL_ROUNDS` as an alias and uses the established
`cdb_durability` fixture label for existing verifiers.

The RF2 tools keep the original transport tags and raw protobuf SHA-256 for RW1
float batches. RW1 histograms and RW2 use separate preparation and append tags, so
a legacy secondary rejects these requests before the primary writes. RW2 fingerprints
the bytes `\0hourwing-remote-write-v2\0` followed by the uncompressed protobuf.
Both protocols use the existing ordered-history hash domain. Replica WAL kind 4 stores plain
floats. Kind 7 stores a batch key together with typed rows and their start timestamps.
RF2 test harnesses can still supply the legacy `CDB_RF2_*` and `CDB_ACKCHECK`
environment variables.

## What the tests establish (gate G1, local)

- WAL: the five `codex/cx-review-wal` recovery/fail-stop contracts, the group-commit race, the
  recovery decision table row by row, double crash (unsynced recovered frames are synced before
  use), active segment never reclaimed, injected EIO/ENOSPC/torn/short writes and sync failures on
  every write-path call never produce a false acknowledgement, and every `CrashFs` crash image of
  a write/rotate/reclaim sequence recovers every acknowledged frame.
- Store: round trip through staging/seal/checkpoint/merge/restart; conflicts resolve by WAL
  order (including a paused lower-LSN writer); crash images of ingest/seal/two-day
  checkpoint/merge/reclaim recover every acknowledged sample; injected faults fail-stop with no
  false acknowledgement and a fresh session recovers; bounded replay; second opener refused.
  Mutations (reclaim before publish, missing dir sync, catalog missing a generation, unsynced
  part, wrong duplicate winner) are caught.
- Server: SIGKILL loop with an fsync'd client ledger; 30 rounds, 8 writers: 290,121
  acknowledged samples verified exactly after restarts, 0 lost.

The Guangzhou Linux run of `66eafd7` verified 188 simulated power-loss cut points
on ext4 and XFS using LazyFS and dm-log-writes. During the cloud hard-reboot
test, the verifier stopped before its first query. Recovery of the 40 samples
acknowledged before that reboot remains unknown. A separate local Linux guest
running the same binary recovered all 40 acknowledged samples after a forced
stop. [Linux results](bench/RESULTS-STAGE1-LINUX.md) · [Cold-read replay](bench/powerloss/README.md)

The stable and high-churn trials check samples after the last write and again
after a clean restart. Head eviction under sustained churn (G3), RF=2 (G4), and
distributed query semantics (G5) have separate acceptance criteria.
[Churn replay](bench/stage1-replay/churn-macos/README.md) · [Correctness gates](DESIGN.md#11-correctness-gates)
