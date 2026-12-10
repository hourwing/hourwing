# Hourwing engine design (phase 1: single-node storage engine)

Revision 3 (2026-11-07). Revision 2 (6d37fc4) was reviewed again by gpt-6.1-sol (xhigh); its
findings are in `DESIGN-REVIEW.md` ("Revision 2 review"). Revision 1 (commit 829b570) was reviewed by gpt-6.1-sol (xhigh),
cursor/grok-4.7 (medium) and an independent evidence review (branch `codex/cx-engine-review`);
every finding and its resolution is in `DESIGN-REVIEW.md`. Numbers marked **budget** are design
targets. Numbers marked **measured** cite the command or the spike branch that produced them.
Nothing here claims a win over VictoriaMetrics (VM); phase 1 benchmarks decide that.

References: VM v1.155.0 source at `hourwing-ref/VictoriaMetrics` (single node) and
`hourwing-ref/VictoriaMetrics-cluster` (historical local checkouts originally under `cardinaldb-ref/`); research memos `research/{vm-internals,
phase2-distributed,phase3-query,durability-test}.md`; spikes `codex/cx-wal-fix` (WAL format and
recovery rules), `codex/cx-faultfs` (filesystem boundary, fault injection, crash images),
`codex/cx-review-postings`, `codex/cx-review-codec`, `codex/cx-seriesmem`,
`codex/cx-replication-fix` (`spikes/replication/PROTOCOL.md`).

The single-node targets and float-only write contract below describe the original phase 1 design. Local development of PromQL compatibility and native histograms started on November 26. The current API documents the mixed sample types, RW2 message, typed WAL records and parts. The distributed release and operator requirements are tracked in the roadmap. [Current API](README.md#standalone-remote-write) · [First-release roadmap](../ROADMAP.md)

## 0. Goals

Phase 1 is done when, against VM single-node on the same machine, with the same remote-write
stream, default VM flags, Hourwing is at least equal on (1) sustained acknowledged ingest
samples/s, (2) disk bytes per sample with every persistent byte counted, after a graceful restart,
(3) memory per active series at steady state. The long-term target is VM cluster at
10M/50M/100M active series and under churn, RF=2, acked writes never lost. Phase 1 also has a
correctness gate (section 11) that must pass before any performance number is reported.

Local (Mac) runs are plumbing checks only and are capped at about 250k series because this Mac
is shared and near its memory limit; comparisons at 1M+ series run on a Linux cloud box.

## 1. Durability contract

**Hourwing:** a remote-write request gets HTTP 2xx only after every sample in it, and every
series definition it depends on, is inside the WAL prefix `[0, durable_lsn)` whose bytes and
segment names were synchronised by a successful barrier:

- All file I/O goes through the `hourwing-faultfs` `Fs`/`File` traits (`codex/cx-faultfs`,
  vendored as `crates/hourwing-faultfs`). `RealFs` uses `F_FULLFSYNC` on macOS for file and directory
  barriers and `fdatasync`/`fsync` on Linux. No std::fs, mmap or raw libc file access in engine
  code, so every durability path can be exercised with `FaultFs` (EIO/ENOSPC/short and torn
  writes, sync failure) and `CrashFs` (enumerated crash images: only synced data and synced
  directory entries survive).
- **Fail-stop.** One `Fs` session per store. Any failed barrier, write, rename, unlink, mkdir or
  read during recovery is terminal for that session: the failed group and every queued,
  admitted or later request is completed with an error (503), `durable_lsn` never advances again,
  no checkpoint or WAL reclamation happens, and the process refuses writes until an operator
  restarts it. A failed sync is never retried (fsyncgate), including EINTR. Restart starts a new
  session that revalidates everything it relies on before writing or deleting anything.
- **Group commit.** Writers append complete frames to the WAL buffer under one mutex that also
  assigns the LSN, so LSN order equals buffer order. A single committer thread swaps the buffer
  (capturing `end_lsn`, the LSN after the last frame in it), appends it to the current segment
  (short writes are terminal, not retried), calls `sync_data`, and only then publishes
  `durable_lsn = end_lsn` with release ordering and wakes waiters whose `lsn < durable_lsn`.
  A frame added while a sync is in flight is in the other buffer and is never covered by that
  sync. Admission is bounded by bytes (section 7); the committer has no artificial delay: a
  group is whatever accumulated during the previous write+sync (optional `max_group_wait`,
  default 0).
- **Checkpoints** install parts, catalog segments and a manifest through the hourwing-faultfs ordered
  protocols (outputs synced, then their directory, then `atomic_replace` of the manifest, then
  reclamation of inputs and WAL segments, then a directory sync). A WAL segment is deleted only
  after a manifest whose replay cut is above every LSN in it is durable (section 5.4).

**VM single-node v1.155.0 (from source):** the remote-write handler parses and calls
`vmstorage.AddRows`, which copies rows into in-memory raw-row shards, then returns 204
(`app/vminsert/promremotewrite/request_handler.go`, `app/vminsert/common/insert_ctx.go:
FlushBufs`, `lib/storage/raw_row.go`). Raw rows become in-memory parts after
`pendingRowsFlushInterval = 2s`; in-memory parts reach disk (files and directories fsync'd,
`parts.json` atomically replaced) after `-inmemoryDataFlushInterval` (default 5s), both polled by
tickers (`lib/storage/partition.go`). There is no WAL and no code-level bound on how long an
acknowledged row stays volatile. **Measured** by `codex/cx-verify-ackcheck`
(`tools/ackcheck/verify2`, `python3 verify2.py run --output results/matrix`): after SIGKILL,
8192 of 8192 acknowledged samples per cycle were missing when the kill came 0.5, 2 or 5 s after
the last ACK, 0 missing at 10, 30, 60 s (single node, process kill only). VM cluster also
acknowledges from vminsert RAM and can complete RF=2 with one copy (`research/vm-internals.md`
1.1-1.2).

Benchmark consequence: Hourwing pays a synced WAL write and a sync wait per acknowledged
request; VM pays neither. Every throughput number is reported with this asymmetry stated, both
sides at the same client concurrency, over a concurrency sweep (section 10).

## 2. Data model and identities

- A series is a canonical label set: labels sorted by name (byte order), an empty value means the
  label is absent (Prometheus semantics: dropped on ingest, `l=""` matches series without `l`),
  duplicate names rejected (400), names must match `[a-zA-Z_][a-zA-Z0-9_]*` except `__name__`
  values, values must be valid UTF-8 (rejected with 400 otherwise, as Prometheus does).
- `label_hash = xxh3_64(canonical bytes)`, canonical bytes = `name 0xFF value 0xFF ...`. Phase 2
  routing uses a different function (`xxh3_128` of the same bytes, mod 4096 slots) so the head
  table and routing never correlate. A hash never proves equality; equality is checked on bytes.
- **SeriesId** `u64 = [slot:16][local:48]`, phase 1 slot 0. Assigned under the WAL append mutex
  in the same critical section that appends its `SeriesDef` frame, so a series id cannot appear
  in any frame earlier than its definition, and (because durability is a prefix) any durable
  frame that references an id implies its durable definition. Recovery sets
  `next_local = max(manifest.next_local, max replayed id + 1)`. Ids of definitions lost in a crash
  were never referenced by an acknowledged frame and may be reused locally. Phase 2 replaces
  local allocation with primary-assigned ids from metadata-reserved blocks (section 9). Ids are
  never reused once durable.
- **head_ref** `u32`: dense in-memory ordinal of a series in the head, used by postings so bitmaps
  stay dense. Not persisted; rebuilt on open.
- Samples are `(series_id, timestamp_ms i64, value f64)`. Values are preserved bit-exactly
  (every NaN payload, -0.0, infinities, subnormals). VM's decimal conversion is not bit-exact for
  arbitrary floats and drops non-stale NaNs.
- **Conflicts.** For one `(series, timestamp)` the value with the highest WAL position wins:
  across checkpoint generations by generation number, inside a generation by `(lsn, ordinal in
  frame)` (section 5). Identical duplicates collapse. A client retry is a new write: if another
  writer wrote a different value for the same `(series, ts)` between the original and the retry,
  the retry's value wins. Remote write 1.0 carries no idempotency key; phase 2 internal batches
  carry immutable batch ids (section 9).

## 3. In-memory head

The head resolves `labels -> series` for ingest and holds the in-memory inverted index. It holds
**no per-series sample buffers**; samples go to shared staging (section 5), so sample memory
scales with ingest rate, not series count.

### 3.1 Structures

- **Strings**: every distinct label name and value is stored once in a chunked string arena
  (64 KiB chunks, no per-string heap object); `sym: u32` indexes a `Vec<(chunk_off u32, len u32)>`.
  Interning: 64 sharded `hashbrown::HashTable<u32>` keyed by the string's hash (stored alongside).
- **Pairs**: each distinct `(name_sym, value_sym)` gets `pair: u32` in a `Vec<[u32; 2]>`, interned
  the same way. Pair ids are what postings are keyed on.
- **Series record** (chunked array indexed by `head_ref`, append-only in phase 1):
  `series_id u64, label_hash u64, labels_off u32, labels_len u16, flags u16` = 24 bytes.
- **Label set encoding**: the series' pair ids **in canonical label-name order** (so equality
  zips with the sorted request labels), as zigzag deltas from the previous pair id, LEB128, in a
  chunked byte arena per head shard.
- **Series hash table**: 256 shards, `RwLock<hashbrown::HashTable<u32 head_ref>>`, hashed by the
  record's stored `label_hash` (resize never decodes labels). Lookup: hash the canonical request
  labels, probe; for each candidate with equal stored hash, decode its pair ids and compare each
  `(name, value)` with the request's sorted labels. Pairs shared by many series (job, instance,
  `__name__`) are hot in cache; a unique-per-series value costs one cache miss.
- **Postings**: `pair -> RoaringBitmap<head_ref>`, resident, native `roaring` crate (not
  serialized): **measured** at 1M dense series of the bench shape 13.3 B/series total with 3-way
  AND p99 3.4 us (`codex/cx-review-postings`, allocator-measured), vs 7.3 B/series and 66 us for
  a compact adaptive encoding. Plus `name_sym -> Vec<pair>` for label-value listing and regex.
  Updated at series creation under the postings shard lock.

### 3.2 Memory accounting (**budget**, to be replaced by measured RSS)

| Component | Bytes per series | Notes |
|---|---:|---|
| hash table slot + control (256 shards, load 0.44-0.875) | 7-11 | |
| series record | 24 | chunked array, no per-record allocation |
| label set encoding (15 labels) | 15-35 | ~1-2 B per label when pair ids are small |
| postings (native roaring, 15 labels) | ~13-20 | 13.3 measured at 1M on a different bench shape |
| strings + pairs, per distinct unique value | 35-60 per unique value | ~0 when values are shared |
| **total, shared-label workloads (avalanche)** | **~60-80** | |
| **total, one unique value per series** | **~100-140** | |

Shared, bounded, not per series: staging (section 5, default 64 MiB), in-memory parts (default
128 MiB), WAL buffers (2 x 8 MiB), request buffers (bounded by admission), allocator slack. At
250k-1M series these fixed budgets dominate RSS, so we report RSS at real-time ingest rate and at
max rate, and report anonymous memory, `phys_footprint` and host memory pressure separately
(VM maps files and allocates caches with anonymous mmap; Hourwing reads with `pread` so its
file cache is outside RSS). The Linux `codex/cx-seriesmem` spike measured 680 B/active stable and
778 B/active under churn at 10M, but it keeps 240 samples per series in memory; it is a lower
bound for that design, not for this one, whose head keeps no samples.

VM single-node (from source, per series, payload only): ingest `tsidCache` entry
`L + 36` bytes (raw metric name of L bytes, 32-byte legacy TSID, 4-byte header; single-node TSID
is 24 bytes), plus `metricIDCache` 36 B and `metricNameCache` `M + 12` B when populated by
queries, plus `uint64set` membership sets (~0.125 B/id dense). All are caches capped by
`-memory.allowedPercent` (60%), so VM evicts under pressure; measured RSS is the only valid
comparison.

### 3.3 Churn lifecycle (phase 1 scope)

Phase 1 keeps every series created since open resident (append-only arenas). That bounds head
memory by *retained* series, not active series, which is acceptable for the phase 1 benchmark
(no churn) and is the known gap for the churn workload. The planned design, recorded so phase 1
formats do not block it: head generations per day; a series with no sample for `N` days (default
2) is not copied when a shard is compacted into a fresh generation (strings, pairs, label sets and
postings are rebuilt from live series only, then swapped under the shard lock with an epoch-based
reclamation of the old arenas); its identity stays in the on-disk catalog; a returning series is
found through a persistent `label_hash -> series_id` index (hash-partitioned so each lookup
probes one run) and gets its old id back.

## 4. Write path

Lock order: admission credits (no lock held) -> generation gate (shared) -> head shard ->
WAL buffer mutex. Nothing waits for capacity, I/O or another generation while holding the gate
or a shard lock.

1. `POST /api/v1/write`: remote write 1.0 (protobuf `WriteRequest`, snappy block format).
   Reject compressed bodies > 32 MiB and decoded size > 64 MiB (snappy header read before
   allocating), > 512 labels per series, label name > 1 KiB or value > 16 KiB, duplicate label
   names. Native histograms and exemplars are rejected with 400 (unsupported in phase 1, not
   silently dropped). Zero-copy protobuf parse; labels are slices of the decoded buffer.
2. Admission: before reading the body, reserve credits for `Content-Length` (compressed); after
   reading the snappy header, reserve credits for the decoded size; both are held until the
   response is sent (they cover the parse buffers and the encoded WAL payload). Staging and
   in-memory parts are bounded separately by back-pressure (step 3 waits while staging exceeds
   4x the seal size or in-memory parts exceed 2x the checkpoint budget). Total in-flight requests
   are bounded by a semaphore. Waiting happens before the gate, holding nothing.
3. Take the **generation gate** in shared mode (a `parking_lot::RwLock`, writer-fair). For each
   series: canonicalize (sort only if needed), hash, look up. On a miss: take the head shard write
   lock, re-check, then under the WAL mutex allocate the series id and append its `SeriesDef`
   frame, then insert into the head and postings, then release the shard lock. Finally append one
   `Samples` frame for the whole request (samples sorted by series id so ids delta-encode) and
   copy its rows into the calling worker's staging shard tagged with `(lsn, ordinal)`. Release the
   gate.
4. Release the request buffers, then await `durable_lsn > lsn` (async), then reply 204. On
   fail-stop reply 503.

Because every WAL append and the publication of its effects happen inside the shared gate, the
sealer (exclusive gate) observes a state in which every frame with `lsn < next_lsn` has its rows
in staging and its series in the head's pending-catalog list. That is the cut used in section 5.4.

### 4.1 WAL format (adopted from `codex/cx-wal-fix`)

Files `wal/<segment_seq:016x>.wal`, segment sequence contiguous from the first live segment.
All integers little endian.

| Structure | Layout |
|---|---|
| Segment header, 32 B | magic `HWWAL001` (8; legacy `CDBWAL01` accepted on read), segment seq (8), first LSN (8), reserved 0 (4), CRC32C of the preceding 28 bytes (4) |
| Frame prefix, 8 B | body length (4, 1 ..= 16 MiB), CRC32C of the 4 length bytes (4) |
| Frame body | LSN (8), kind (1), reserved 0 (3), stream (4), epoch (4), payload |
| Frame suffix, 4 B | CRC32C of the body |

Kinds: 1 `SeriesDef` (`series_id u64`, label count, length-prefixed names and values), 2
`Samples` (count, then per sample zigzag series-id delta, zigzag timestamp delta, raw f64), 3
`Fence` (phase 2: stream, minimum epoch). `stream`/`epoch` are 0 in phase 1.

Writing: segments are created exclusively, the header written and synced, the WAL directory
synced, all before any frame is acknowledged; a segment is rotated only after its last group was
synced; frames never span segments; no preallocation that extends logical EOF; a group is
written with one positional write and a short count is terminal. A request whose samples
exceed one frame (16 MiB body, at most 400,000 samples) is split into several `Samples` frames
under the same gate hold; the request is acknowledged after the last one is durable.

Recovery (every rule is an acceptance test, section 11):

- Complete, error-checked directory listing before any decision; any entry/read/metadata error
  is fatal (no "unreadable means empty").
- Segment sequences must be contiguous; header magic/CRC/sequence/first-LSN must validate; frame
  LSNs must be contiguous across segments.
- Bad length CRC, length out of bounds, bad body CRC, nonzero reserved bytes, a frame that ends
  before EOF but fails validation, or any record after a padding region: **fatal**, in every
  segment including the newest. Recovery never truncates past a checksum failure.
- Legal repairs, only in the newest segment: (a) an incomplete final frame whose prefix is valid
  and whose declared end lies beyond EOF (an interrupted append of an unsynced, therefore
  unacknowledged, group); (b) an all-zero suffix of any length, verified byte by byte;
  (c) an interrupted creation (file shorter than a header, or all zero). Repairs truncate or
  remove, then sync the file or the directory; a failed repair is fatal.
- After recovery the engine always starts a new segment; it never appends to a recovered one.

**Fault model and the limit of tail repair.** The engine assumes the device honours successful
barriers and that a crash can leave only a prefix of the unsynced bytes of the last group (plus
zero fill). Under that model the repairs above discard only unsynced, hence unacknowledged,
bytes. The format cannot distinguish that case from damage to synced bytes that happens to look
like a torn tail (an acknowledged final frame truncated, or overwritten with zeros): CRCs detect
damage but do not record acknowledgement history. Single-node phase 1 therefore guarantees
fail-closed behaviour for checksum damage anywhere except in a suffix that is a legal torn tail;
full detection of acknowledged-tail damage needs an independent committed boundary and is
provided by RF=2 (the other replica's receipt) in phase 2.

Recovery decision table for the newest segment, from the last complete valid frame onward:

| Bytes after the last valid frame | Classification | Action |
|---|---|---|
| none | clean | none |
| all zero, any length | padding / zero-filled tail | truncate, sync |
| 1-3 bytes | torn length; legal if some completion is a length in `[20, 16 MiB]` | truncate, sync; else fatal |
| 4-7 bytes | length in bounds and present CRC bytes match the length's CRC32C | truncate, sync; else fatal |
| prefix valid, body incomplete | present body bytes agree with the expected LSN, a known kind, zero reserved bytes, and any present suffix bytes match the body CRC | truncate, sync; else fatal |
| prefix valid, frame complete, CRC bad | damage | fatal |
| bad length CRC with 8+ bytes present | damage | fatal |
| valid frame then anything not covered above | damage | fatal |

In sealed segments every non-clean tail except all-zero padding is fatal. Each row has a test
(`wal/tests.rs`).

## 5. Samples: staging, generations, parts, checkpoints

### 5.1 Generations

A **generation** is the set of WAL effects between two seals. Sealing takes the gate exclusively,
reads `cut = wal.next_lsn()`, swaps every staging shard and the pending-catalog list for empty
ones, and releases. Generation `g` therefore contains exactly the effects of frames with
`cut[g-1] <= lsn < cut[g]`, across all days and series. Seals happen every 1 s or when staging
reaches its budget.

A sealed generation is turned into one **in-memory part per UTC day** it touches: rows sorted by
`(series_id, timestamp, lsn, ordinal)`, duplicates resolved keeping the last, encoded into pages
(section 5.2). Staging rows are 32 bytes (`sid u64, ts i64, value f64, lsn_offset u32,
ordinal u32`). Parts carry `[gen_lo, gen_hi]`.

### 5.2 Page format

Pages hold runs of consecutive series ids (columnar, one header per page, at most 8192 samples
and 2048 runs): series id deltas, counts, per-run timestamp mode (constant, constant delta,
delta, delta-of-delta, same-as-previous-run) and value mode (lossless decimal const / delta /
delta-of-delta, or byte-aligned XOR), zstd over the body when it saves at least 10% (implemented
and property-tested in `crates/hourwing-encoding`). Decimal is used only if every value round-trips
bit-exactly **at the run's final common exponent** (`to_bits` equality after rescaling); runs with
mantissas over 2^32 also try XOR and keep the smaller encoding.

Codec evidence (`codex/cx-review-codec`, dense synthetic mixture): VM-style decimal 1.642
B/sample and a hybrid at VM's fidelity 1.646 B/sample are at parity; a **bit-exact** hybrid costs
1.712 B/sample and a bit-exact VM-style control 1.801. Exactness costs a few percent on dense
data, so the codec is not where disk wins come from. Multi-series pages are a new, unmeasured layout whose
expected benefit is in short runs (fresh parts, churned series, phase-1 datasets of 40-240
samples per series), where VM pays a per-block header (81 B serialized single node, compressed
with neighbours). Sparse-page benefit and narrow-read amplification are measured on the complete
data directory, not argued.

### 5.3 Part files

One file per part, `data/part-<seq:016x>.cdp`, written once, never modified: page bodies; index
blocks of 256 page headers (zstd), each with a CRC32C; a meta block (format version, day,
`[gen_lo, gen_hi]`, series range, sample count, time range, index block directory); a 32-byte
footer (meta offset, meta length, meta CRC32C, magic `HWPART01` — legacy `CDBPART1` accepted on
read, 4 zero reserved bytes, footer CRC32C). Each page header carries the page body's
CRC32C. Reads use `File::read_at` through hourwing-faultfs (no mmap, bounded caches).

### 5.4 Checkpoints (the global replay-prefix invariant)

A checkpoint installs **every** sealed generation up to `G` at once:

1. Seal (so `G` is the newest generation and `C = cut[G]`).
2. For each day touched by in-memory parts of generations `<= G`: merge them into one disk part.
   Write and sync each part file.
3. Write and sync one catalog segment `data/cat-<seq:016x>.cdc` (header magic `HWCAT001`, zstd
   blocks with CRCs, 32-byte footer with magic `HWCATF01`; legacy `(CDBCAT01, CDBCATF1)` pair
   accepted on read) with every `SeriesDef` created in generations `<= G` that is not in an
   earlier segment (series id + labels).
4. Sync the data directory, then `atomic_replace` the manifest (`MANIFEST`, header magic
   `HWMAN001`; legacy `CDBMAN01` accepted on read): format version, store id,
   checkpoint number, `replay_from_lsn = C`, `next_series_local`, live part list (day, seq,
   generation range, size, CRC), catalog segment list, per-stream fences (phase 2), CRC32C over
   the manifest body.
5. Only after that returns: drop the installed in-memory parts. If the nonempty active WAL
   segment ends at `C`, sync an empty successor starting at `C` and switch the writer to it
   between groups. Delete retired WAL segments whose every frame is below `C` and that no
   snapshot or stream pins, oldest first with a directory sync after each deletion, then
   obsolete data files and a directory sync.

Invariant: after step 4, every effect of every frame with `lsn < C` (samples of all days, series
definitions, ids) is discoverable from the manifest alone, and nothing with `lsn >= C` is in an
installed file. Recovery loads the manifest, the catalog segments (head and postings are rebuilt
from them), then replays WAL from `C` into new generations. Checkpoints run every 10 s or when
in-memory parts exceed their budget, strictly one at a time, serialized with merges through one
manifest lock. A checkpoint failure is fail-stop.

### 5.5 Merges and conflict order

Within a day, parts are kept in generation order and a merge only combines a contiguous window
(size-tiered over adjacent parts, 4-16 inputs of similar size, output/largest-input ratio as in
VM's `appendPartsToMerge`). For equal `(series, timestamp)` the part with the higher generation
wins. Merge outputs are published through the same ordered protocol (outputs synced, manifest
replaced, inputs deleted after the manifest is durable). Readers pin the manifest version they
opened; deletion waits for pins to drop.

## 6. Inverted index

- **Catalog (durable)**: catalog segments, written once per checkpoint, merged in the background.
  This is the series identity store and the source for rebuilding the head on open.
- **Postings (resident)**: native roaring bitmaps of `head_ref` per pair (section 3.1).
- **Time presence**: each part's meta lists its series range and sample counts; per-day presence
  bitmaps (of `head_ref`) are derived when parts are installed. Phase 3 time-prunes selectors with
  them; phase 1 uses them only to bound export scans.
- **Matchers**: `=`, `!=`, `=~`, `!~` with Prometheus semantics (regex fully anchored; a matcher
  that matches the empty string also matches series without the label). Evaluation: positive
  matchers by estimated cardinality (bitmap length), intersect smallest first, then subtract
  negatives; a selector with no positive non-empty matcher is rejected (as Prometheus does).

VM writes a per-day index per continuing series (about 23 logical items per series per day at 10
labels, `research/vm-internals.md` 3.4); this catalog writes each series once. Whether that turns
into disk, CPU and lookup-latency wins is measured under churn in later phases.

Phase 1 read API, enough to verify data: `/api/v1/export` (VM-compatible JSON lines, raw
samples, `match[]`, `start`, `end`), `/api/v1/series`, `/api/v1/labels`,
`/api/v1/label/<name>/values`, `/api/v1/series/count`, `/health`.

## 7. Concurrency, admission and background budgets

- tokio multi-thread runtime for HTTP; parse and resolve on the request task; the durability
  wait is async and holds no request buffers.
- Admission: see section 4 step 2 (byte credits default 1 GiB, at most 256 in-flight requests).
  The WAL buffer is bounded separately (16 MiB; appenders wait on the WAL's space condvar). A WAL
  group is whatever accumulated during the previous write+sync, capped by the buffer bound;
  there is no per-stream fairness in phase 1 (one stream).
- Threads: 1 WAL committer, 1 sealer/checkpointer, a merge pool of `max(1, cores/4)`.
- Staging: one shard per tokio worker (thread-local index), `Mutex<Vec<Row>>`.
- Back-pressure: if staging exceeds its budget the next seal is triggered; if in-memory parts
  exceed theirs, the checkpoint is triggered and admission waits. No inline sealing on writer
  threads.

## 8. Recovery

Open: acquire an exclusive lock file; sync the data directory's parent and the data and WAL
directories (re-establish barriers in the new session); read and validate the manifest (CRC,
version, every referenced file exists with the recorded size and footer CRC); load catalog
segments into the head; recover the WAL per section 4.1 from `replay_from_lsn`, applying
`SeriesDef` (same id + same labels: no-op; same id, different labels: fatal) and `Samples`
(unknown series id: fatal) into new generations; start a new segment; take a checkpoint; delete
files not referenced by the manifest only after it is durable (`stabilize_then_delete`). Never
initialize an empty store over a directory that could not be fully listed or that contains
unrecognised files.

## 9. Phase 2 hooks

The phase 2 design hashes the full series identity into 4096 fixed slots, places the slot map
under a 3-member metadata quorum, and assigns two durable owners per slot. The handoff model
requires complete repair before activation and acknowledges a batch after both owners' WAL syncs. See
`research/phase2-distributed.md` and `spikes/replication/PROTOCOL.md` for the design history.

The November 25 product review selected a different handoff order for the first release. After
fencing the old writer and sealing its committed history, the new pair may confirm new batches
once both have durably stored them. Historical repair proceeds in parallel. Each replica must
persist the committed ranges it can serve and the gaps still awaiting verified installation.
A query pins its per-slot read positions and must obtain complete coverage from eligible
replicas, including any lookback its expression requires. An uncovered range returns a query
error with the affected scope. The production protocol and its three-node acceptance are pending.
[First-release coverage and query contract](../ROADMAP.md#缺失范围与查询完整性)

| Need | Provision in phase 1 |
|---|---|
| Physical vs logical positions | Node LSN is physical (WAL order on this node). Every frame also carries `(stream, epoch)`; phase 2 adds per-stream `stream_seq` ranges and immutable `batch_id` + payload CRC in the `Samples` payload header (format version bump), so replicas agree on logical positions while multiplexing slots into one physical WAL and one group commit. One request becomes one envelope with per-stream sub-records, not one frame per slot. |
| Stable replica-consistent ids | `SeriesId = [slot:16][local:48]`; primary-assigned in phase 2 from metadata-reserved blocks, carried in `SeriesDef`. |
| Fencing | `Fence` frame kind; per-stream minimum epoch persisted in the manifest and serialized with appends under the WAL mutex; appends below it are rejected. |
| Idempotent internal retries | Phase 2: bounded per-stream ledger of recent batch ids with payload CRC; identical replay is a no-op, conflicting reuse is rejected. |
| Watermarks | `next_lsn`, `durable_lsn`, `replay_from_lsn` now; phase 2 adds per-stream durable and visible sequence numbers. |
| Snapshots | Slot export is a rebuild, not a file copy: filter part pages by series-id range (slot = top 16 bits, parts are sorted by series id), extract catalog entries for the slot, plus the WAL suffix from the snapshot cut; pinned through the manifest. |
| Change streaming | WAL frames are addressable by LSN; a reader API streams validated frames from an LSN. |

Engine obligations that must be specified and tested before the replica boundary is built (from
the revision 2 review; the fields above do not solve them):

- **Sequenced application.** Conflict order must be replica-consistent: replicas apply a
  stream's batches in `stream_seq` order (the primary's order), and the LWW conflict version
  becomes `(stream_seq, ordinal)` instead of the local LSN. A secondary that receives batches out
  of order buffers them until the gap is filled; it never appends out of order.
- **Retry ledger persistence.** The ledger `(stream, batch_id) -> (stream_seq, payload CRC)` is
  checkpointed with the manifest and rebuilt from the WAL suffix; a retry older than the ledger's
  horizon is rejected (routers retry only within a bounded window), never applied as a fresh
  write.
- **Read publication.** A replica issues a durability receipt only after the batch's effects are
  published into its read view (head, staging) under the gate. In the full-repair model either
  active owner can satisfy a read barrier at `stream_seq`. During background historical repair,
  publishing a new batch certifies its own coverage. Older ranges need their own installation
  evidence before this replica can serve them.

## 10. Benchmark method

- VM v1.155.0 `victoria-metrics-darwin-arm64` release (tarball sha256
  `d0d79e85f1d001530f63449847839bec056bc3d93b547c03005faf53a61d8c48`, binary sha256
  `d5bb8869bfe53a3832e7f826a2090ce6c1832afc59d1ab1b66b2d22b13d9dfc6`), native, default flags
  except `-storageDataPath`, `-httpListenAddr`, `-retentionPeriod=100y`,
  `-search.maxUniqueTimeseries` (verification queries only). No Docker. One system at a time.
- Workload (`crates/hourwing-loadgen`, see `bench/README.md`): avalanche v0.7.0 as scraped by
  Prometheus: 15 labels per series (`__name__`, `cycle_id`, `instance`, `job`, 10
  `label_key_kkkkk_<i>`, `series_id`), 15 s interval, 2000 series per request, gauges and
  counters with avalanche's value rules, pre-generated, replayed in per-series order at max rate.
  Sink ceiling measured separately and checked to be well above either system.
- Concurrency sweep 8/16/32/64 at equal settings for both; report samples/s, p50/p99/max request
  latency, errors; durable vs acknowledged semantics stated.
- Disk: `du` of the whole data directory (data, index, WAL, caches, manifests) after graceful
  stop and restart; VM additionally after `/internal/force_merge` once its merge metrics return
  to zero; both with and without VM's `cache/` directory listed separately.
- Memory: RSS, anonymous memory and `phys_footprint` sampled during a paced real-time run after
  warm-up, median over the second half; host swap and memory pressure recorded; runs invalid
  if the host is swapping.
- 3 runs per configuration, median, all raw results kept.

### 10.1 Prospective high-cardinality topology query benchmark

Use the existing BlueKing CMDB query as a workload reference, not as an Hourwing
feature or acceptance result. [BlueKing PR #836](https://github.com/TencentBlueKing/bkmonitor-datalink/pull/836)
and its [pinned Node → Pod → ReplicaSet → Deployment testcase](https://github.com/TencentBlueKing/bkmonitor-datalink/blob/33bf9bc2d0be195b48c98d887eee0156b913a5c5/pkg/unify-query/cmdb/v1beta1/query_maker_test.go#L127-L135)
show edges represented as labeled time series. The query traverses a fixed path
using `* on(...) group_left()`, reducing each hop with `count by (...)` before
matching on the next entity key. This is a baseline for comparing the same
PromQL workload in Hourwing and VictoriaMetrics, not a proposal for a graph API.

For range queries, the BlueKing generator uses `count_over_time(edge[step])`:
each edge need only have an observation within the trailing window. Include a
fixture with edges observed at different times in that window. The presence
baseline can return a match; a stricter simultaneous-validity query needs
explicit validity semantics and a separate oracle and must not be conflated
with the baseline.

If scheduled, start with this one bounded path. Use matched inputs and settings,
record active edge series, fan-out and churn, check result equivalence per step,
and include missing-edge and duplicate match-key cases. Report p99 for the same
query mix only after verifying correctness (G5); distinguish single-node and
cluster results. No implementation, benchmark run, or performance target is
committed by this note.

### 10.2 Prospective cross-signal correlation roadmap

Follow-up only, after the current single-node, high-cardinality, and churn
acceptance work. The goal is one product and query API, not one physical
engine. A one-node deployment may be useful, but metrics, traces, and logs
need separate resource budgets and retention even when colocated.

1. **Metrics → traces → logs.** Keep exemplar trace/span IDs outside labels
   used to derive `SeriesID`. Look up a sampled trace by ID, then correlate logs
   by trace/span ID and a bounded time range. Query existing trace and log
   backends first. Treat missing exemplars, unsampled or expired traces, and
   absent or expired logs as explicit outcomes, not evidence that an event
   never happened. Keep backend I/O off the metrics write/ACK path; verify
   metrics ingest and query SLOs are unaffected under load and backend failure.
   See the OpenTelemetry [exemplar model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/#exemplars)
   and [log trace-context fields](https://opentelemetry.io/docs/specs/otel/logs/data-model/#trace-context-fields).
2. **Topology and observed traffic.** Extend the workload in §10.1 with
   time-valid entity relationships, kept distinct from service-to-service
   traffic observed in sampled spans. Do not infer same-request membership
   or causality from a shared time window or a topology edge alone.
3. **Evidence query for people and AI.** Bound each request by tenant, time
   range, fan-out, result size, and deadline. Enforce tenant scope on every
   lookup and return source references, observed vs. inferred links, and
   missing or partial evidence. Treat log bodies as untrusted data, not
   instructions.

Native trace or log storage is optional and should be considered only if
measured demand justifies it. This note adds no backend, code, or current
acceptance commitment.

#### SQL access and time-valid traversal

Use read-only SQL as an entry point to the graph, alongside the existing
PromQL workload. Expose logical entity and edge tables with scoped stable
identities, relation types, validity, and evidence references. Ordinary SQL
can inspect entities and edges and join them to time-bounded metrics, logs, and
traces. The SQL interface does not dictate whether the graph is derived at
read time, materialized, or indexed.

Start with a bounded `WITH RECURSIVE` reference query and a small correctness
oracle. At a point in time, traverse only edges valid at that instant. Over
a range, intersect the requested interval with each edge's validity along
the path and return the surviving interval(s). Use half-open intervals
`[valid_from, valid_until)`; discard empty intersections. Two edges seen in
the same minute do not prove a simultaneous path: if A→B is valid in
`[05s, 20s)` and B→C in `[35s, 50s)`, return both edge observations but no
simultaneous A→C path. A topology path does not prove that any one request
took it; that requires matching trace evidence. Keep unknown validity from
being silently treated as an unbounded interval.

Once the semantics are stable, expose traversal as a SQL table function and
through the query API, sharing the same temporal rules, tenant checks, cycle
handling, depth and fan-out bounds, and original evidence references. Compare
the recursive reference, GreptimeDB's experimental semantic graph with
access to raw signals and explicit validity, and any optimized Hourwing
implementation on the same rollout and non-overlapping-edge fixtures. Measure
result correctness, wide-window and multi-hop p99, and resource cost before
choosing whether to materialize edges or index adjacency. This is future work,
not a change to the current acceptance gates.

#### One query for topology and telemetry

Expose one bounded incident query through SQL and the query API. Plan it
in the database query layer, and let each signal store execute the filters,
projection, and aggregation it supports. A single logical query need not
share a physical store, and it does not imply an atomic snapshot across
external backends. Start with the existing signal backends before moving
data or indexes into Hourwing.

For a historical rollout, resolve the affected topology at the incident time
and produce a reusable set of candidates keyed by tenant, stable entity ID
(such as Pod UID), and valid interval. Batch those keys and intervals into
metrics and trace lookups, running independent work in parallel. Where an
exemplar or a matching span supplies a trace ID, use that ID to fetch the exact
trace and its logs under the same tenant. Retain source references. An
entity-time match is useful evidence but does not establish same-request
identity. Report unavailable backends, missing trace context, and partial
results separately from successful queries that found no matching data.

Push down bounded filters before transferring rows, and avoid unbounded
fallback scans or per-entity round trips when a backend cannot apply the
filters. Validate against the equivalent separate queries using the same
input and evidence requirements. Measure end-to-end p99, rows and bytes
scanned, backend requests, bytes transferred, and the effect on regular
monitoring queries. Include both a selective incident and a high-fan-out case.
Only add native indexes or colocate signal data where those measurements
show a repeatable benefit. This does not add a current implementation or
acceptance requirement.

### 10.3 First public release and external evaluation roadmap

Keep single-node work as an internal milestone. Do not publish it as the first
Hourwing product release. The first public release should be a usable
distributed Prometheus storage product, not a benchmark preview. This roadmap
does not change the project's scale targets, correctness gates, or acceptance
criteria.

Before proposing publication, demonstrate that an operator unfamiliar with
Hourwing can follow the docs to deploy it, connect an existing Prometheus
Remote Write sender and use the documented PromQL subset, monitor it, and
recover it after a node failure. Run matched stable and high-churn workloads
with concurrent reads and writes. Report sustained acknowledged throughput,
write and query p99, RSS (including growth over time), and disk use. With
default RF=2, verify that the cluster continues to serve reads and writes
after one node fails; report the observed interruption or recovery time and
reconcile acknowledged samples against an independent ledger. State covered
failure modes and limits. The topology and cross-signal work in §10.1–§10.2
is not required for the first release.

After product acceptance and an explicit publication decision:

1. **Publish a reproducible comparison.** Use matched hardware, resource
   budgets, retention, and replica counts. Report differences in ACK and
   failure semantics rather than presenting them as equivalent. Use the
   [VictoriaMetrics Prometheus benchmark](https://github.com/VictoriaMetrics/prometheus-benchmark)
   for a shared Remote Write, query, and churn workload, supplemented with
   the independent failure/recovery ledger. Pin versions, configs, inputs
   and scripts; publish raw results and limitations. Consider a
   [PromCon](https://promcon.io/) talk when a relevant call for proposals
   opens and the evidence is ready.
2. **Report compatibility and submit a benchmark adapter.** Run the pinned
   [Prometheus PromQL suite](https://github.com/prometheus/compliance/tree/main/promql)
   in full, list unsupported or failing cases, and consider requesting
   [PromLabs](https://promlabs.com/promql-compliance-tests/) inclusion.
   Consider a [TSBS](https://github.com/timescale/tsbs) DevOps adapter PR
   for bulk load and query comparisons. Neither is evidence of sustained
   read/write performance under churn.
3. **Request directory inclusion after release.** Consider the
   [CMU Database of Databases form](https://dbdb.io/suggest) and
   [DB-Engines](https://db-engines.com/en/contact). A directory listing or
   popularity rank is not a performance result. Do not add SQL or change the
   product model merely to enter ClickBench.

No benchmark run, external submission, or public release is authorized by
this roadmap.

### 10.4 Adopted: RouteKey (product / multi-tenant) partitioning and adaptive block management (2026-11-30)

**Status: finalized on 2026-11-30 alongside cluster architecture decisions D1–D11.**
`hourwing-engine` and `hourwing-promql` now evolve strictly as the local **Tablet Storage &
Streaming Operator Kernel** inside the unified distributed node (standalone single-node product
shells, `shards.rs`, and standalone single-node cloud benchmark gates are retired). See
[docs/design-proposals/cluster-architecture-decisions.md](../docs/design-proposals/cluster-architecture-decisions.md)
and
[docs/design-proposals/product-partitioning-and-adaptive-compaction.md](../docs/design-proposals/product-partitioning-and-adaptive-compaction.md).

Finalized summary:

- **`RouteKey` (`<namespace>[:<subkey>]`) mapped to immutable `scope_id: u32`.** HTTP accepts
  `/r/<route_key>/...`, `X-Hourwing-Route-Key`, and `X-Scope-OrgID` (defaulting to `default` in
  relaxed mode, or enforcing explicit keys + prefix token ACLs in strict multi-tenant mode).
  Internal WAL, parts, catalogs, and diagnostic views (`/tsdb-status`, discovery) isolate strictly
  by flat `scope_id: u32` while the control plane maps names and `<tenant>:*` prefixes. Series
  identity is `(scope_id, canonical_labels)` and `SeriesID` (`[slot:16][local:48]`) is allocated
  exclusively by the tablet primary.
- **Partition key `(scope_id, time window)` with independent part files (no pack parts).** Slab
  pack-parts are dropped for M1; from L1 on, every `(scope_id, time window)` writes independent
  part files and never merges across scopes. Exception (2026-11-30 review): a checkpoint's L0
  output may hold several scopes as independent sections (own page range, index directory, series
  bitmap and time range) to avoid tiny-file explosions; the first merge splits it per scope.
- **Merge by union series count, not bytes.** For candidate parts M, `U = |∪ series(Mi)|` (exact
  roaring OR) and amplification `a = U / W` (W = mean active series per base window). Merge only
  if `U ≤ S_max(class)`, `a ≤ A_max`, samples and span stay under their caps. Stable scopes merge
  to long spans; churny scopes stop early; parts over `S_max` split by series hash into `2^k`.
  The existing size-tiered rule (section 5.5) stays as a secondary write-amplification bound.
- **Per-series time ranges inside parts.** Each part encodes per-series `[min_ts, max_ts]` so query
  limits count only series with samples in `[start - lookback, end]`; a background merge can never
  make an answerable query fail.
- **High-cardinality tablet kernel & logical replica coordinates.** Generational `Head` eviction,
  time-chunked disk-backed postings, and `u32` symbol-ID streaming partial aggregation run inside
  each tablet, while replica coverage and backfill use logical `(scope_group, tablet_id, epoch,
  committed_seq_range, [min_ts, max_ts])` slices rather than physical part `seq`.
- **Review additions (2026-11-30, cluster decisions D2 rules 5-7, D3, D12).** One node-level shared
  WAL carries every tablet replica as a logical stream (frames tagged `(tablet_id, epoch,
  tablet_seq)`, per-tablet fence, watermark, retry ledger, `max_local_id` and checkpoint cut), so a
  node keeps a single group commit. Read views expose only `(epoch, tablet_seq) <= committed_seq`;
  a divergent replica is rebuilt as a learner, never tail-truncated; conflict order uses
  `(epoch, tablet_seq, ordinal)` instead of local LSN; during history repair the primary ships
  series definitions with samples. Today a `Store` binds exactly one `(stream, epoch)`
  (`manifest.rs`), so multi-tablet streams and committed-only visibility are new engine work.

## 11. Correctness gates

Gates, in order; each benchmark claim names the gate it passed:

- **G1 local plumbing** (Mac, <= 250k series): items 1-7b below pass; numbers are plumbing only.
- **G2 Linux durability**: the same suite on the Linux target filesystem plus item 8
  (power-loss); Linux artifact hashes and configuration recorded. Phase 1 performance claims
  require G2.
- **G3 churn**: head eviction, generation-safe reclamation of strings/pairs/labels/postings,
  persistent identity lookup with collision checks, returning-series tests, repeated
  create/expire/return with stable memory. Required before any churn or bounded-memory claim.
- **G4 RF=2**: section 9 obligations implemented and tested (two distinct durable receipts per
  stream, sequenced application, retry ledger, read barrier, handoff integration).
- **G5 query**: presence-aware planning, exact matcher and time semantics, complete timed-result
  validation.

G1 items:

1. WAL contracts from `codex/cx-review-wal` as strict tests: header-read EIO is fatal;
   directory-entry EIO is fatal; zero padding of length 1-7 and longer reopens; fail-stop
   completes every current, queued and admission-blocked waiter with an error; initialization
   retry re-syncs the WAL parent.
2. Group-commit race: a frame appended during an in-flight sync is not acknowledged by it.
3. FaultFs: EIO/ENOSPC/short write/sync failure at every WAL, part, catalog and manifest call
   site produces no false success and leaves a recoverable store.
4. CrashFs: for small fixtures, every crash image at every step of
   write -> checkpoint -> merge -> reclaim recovers every acknowledged sample and series exactly
   (raw read-back compared with an independent oracle).
5. Checkpoint cut: a request with samples for two days and new series, crash around each step of
   the checkpoint, no acknowledged loss.
6. Conflicts: two writers, same `(series, ts)`, controlled interleavings; the winner is the
   higher WAL position after seal, merge, restart and replay.
7. SIGKILL loop against the real binary with an fsync'd client ledger (`research/durability-test.md`
   section 1): every acknowledged sample read back exactly via `/api/v1/export` after restart;
   the oracle is conflict-aware (A subset of R subset of S; for an overwritten timestamp, the last
   acknowledged value or a later unacknowledged one).

7a. The active WAL segment is never reclaimed (`active_segment_is_never_reclaimed`); requests
   larger than one frame are split (`large_request_is_split_into_frames`); the WAL recovery
   decision table (section 4.1), row by row.

7b. Encoding property tests (final-exponent rescaling, arbitrary float bits through pages,
   malformed pages never panic) and selector semantics against a brute-force oracle (absent vs
   empty labels, anchored regex).

G2 item:

8. Power-loss tests (LazyFS, dm-log-writes) on a Linux cloud VM.
