# High cardinality under a memory budget

**The goal is steady memory use at a fixed active load.** When the number of active series and the request rate stay steady, adding historical identities should primarily consume disk space. A node's resident memory should settle after warm-up, even if labels keep changing. A larger budget should buy more cache hits and concurrency. A smaller one can mean more disk reads and longer waits. Hold the [current write contract](../configuration.md#5-durability--fail-closed-contract) fixed within each comparison. A single node syncs one local WAL. A cluster syncs both replicas. Both must preserve query completeness. Any future [choice of cluster replication factor](ingestion-and-durability.md#proposed-local-wal-policy) needs separate results.

Use three input patterns at the same active count and sample rate. Reuse the same identities, rotate in previously unseen ones, then bring expired identities back with late samples. The [144-round comparison](../evidence/2026-12-13-long-history.md) measured 161.65 MiB more median RSS with rotating IDs. Verify that background eviction releases memory without losing history, allocating duplicate identities or delaying other products. Test [placement changes](ingestion-and-durability.md#adaptive-placement) under the same workloads.

## Four design goals

Grow retained history on disk, size memory to the active working set, recycle local numbers and make query work depend primarily on the requested scope and time range. These are independent P0 goals. A smaller index at one population does not establish any long-run bound.

| Vary one input | Keep fixed | Check |
| --- | --- | --- |
| Number of retained identities and age of the oldest samples | Active series, ingest rate, label sizes and retention policy | Verify cold lookups, returning IDs, late writes and full history after two restarts. Report catalog and data bytes separately. |
| Write and query working set | Retained history, concurrency and node budget | Track steady and peak RSS, pinned generations, cache misses, recovery, compaction and repair backlog. Count recently read cold pages as active work. |
| Number of index generations | A deliberately tiny local number space | Force the same number to denote different series across generations. Check old readers, aliases, retries, recovery and tenant isolation against a full-identity oracle. |
| History outside the requested window, then window width | Scope, expressions, step, matching density and concurrency | Compare candidate IDs examined, pages touched, bytes decoded, CPU and p99. For the first comparison, also keep matching samples and results identical. |

### Separating activity from history

A workload with 4,096 IDs in each write round can still have millions of active IDs. Admission counts a storage identity until two hours after its latest sample, rounded up to a minute. Writing fresh IDs with recent timestamps keeps them all active. For a fixed active population, write a recurring cohort at recent timestamps and add distinct IDs outside the active window. Run a third control with the same timestamps and reused IDs.

The [primary activity index](../../engine/crates/hourwing-cluster/src/runtime/product/cardinality/blocks.rs) splits the durable ID into a block key and a six-bit position. A block belongs to one tablet and never crosses a slot boundary. IDs sharing a scope and deadline occupy bits in one mask. A minute schedules a block once, even across scopes. Refreshing one ID removes only its previous bit. Expiration visits due blocks and subtracts the population of each due mask from its own scope. A handoff releases the entire tablet. These groups are volatile and independent of label generations.

This preserves exact quota checks and replay for old identities that become active again. The number of blocks follows the occupied regions of the active ID space. Scattered IDs, many scopes or different deadlines share less space. A block has at most 64 masks. Empty blocks are removed. The implementation does not allocate a vector up to the highest ID ever issued.

[Maintenance](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs) limits the online paging allowance to the smaller of the configured label budget and `max(16 MiB, 128 × local active series)` in bytes. This changes the cut points for writable directory and allocator tails and the heap allowance for packed time bounds. Admission limits, recovery, reader protection and the exact two-hour activity window stay unchanged.

The single node supplies its exact active count. A cluster node counts only primaries for admission, so the [replica working set](../../engine/crates/hourwing-tablet-store/src/store_pool/online/activity.rs) also samples IDs in the committed checkpoint prefix of **both** roles. This happens off the pool lock. Each node has nine HyperLogLog slices of 1,024 one-byte registers. Hashing a tablet and series ID updates one register in the sample's 15-minute slice. Merging registers by maximum counts a repeated identity once across slices. Backfills at least two hours old cannot enlarge the sketch. Future times are clamped to the current slice for scheduling.

Use the larger of the exact primary count and this estimate on the next visit. A partial slice can retain observations for up to 15 extra minutes. Restarts and incoming replicas can underestimate the local working set until writes resume. Departed tablets age out. These errors can move a scratch cut earlier or later. They cannot grant a write, change a read result, or advance a checkpoint or replica watermark.

After a large checkpoint, staging can look empty just as another batch begins. For a cut of at least `clamp(target bytes / 8192, 32768, 262144)` sample rows, the next visit aims for 750 ms between starts with at least 250 ms of rest. A smaller completed cut restores the ordinary cadence. A failed nonblocking lock attempt or a concurrent maintenance pass can leave both the checkpoint and the backlog sample empty while staging grows. In that case retry after a full 250 ms rest, consuming the hint once. A deliberate deferral does not extend it. Checkpoint row limits and WAL sync priority remain in force.

The [maintenance loop](../../engine/crates/hourwing-cluster/src/product.rs) checks for page pressure more often as the mapped files grow. Divide 80 ms by the ratio of mapped bytes to the configured label budget, rounded up and clamped to 1 through 8. The loop checks every 10 to 80 ms when otherwise idle. An elapsed checkpoint can absorb a wait. A sweep still requires touched bytes above one quarter of that budget. Reader protection, the work limit per sweep and checkpoint scheduling are unchanged. This check runs in both deployment modes and does not require a local activity estimate.

The [single-node comparison](../evidence/2026-12-15-history-memory.md) shows why the sampling point matters. Report memory immediately after writing and after a pause. Account for cold pages touched by identity checks and merging even when the heap counters are stable.

### Keeping cold pages out of the write path

Releasing a mapping after a scan is too late to prevent a spike during the scan. The [identity index](../../engine/crates/hourwing-tablet-contract/src/series/pages/window.rs) can read immutable scratch ranges directly. Each sorted input uses a window of at most 64 KiB. A record crossing a refill boundary is read again from its first byte. The builder reuses another 64 KiB for copying old labels and dense columns. Fingerprint probes read the two offsets together and scan collisions in 512-byte windows. A matching fingerprint still requires an exact scope and label comparison.

Catalog publication checks recently changed IDs across many slots. Consecutive IDs in that batch can be far apart in an old file. Point lookups copy just the 32-byte slot record. Ordered scans can still read an entire column through the mapped view. Each immutable sparse run holds the last ID and end position per occupied slot. This rules out many appends that fall inside the range of the run but beyond that slot's last ID. Holes and late IDs inside the range still use an exact search.

The [file layer](../../engine/crates/hourwing-faultfs/src/pages.rs) shares a bounded number of private descriptors between readers. A failed or short read replaces the entire requested range from the original immutable mapping. Old snapshots retain the same file. No durable bytes, visibility checks or WAL acknowledgements change. This bounds scan buffers. Resident file pages, running merges, the writable suffix, hot label bytes, the file cache and the allocator need separate measurements.

The [continuous write comparison](../evidence/2026-12-15-write-residency.md) samples process RSS throughout backfill with 2,048 recurring series. It includes separate controls for repeated IDs and growth of the active set. Compare the last blocks of each trace with earlier ones to see whether a growing history still raises the cost of a fixed workload.

The [replicated backfill comparison](../evidence/2026-12-16-replica-memory.md) reports both deployments at the same active count. It also follows a busy replica for 1,536 rounds and measures staging when a nonblocking maintenance visit misses its lock. Check the logical scratch writes alongside process memory.

### What transfers from GreptimeDB

[GreptimeDB's bulk memtable](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/mito2/src/memtable/bulk.rs#L191-L212) charges small fragments and merged parts in batches. Its [flat merge](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/mito2/src/read/flat_merge.rs#L831-L844) orders multiple series while preserving the information needed for deduplication. Hourwing can apply the same grouping principle to repeated activity state without replacing its on-disk layout.

Their [Flat comparison](https://greptime.com/blogs/2025-12-22-flat-format) reported a 4.2× write speedup at two million series with six workers and 3,000 rows per request. With the same client settings at 4,000 series, throughput fell. The two-million-series query ratios ranged from 0.9× to 10.1×. Test both stable and rotating cohorts. Those results compare two GreptimeDB paths and say little about resident bytes per historical Hourwing identity.

For selective labels, compare the cost of exact postings with a block-level absence filter followed by a full equality check. [GreptimeDB's index guidance](https://docs.greptime.com/user-guide/deployments-administration/performance-tuning/design-table/) distinguishes rare exact IDs from text search. Start with time and scope pruning. A positive filter cannot establish equality. Preserve missing-label and regex semantics when a predicate cannot be reduced to membership. Keep the exact identity, duplicate and visibility rules for Prometheus. Append-only storage would require a domain that accepts repeated events.

Introducing [Arrow batches](https://arrow.apache.org/docs/format/Columnar.html) would be a separate execution experiment. It would leave the lifetimes of the catalog, active sets and retained pages to the engine.

### Reusing local numbers

**Durable identity.** A primary allocates a [durable SeriesId](../../engine/crates/hourwing-tablet-contract/src/series.rs) using a 16-bit slot field and a 48-bit local field. Recovery and promotion retain the high-water mark under [D2 and D4](cluster-architecture-decisions.md). A late sample still resolves through scoped canonical labels. WAL records, retained parts and replica messages keep their existing identity format.

**In-memory reuse today.** Each generation of the tablet's [label index](../../engine/crates/hourwing-tablet-contract/src/label_index.rs) holds at most 65,536 entries. In both deployment modes the worker divides the paging allowance across local tablets and allows 128 bytes per row for each of two generations, one writable and one awaiting publication. This estimate only schedules rollover. The cache continues to charge measured allocations. Round down to a power of two between 8,192 and 65,536 rows. A lower target takes effect on the next insertion, even when the generation already exceeds it. An active reader can defer this adjustment. This keeps each bitmap within one Roaring container and every [short posting](../evidence/2026-12-15-label-churn.md) within a 16-bit span. Each generation owns its scoped dictionaries, postings and immutable assignments from local ordinals to durable IDs. An insertion can be a duplicate from a staged branch. The count can exceed the number of committed identities.

1. A read lock covers the resident generations, the immutable page list and the queue snapshot. Release the lock before accessing file contents. Concurrent inserts can queue scoped labels and durable IDs. Draining assigns ordinals under the write lock, including when a batch crosses a generation boundary.
2. Evaluate each generation independently. Translate local ordinals before combining candidates, sorting and removing duplicate IDs. The caller checks the ID, labels and visibility in its own directory snapshot. An unusable branch requires a complete fallback. An old snapshot never needs a bare ordinal.
3. Under a shared budget, charge the mappings, dictionaries, queued payloads and generation array, including temporary growth. Pressure can compact a sealed dictionary under the write lock without changing any ordinal assignment. Admission failure retires the tablet's entire eager index. The directory and time indexes remain complete.
4. Rebuild the volatile mapping from definitions on recovery. The [local checks](../evidence/2026-12-15-index-generations.md) exercise different replay orders and generation sizes. The metric `hourwing_label_index_postings` counts physical lists across generations. A recurring label can own several lists.

### Retiring a sealed label generation

The [maintenance worker](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs) can replace up to eight sealed generations per turn, with at most 65,536 rows in total. It pins the oldest eligible source on each visited tablet, then releases the pool lock. After publishing a page it puts the next generation from that tablet at the back of the queue. If a source would exceed the remaining row budget, the turn stops. This avoids processing a smaller generation ahead of a waiting full one. The [page builder](../../engine/crates/hourwing-tablet-contract/src/label_index/pages.rs) writes the ordinal-to-ID mapping and every scoped column to an unnamed scratch file. Each sorted value hash points to a contiguous range of 16-bit ordinals. Repeated fingerprints retain all matching ranges. No generation is omitted on the basis of age. A series created years ago can still receive samples today.

Publication replaces only the pinned source, under the same lock that publishes new generations. A competing builder with a stale source loses the race. Readers can finish on their original page lists. Their pins keep the mappings and charges alive. Failed scratch allocation or writeback leaves the source searchable. The worker backs off independently of durable writes. Recovery rebuilds the acceleration data from definitions. Scratch files are never named in the manifest or replayed from the WAL.

For each disjunction branch, a page lookup uses the shortest available positive equality as a candidate superset. A bounded Bloom filter can prove absence before a page fault. A positive hit still requires the directory's full identity and visibility checks. A branch with only a pattern or an exclusion can force the complete time or directory path. An oversized total discards every candidate collected so far.

The shared label budget covers the source, sorting workspace, overlapping page lists, column metadata and filters. Filter payload is capped at the smaller of 1 MiB and 1/32 of the shared allowance per tablet index. Later images can work without a filter. The existing scratch manager tracks mapped and touched bytes separately and can release clean pages after the last read pin. Compare [heap, RSS, file bytes and lookup cost](../evidence/2026-12-15-label-pages.md) separately.

**Remaining work.** The number of image descriptors and the number of probes for a selective lookup still grow with history. Bound both without repeatedly rewriting hot data. Pin a reader through part compaction, late writes and replica backfill, restart between publication steps and compare all samples with an independent ledger. Test long-run memory with a stable active set, including old IDs that remain hot.

Recycling the persisted 48-bit field would require a separate identity and format decision with independent review. It would have to disambiguate old WAL frames, replicas, retained parts, backups and in-flight messages across recovery. A quiet or expired series alone provides no such proof.

### Query work within a time range

Derive the input windows from PromQL selectors, lookback, range vectors, offsets, subqueries and `@` timestamps. Preserve disjoint windows. Pin the authorized scope, read watermark and relevant part generations. Include committed staging rows, late writes and overlap at boundaries. Combine time bounds with the most selective usable postings. A missing or stale index requires a complete fallback or an explicit error.

The [selected read path](../../engine/crates/hourwing-tablet-store/src/store_pool/selected_read.rs) estimates work from the pinned L0 scope sections, L1 bounds and staging rows. The [directory](../../engine/crates/hourwing-tablet-contract/src/series.rs) admits at least 128 candidate IDs. Above that floor it switches to the time scan if the next expansion would bring the cumulative count above four times the estimated window work. This is a planning heuristic. It covers queued entries, copies of hot postings and cold fills. The cold path can also skip a full scan when window work is at most a quarter of the paged identity count.

An oversized posting discards any prefix. The time path merges visible rows and checks all matchers. Only an independently proven empty candidate set can skip the scan. A selective eager hit needs no time estimate. Missing part counts disable the size shortcut. Broad predicates can still build per-generation bitmaps, and overlapping parts can overestimate the time work. The [history comparison](../evidence/2026-12-15-index-generations.md) times planning separately from reading samples.

Compare the same five-minute dashboard at increasing retained histories, then increase only the window, matched series or output groups. Check every response against a full scan. Run warm and cold reads separately and report rejected or timed-out requests. Metadata scans without a time limit and broad regexes need their own budgets. A small output alone does not imply a small input.

## Divide the work

| Divide by | How it helps | What must survive the split |
| --- | --- | --- |
| Tablet | Spread ownership and write traffic across storage nodes. The current online expansion path copies whole replicas. | Move existing series as well as new writes. Verify coverage before handoff. A replica is a second copy, never a second contribution to a query. |
| Time | Read only the parts overlapping the requested interval and the operator's lookback. Merge them with visible staging rows. | Include late arrivals and resolve duplicates consistently across checkpoints, backfill and restart. |
| Access frequency | Spend the local budget on frequent lookups. Read missing entries from a slower, complete source. | A cache miss or eviction says nothing about whether a series exists. Old samples can be hot, and a recent series can be cold. |
| Computation | For supported expressions, compute per-series rates at storage and merge grouped subtotals at the coordinator. | Preserve counter resets, timestamps and grouping. Use the complete evaluation path for unsupported expressions. Report an error if the complete answer exceeds a limit. |

Time-based pruning works with today's placement. Splitting ownership at a future timestamp is a separate [placement proposal](../../ROADMAP.md). It would need evidence that the cost of moving history warrants the extra routing and recovery rules.

## Size the workload

Record distinct retained identities, active identities, samples per second and series matched per query separately. Also record output groups, evaluation steps and concurrent panels. For example, a five-second scrape of 1 million active series offers 200,000 samples/s whether there are 1 million or 100 million retained identities. If **all 100 million** are active, the same interval offers 20 million samples/s and requires 40 million replica sample writes/s at RF=2, before repair. Caching cannot supply missing disk, CPU or network capacity.

Size each process from [visible host or container memory](../configuration.md#process-memory-targets). On shared hosts, divide the budget among processes and leave room for the OS, WAL, staging, queries, maintenance and recovery. Measure actual RSS and queue growth. Under overload, bound waiting and return an explicit error when work cannot finish. Never acknowledge before both replicas have synced or silently omit a cold range.

## Current boundary and next change

The engine budgets label postings, part pages, retained query buffers and foreground concurrency. The series directory and primary reverse map use read-only temporary files with writable tails. Working memory still includes hot entries, active tracking, staging, page faults, scratch allocations and old snapshots. The process target does not cap RSS.

In the [local churn probe](../evidence/2026-12-12-memory-tiers.md), 180,000 series stayed active while the logical directory grew from 220,000 to 420,000 entries. One process peaked at 340.8 MiB with a 256 MiB target. The peak includes a raw export and staging. This short run cannot attribute the excess to a single structure. The 90% recent and 10% historical mix is one test case, never a sizing assumption.

### Temporary pages in the product engine

Each replica packs ID rows, sparse IDs, the label arena and sorted fingerprint buckets. A primary also packs its reverse lookup. A fingerprint narrows the candidates. Scope and the full label bytes decide equality. Updates to previously sealed rows use a sparse overlay. The old page remains readable while a new one is built. Installation checks that the captured base still belongs to the same directory or allocator.

The builder sorts the new entries and merges only the required suffix of earlier sorted files. Each index retains up to six runs. Disjoint sparse IDs can share the old runs even when the ranges overlap. A correction to a sealed row or a changed alias forces a full merge. The builder checks disk space before sorting and before each additional write window. The hot sort buffer is limited to 32 MiB. A larger hot table is scanned in fingerprint ranges. Equal-key runs can stream without a larger buffer. Background work pauses for 30 seconds after a build error.

An uninterrupted chain of short queries can keep the same generation pinned. Waiting for the last reader to finish can therefore leave a growing list of new definitions on the heap. A maintenance worker folds this list into a copy of the writable tail outside the pool lock, sharing the old immutable files. It checks the original generation before publishing and keeps pending writes behind the WAL barrier. The existing snapshot continues to resolve exactly the old definitions.

On restart the directory and primary reverse lookup can seal during replay. The builder checks progress after 32,768 definitions or 8 MiB of label input. WAL replay shares this allowance among tablets and can make a cut within a large record. A small edit that would rewrite a large cold prefix can wait for a larger cut. These limits schedule work. They do not bound the size of a decoded frame, retained snapshots or a fallback when scratch space is unavailable. The files are anonymous and disposable. WAL, manifests and recovery rules continue to determine identity and durability.

### Three clocks to measure

| Clock | What changes memory use | How to distinguish it from retained history |
| --- | --- | --- |
| Sample timestamps | A primary tracks active IDs until two hours after the latest sample, rounded up to the next minute. A mostly empty old minute can still have live IDs. | Preserve those IDs while shrinking the old bucket in stages. Inject late samples and observe a real wall-clock expiry. |
| Retry window | Successful writes keep receipts to recognize repeated requests. The ledger may grow for an entire retry window at a constant request rate. | Compare populations with identical batch counts. Track receipt count and charge through multiple expiry cycles, including idle tablets. |
| Checkpoint and memory reclamation | Staging, old read pins, replacement pages and freed allocator buffers can coexist. | Compare the same phase across rounds. Track live buffers, mapped bytes, the header gauge and process RSS independently. Report recovery and export peaks separately. |

### Page residency and time indexes

The cold directory and the primary lookup both have paged representations. A bounded filter can reject absent fingerprints before faulting in sorted buckets. Positive matches still check the complete identity. Sparse rows avoid allocating an array through the highest series ID. Hot suffixes, dirty definitions and old generations pinned by active readers can all be present at the same time.

Each immutable part stores per-series time bounds in packed blocks. Old blocks can move to scratch files. A reader pins the backing it observed and can finish even if maintenance changes the next reader's backing. The last reader can release the clean mapping. Scratch files can be rebuilt from durable data. A scratch write failure leaves the old data readable and increments a failure counter.

The in-memory catalog verifies the full ordered sequence of IDs before sharing the time index as a membership set. On disk the bitmap and bounds remain separate for validation. A writer that mutates a shared set materializes a private Roaring tree. Point lookups check each block’s ID range, and a selected read reuses one view. Holes within a block can still require a cold lookup. The compaction planner first uses the largest input and the sum of input cardinalities as lower and upper bounds for a union. It reads the exact IDs when those bounds leave the decision open.

The label index maps insertion ordinals back to IDs in blocks of 512. A four-byte entry has 12 bits for the slot and 20 for the local number. When either field cannot fit, the current block widens to full 64-bit IDs. Cache admission accounts for both allocations during the copy. Index eviction leaves the durable identity untouched.

The [memory metrics](../configuration.md#process-memory-targets) separate payloads from time-index headers, which remain resident after the payload is paged. The sum of file lengths can grow while RAM use stays within budget. Block descriptors, per-part metadata and long-lived snapshots can still raise the floor. A large cumulative count of released bytes can include repeated releases of the same file. Check the [paired churn results](../../bench/product-path/churn.md#fixed-cold-ids) for a widening gap in the rolling medians even when the tail stays inside the acceptance band.

### Remaining work

Measure both identity directions, part metadata and reader pins under sustained churn. Repeat the [small-file and memory tests](../evidence/2026-12-13-maintenance.md) across several expiry intervals, including sparse negative lookups and rewrites near the union limit. Keep the following invariants.

1. Look up the scoped canonical labels on disk after a hot miss. Compare full labels even when hashes match. Concurrent cold writes for the same identity must resolve to one ID.
2. Resolve an ID back to its labels at the reader's snapshot. Keep pages needed by readers and replicas available across checkpoint publication, compaction and handoff. Budget the memory held by pins and outstanding loads.
3. Preserve the ID allocator and replay rules across restart and backfill. A returning series with retained history must reuse its identity. Eviction only releases memory. Deleting expired definitions needs a separate proof that no live reader, retained sample or recovery path still depends on them.

## How to verify progress

- Hold the active set, scrape rate and query mix constant. Compare fixed IDs with rotating IDs across several activity and retention windows. Vary the historical share, cache budget and working set. Include scans, late writes, repeated cold lookups and a hot dashboard during backfill.
- Track peak and steady RSS per process, RSS trend after warm-up, pending and pinned bytes, disk reads, cache hits, staging and WAL backlog. Compare like phases and report export and recovery peaks separately. A flat cache counter alone cannot establish a plateau.
- Count offered and acknowledged samples, rejections, missed five-second deadlines, and read and write p99 including queueing. Check raw identities, timestamps and values against an external acknowledgement ledger before and after restart and expansion. Inspect both replica watermarks. Count a wrong answer, missing point or unexpected rejection as a failed run.
- Repeat at increasing active counts. [M1-G7 and M1-G8](../../ROADMAP.md) require independent hosts. Keep the 30M and 100M investigations distinct from the 10M milestone and from experiments with many historical IDs.
