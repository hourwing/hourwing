# High cardinality under a memory budget

**The goal is steady memory use at a fixed active load.** When the number of active series and the request rate stay steady, adding historical identities should primarily consume disk space. A node's resident memory should settle after warm-up, even if labels keep changing. A larger budget should buy more cache hits and concurrency. A smaller one can mean more disk reads and longer waits. Every configuration keeps the same RF=2 acknowledgement and read completeness rules.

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
