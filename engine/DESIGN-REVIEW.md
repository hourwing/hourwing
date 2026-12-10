# Design review record (DESIGN.md revision 1 -> revision 2)

Revision 1 is commit 829b570. Reviews:

- **SOL**: gpt-6.1-sol, `model_reasoning_effort=xhigh`, run from this worktree with
  `codex exec --skip-git-repo-check --sandbox read-only -m gpt-6.1-sol -c model_reasoning_effort=xhigh -C <worktree> -o design-sol.md "<prompt>"`
  (prompt: hard critique of durability, memory per series, compression, index at 100M and under
  churn, ingest throughput, where VM wins, phase 2 hooks, benchmark fairness). 19 findings.
- **GROK**: `cursor/grok-4.7@500k`, `model_reasoning_effort=medium`, same prompt.
- **ER**: independent evidence review against all spikes, branch `codex/cx-engine-review`,
  `docs/engine-review/README.md` (6 P1, 6 P2).

Both Codex runs were checked with `git status` afterwards; neither modified the worktree.
The raw review texts are kept outside the repository (they quote large parts of the VM
source); the findings below are paraphrased with their resolution. "Resolved" means the
revision-2 design changes the rule; it is not proven until the matching acceptance test in
DESIGN.md section 11 passes.

## Durability and recovery

| # | Source | Finding | Resolution |
|---|---|---|---|
| D1 | SOL P0-1, GROK 1, ER P1-3 | The seal lock covered `Samples` but not `SeriesDef`, catalog or postings, so a checkpoint could advance `replay_from_lsn` past a definition whose effects were not installed; parallel encoding could finish G+1 before G; a request with samples for two days could be half-installed and its WAL reclaimed. | **Resolved.** Every WAL append and the publication of its effects (head insert, pending catalog, staging) happen inside one shared generation gate; the sealer takes it exclusively and reads `cut = next_lsn`, so generation membership is exact. A checkpoint installs all generations up to G, all days, plus a catalog segment with every definition, in one manifest (DESIGN 5.1, 5.4). Checkpoints are strictly sequential. Test: DESIGN 11.5. |
| D2 | SOL P0-2, ER P1-4 | Stable sort and "newer part wins" do not implement WAL order: rows from different workers in one seal had no common order, and compaction can make the newest part contain the oldest conflicting sample. Retries are not harmless. | **Resolved.** Staging rows carry `(lsn_offset, ordinal)`; a seal sorts by `(sid, ts, lsn, ordinal)` and keeps the last. Across parts, conflicts resolve by generation, which is a total order consistent with WAL order (D1); merges only combine generation-adjacent parts within a day, so a merged part's generation range never interleaves with another part's (DESIGN 5.5). The retry statement is retracted; client retry semantics are documented (DESIGN 2). Test: DESIGN 11.6. Cost: staging rows grow from 24 to 32 bytes. |
| D3 | SOL P0-3, GROK 3, ER P1-2 | A corrupt last frame is not proof of an unacknowledged write; the length was outside the CRC; no segment identity, magic, version or zero-tail rule. | **Resolved** by adopting the `codex/cx-wal-fix` format and rules: 32-byte checksummed segment header, length with its own CRC32C, body CRC32C, contiguous segment and frame sequences, checksum failures fatal in every segment, repairs limited to a valid-prefix frame ending beyond EOF, verified zero suffix and interrupted creation (DESIGN 4.1). GROK's "one checksum per group" proposal is not needed: a group is acknowledged only after its sync returns, so a partially persisted group contains no acknowledged frame. |
| D4 | SOL P0-4, GROK 5 | Data files, manifests and directories were only "fsync'd" (weaker than the WAL's `F_FULLFSYNC`); the full dependency graph (file contents, new names, parent directories, manifest replacement) and the id reservation's durability were unspecified. | **Resolved.** All I/O goes through `hourwing-faultfs` whose `RealFs` uses `F_FULLFSYNC` for every file and directory barrier on macOS; checkpoints use its ordered `atomic_replace` / publish-then-reclaim protocols, which are tested against crash images (DESIGN 1, 5.4). Id reservation is no longer a separate durable object: ids are allocated under the WAL mutex together with their definition frame, and recovery derives `next_local` from the manifest and the replayed log (DESIGN 2). |
| D5 | SOL P1-6, ER P1-1 | Group commit needs a full state machine: LSN assignment and frame publication linearized, short writes, waiter races, poison wakes all waiters, cancellation, rotation; inline sealing while holding the seal lock deadlocks. The five WAL spike defects (header EIO treated as empty, directory-entry EIO ignored, short zero padding rejected, queued waiters stranded after fail-stop, init retry skipping the parent sync) must be explicit requirements. | **Resolved in the spec, to be proven by tests.** LSN is assigned under the buffer mutex; short writes are terminal; `durable_lsn` is published with release ordering through a watch channel that also carries the terminal error, so every current and future waiter observes it; admission credits are taken before the gate; no inline sealing (DESIGN 1, 4, 7). The five contracts are acceptance tests (DESIGN 11.1). |
| D6 | GROK 4 | `write` may succeed and a later sync may cover earlier bytes after an EIO. | **Resolved.** hourwing-faultfs latches the whole session on the first failed sync and rejects every later mutation and sync; the engine never publishes an LSN after a failure (DESIGN 1). |
| D7 | GROK 6 | Replay into staging followed by LWW merges can change a value already installed. | **Resolved** by D1/D2: installed parts contain only `lsn < C`; replay starts at `C` and produces newer generations, which correctly win. |
| D8 | GROK 5 | Segment directory entry durability before first frame. | **Resolved.** Segment created, header synced and directory synced before the segment receives a frame (DESIGN 4.1). |
| D9 | ER P1-3 | "Recovery time is bounded by 30 s of WAL" is unsupported. | **Retracted.** Replay length is bounded by checkpoint cadence only while checkpoints keep up; it is measured, not claimed. |
| D10 | durability-test memo | Power-loss tests. | **Deferred.** LazyFS and dm-log-writes are Linux-only; they run later on a Linux cloud VM. On macOS: SIGKILL loops, FaultFs and CrashFs (DESIGN 11). |

## Memory

| # | Source | Finding | Resolution |
|---|---|---|---|
| M1 | SOL P1-9, GROK, ER P2-8 | The 50-80 B/series budget assumed favourable sharing and is not RSS; unique values cost 35-60 B each; fixed buffers (about 208 MiB) dominate at 1M. | **Accepted.** Budget split into shared-label (~60-80 B) and unique-value (~100-140 B) cases; fixed budgets listed; RSS, anonymous memory and footprint are measured, not budgeted (DESIGN 3.2, 10). |
| M2 | SOL P1-10, ER P2-8 | Evicting records does not reclaim append-only arenas, so RSS follows retained identities under churn. | **Accepted as a phase 1 limitation.** Phase 1 keeps all series resident and says so; the generation-based compaction design is written down (DESIGN 3.3) and must land before the churn benchmark. |
| M3 | SOL P1-11 | The VM comparison mixed single-node and cluster TSID sizes and treated optional caches as resident. | **Corrected.** Single-node TSID 24 B, legacy wrapper 32 B, cache entry `L + 36`; caches are capped by `-memory.allowedPercent` and only measured RSS is compared (DESIGN 3.2). |
| M4 | GROK | Pending postings between index flushes cost memory. | **Removed.** Postings are resident native roaring, updated at series creation; there is no pending-postings buffer. Catalog segments hold labels only. |
| M5 | ER P2-8 | Reconcile with `codex/cx-seriesmem` measured 680-778 B/active at 10M. | **Noted.** That spike keeps 240 samples per series in memory; this head keeps none. The comparison is by measured RSS on the same workload. |

## Compression

| # | Source | Finding | Resolution |
|---|---|---|---|
| C1 | SOL P0-5, ER P2-9 | Decimal rescaling can change rounding; per-value checks at the original exponent are insufficient; `==` is not bit equality. | **Resolved in code.** `crates/hourwing-encoding/src/page.rs` verifies every mantissa at the final exponent with `to_bits()`; -0.0, NaN payloads, infinities and wide mantissas fall back to XOR; property tests over arbitrary bit patterns. |
| C2 | SOL P1-15, GROK, ER P2-9 | Dense codec parity does not give a disk win; the 81-byte VM header is serialized size and compresses; the cited codec report did not exist; byte-aligned XOR is not Gorilla. | **Accepted.** Claim replaced with `codex/cx-review-codec` numbers (1.642 vs 1.646 B/sample at matched fidelity); sparse pages are labelled a new experiment whose benefit is limited to short runs; the XOR is described as byte-aligned (DESIGN 5.2). Disk is compared on the whole data directory. |
| C3 | SOL P1-5 | A single stale marker forces a run into XOR. | **Open.** Splitting runs at special values is a later codec change; it does not affect avalanche data. |

## Index

| # | Source | Finding | Resolution |
|---|---|---|---|
| I1 | SOL P1-12, GROK, ER P2-10 | Unique-label postings are not 2 B/series; `(u64, u64)` hash runs are 16 B not 12. | **Resolved.** Hot postings are native resident roaring on dense `head_ref` (measured 13.3 B/series at 1M on the bench shape, `codex/cx-review-postings`); on-disk compact postings and the hash index are phase 3 work with explicit accounting. |
| I2 | SOL P1-13, P1-14, GROK | Presence applied last; retention GC unbounded; per-segment hash probes for new series become the churn bottleneck. | **Deferred with a design note.** Phase 1 has no on-disk lookup path (all series resident); the churn design specifies one hash-partitioned lookup run per probe (DESIGN 3.3). Presence-first planning is phase 3. |
| I3 | ER P2-10 | Empty and absent label semantics, anchored regex. | **Resolved** (DESIGN 2, 6). |

## Throughput

| # | Source | Finding | Resolution |
|---|---|---|---|
| T1 | SOL P1-16, GROK | Acked rate <= C x B / L. With 2000-sample requests and ~4.6 ms sync, concurrency 1 caps at about 0.43M samples/s. | **Accepted.** Concurrency sweep 8/16/32/64, equal for both systems, latency reported (DESIGN 10). |
| T2 | SOL P1-17, ER P2-11 | Unbounded snappy output, pipeline queues and request buffers. | **Resolved in spec.** Decoded size checked before allocation, one byte-admission semaphore, buffers released before the durability wait (DESIGN 4, 7). |
| T3 | GROK | WAL sample encoding of unsorted ids is ~20 B. | **Resolved.** Samples are sorted by series id before encoding (DESIGN 4). |
| T4 | GROK | The seal lock serializes ingest. | **Kept, with reasoning.** The shared side is one atomic per request (~2-5k requests/s), not per sample; the exclusive side is held only for buffer swaps. This is what makes the cut exact (D1). Measured contention will decide whether to replace it with per-shard epoch counters. |
| T5 | ER P2-7 | Group commit admission, max group bytes, fairness. | **Resolved in spec** (DESIGN 1, 7); tuning is measured. |

## Phase 2 hooks

| # | Source | Finding | Resolution |
|---|---|---|---|
| P1 | SOL P1-7, ER P1-5 | A node LSN plus stream and epoch is not a replicated log position; a request spans ~1583 of 4096 slots; one frame per slot costs ~18 B/sample. | **Resolved in spec.** Physical LSN and logical `(stream, epoch, stream_seq range, batch_id, payload CRC)` are separate; one request is one envelope with per-stream sub-records (DESIGN 9). Implemented in phase 2 with a format version bump. |
| P2 | SOL P1-8, ER P2-10 | Slot snapshots are not range copies of every file (`hashes.bin`, `terms.bin` are not id-ordered). | **Resolved.** Slot export is specified as a rebuild: page filtering by id range, catalog extraction, WAL suffix (DESIGN 9). |
| P3 | ER P1-6, GROK | Fenced handoff needs interrupted-intent recovery; id blocks through the quorum; fences under the WAL mutex. | **Deferred to phase 2**, following `spikes/replication/PROTOCOL.md` (repair before activation, supersession by a larger epoch). Engine provides the `Fence` frame and persisted per-stream minimum epoch serialized with appends. |

## Benchmark fairness

| # | Source | Finding | Resolution |
|---|---|---|---|
| B1 | SOL P1-19, GROK | Count every persistent byte; wait for real merge completion; graceful stop; separate RSS from file cache; check accepted samples; sink must beat both systems; equal concurrency; run long enough. | **Adopted** in DESIGN 10 and `bench/` (the harness records per-directory sizes, waits for VM merge metrics, verifies `series/count` and exported samples, records host swap). |
| B2 | SOL | Workload has 13 labels, not 12. | **Corrected** in DESIGN 10. |
| B3 | ER P2-12 | Shortened hashes are not reproducible identity. | **Corrected.** Full tarball and binary SHA-256 in DESIGN 10. |
| B4 | Orchestrator | Local Mac is near its memory limit. | Local runs capped at ~250k series, one system at a time; 1M+ comparisons on Linux cloud. |

## Where VM is expected to stay ahead (stated before measuring)

- Acknowledged throughput at low client concurrency (no sync wait).
- Warm ingest-identity hits (contiguous cache key compare vs our indirections).
- Dense long series on disk (header cost is ~0.01 B/sample at 8192 samples).
- Memory once its caches evict at very high cardinality, until our head eviction exists.

These are expectations, not results; every one is measured.

## Code review: WAL (gpt-6.1-sol xhigh, on commit 56497d3)

Command: `codex exec --skip-git-repo-check --sandbox read-only -m gpt-6.1-sol -c model_reasoning_effort=xhigh -C <worktree> "<review wal.rs and wal/tests.rs against DESIGN 1, 4.1, 11>"`.
`git status` after the run: clean. Every finding was accepted; each fix has a test.

| # | Finding | Fix | Test |
|---|---|---|---|
| W1 P1 | Recovery declared frames durable that a previous session wrote but whose sync failed (visible after a process restart, lost at power loss). | Open syncs every recovered segment and the WAL directory before publishing the initial `durable_lsn`. | `double_crash_recovered_frames_are_synced_before_use` |
| W2 P1 | Reclaiming several segments with one directory sync allows a crash image with a sequence gap that recovery refuses. | Delete oldest first, directory sync after each deletion. | `crash_images_never_lose_acknowledged_frames` now reclaims 2+ segments and checks every image |
| W3 P1 | `poison()` set the append-side failure before the durability-side failure, so the committer could publish after a failure was observable. | Failure is published to the durability state first; the committer checks it under the same lock before publishing. | (ordering argument; covered by fail-stop tests) |
| W4 P1 | Wait APIs returned success for already-covered LSNs after fail-stop. | Both check failure before coverage. | `poison_after_durable_still_fails_waiters` |
| W5 P2 | Recovery accepted tails outside the repair whitelist (nonzero short tails, a full header with a bad CRC deleted as "interrupted"); sealed padding vs newest padding handled inconsistently. | Partial prefixes/bodies must have a legal completion (length bounds, length-CRC prefix, expected LSN, known kind, partial body CRC), as in cx-wal-fix; a full bad header is corruption; newest-segment padding is truncated and synced, sealed padding left in place. | `torn_final_frame_is_truncated_but_corruption_is_fatal`, `contract_zero_padding_recovers` |
| W6 P2 | Short group writes were completed by `write_all_at`. | One `write_at`; a short count is terminal. | `short_group_write_is_terminal` |
| W7 P2 | Zero buffer budget deadlocks; body limit above the 16 MiB format limit; recovery used the configurable limit. | Config validated at open; recovery uses `MAX_FORMAT_BODY`. | `invalid_config_is_rejected` |
| W8 P2 | Segment sequence and LSN overflow. | Checked arithmetic; refuse exhausted counters. | (code) |
| T | Tests passed for the wrong reason (no actual reclamation, padding target sealed, fail-stop scheduling not established, crash oracle switching cuts). | Rewritten: reclamation asserted, newest vs sealed targets explicit, blocked appenders observed via `space_waiters()` before the failure, the crash oracle uses the one durable cut per step. | as above |

Remaining ambiguity (inherent to the format, as in cx-wal-fix): a newest-segment tail of 1-3
zero bytes followed by a nonzero byte is a legal torn length prefix and is truncated.

## Revision 2 review (gpt-6.1-sol xhigh, orchestrator-run, read-only; verdict "revise again")

Source: `research/design2-review.md` in the shared notes folder.

| # | Finding | Resolution in revision 3 |
|---|---|---|
| R2-1 P1 | Reclamation could unlink the active WAL segment while the committer still appends to it through the open handle: an acknowledged frame then lives only in an unlinked inode. | DESIGN 5.4 step 5 restricts reclamation to retired segments. The implementation already never deletes the current segment (`remove_segments_below` only considers segments followed by a newer one); the new test `active_segment_is_never_reclaimed` pins it. Snapshot/stream pins are a phase 2 addition to the same predicate. |
| R2-2 P1 | Tail repair cannot distinguish an unacknowledged torn append from damage to acknowledged tail bytes; 1-7 byte nonzero prefixes were unclassified. | Fault model stated explicitly (honest barriers, crash leaves a prefix of the last unsynced group); the limit is documented as a single-node limitation closed by RF=2 receipts; recovery decision table added (DESIGN 4.1) and implemented with partial-prefix/body validation, one test per row. |
| R2-3 P1 (phase 2) | Logical positions named but sequenced application, retry-ledger persistence and read publication unspecified; two replicas could apply conflicting batches in different orders. | Three engine obligations written into DESIGN 9 (apply in `stream_seq` order with `(stream_seq, ordinal)` as the conflict version; checkpointed ledger with a rejection horizon; receipt only after publication). Gate G4. |
| R2-4 P2 | 128 MiB decoded requests vs a 16 MiB frame limit; admission order inconsistent; no group bounds. | Decoded limit 64 MiB; requests split into frames of at most 400,000 samples (implemented, tested); credits reserved before reading the body and before decompression, released at response; WAL buffer bound; group policy stated (DESIGN 4, 4.1, 7). |
| R2-5 P2 | Section 11 is an outline, not a contract-complete gate; oracle must be conflict-aware. | Section 11 restructured into gates G1-G5; conflict-aware oracle defined; new items 7a/7b. Some listed cases (cancellation races, reader pins during installation) remain to be written as tests. |
| R2-6 P2 | Benchmark prerequisites contradictory ("before any performance number" vs power-loss later). | Gates G1 (plumbing) vs G2 (Linux, required for phase 1 claims) separated. |
| R2-7 P3 | "13 labels" with a 15-label enumeration; "exact hybrid" wording. | Corrected to 15 labels; codec numbers restated with fidelity labels. |

Items the review confirmed: the generation gate survives the concurrent new-series/two-day
interleaving; cutting at `next_lsn` rather than `durable_lsn` is sound because the checkpoint
waits for WAL durability up to the cut before publishing (implemented: `checkpoint` calls
`wait_durable(cut - 1)`); recovered generations are numbered above every installed range
(`next_gen` from the manifest); reads take one view of disk parts, sealed parts and staging under
the shared gate (`Store::export`).

## Code review: store, head, parts, catalog, manifest (gpt-6.1-sol xhigh, on commit 56251cb)

Read-only run from this worktree; `git status` afterwards clean. The review confirmed the gated
seal cut, replayed-staging placement, counter persistence, durable orphan cleanup before
sequence reuse, adjacent merge selection and reads through unlinked `Arc<Part>` handles.

| # | Finding | Fix | Test |
|---|---|---|---|
| S1 P1 | `open` never took the exclusive lock; a second opener could delete a running checkpoint's unpublished outputs as orphans. | `Fs::lock_exclusive` added to the vendored faultfs (flock on `RealFs`, no-op on simulators); taken before inventory, held for the session. | `second_opener_is_refused` |
| S2 P2 | Recovery materialized the whole WAL suffix as 32-byte rows before starting: OOM loop risk. | Replay cuts a generation whenever replayed rows reach `seal_rows` (cut at the next frame) and checkpoints at the end of open. | `long_replay_is_bounded_and_installed` |
| S3 P2 | A new pair was findable before it was listed under its name, so a regex selector could miss another writer's acknowledged series. | `name_values` updated before the pair is inserted into the interning index. (Also: postings before the series hash entry, fixed earlier.) | covered by selector property test; ordering argument |
| S4 P2 | Export captured staging shards one by one under the shared gate: a mix of old and new WAL effects. | Export takes the gate exclusively while selecting and capturing all sources, so it sees exactly a WAL prefix. | (ordering argument) |
| S5 P2 | Merge (and a checkpoint queued behind a failed one) could publish and delete files after fail-stop. | Both check the failure state after taking `ckpt_lock` and publish their own failure before releasing it. | `no_merge_or_checkpoint_after_fail_stop` |
| S6 P2 | Merge collects a whole series run per input; export accumulates up to 4096 series of samples: no sample-memory bound. | **Deferred** (phase 3 streaming reads). Bounded in phase 1 by one day of one series per merge input and by the export's caller; documented here as a known limit. | - |
| S7 P2 | `ByteArena::get` was a safe API that could build an out-of-bounds slice from a forged reference. | Now `pub(crate) unsafe fn` with a documented publication contract; the module is crate-private; callers carry SAFETY comments. | - |
| S8 P2 | Zero `seal_rows`/`checkpoint_bytes` deadlock admission. | Rejected at open. | - |
| S9 P2 | Crash oracle skipped the boundary right after each ack (count vs index off by one). | `c <= k + 1`; final ack coverage asserted. | `crash_images_never_lose_acknowledged_samples` |
| S10 | Most valuable missing test: controlled two-writer/sealer schedule with an independent LSN oracle. | Added with a test-only hook after the WAL append. Mutation (reverse LSN tiebreak in seal) makes it fail. | `paused_lower_lsn_writer_does_not_win` |

## Code review: remote write and read path (gpt-6.1-sol xhigh, on commit 64f16f6)

| # | Finding | Fix |
|---|---|---|
| H1 P1 | Exemplars were skipped and the request acknowledged. | Counted by the parser; any exemplar rejects the request with 400 (DESIGN 4). Test `rejects_unsupported_content`. |
| H2 P1 | Remote write 2.0 decoded as an empty v1 batch and got 204. | 415 on the v2 content type; v2 top-level fields (4, 5) are a parse error. |
| H3 P1 | Two-stage credit acquisition could deadlock (all permits held by stage 1). | One atomic reservation per request covering compressed + decoded + materialized bytes; decoded size must fit it (else 413). |
| H4 P1 | 30M empty `Sample{}` messages compress tiny but materialize gigabytes. | At most 2^20 samples per request and 512 labels per series, enforced while parsing. |
| H5 P1 | Reads bypass admission and build unbounded responses. | **Deferred to phase 3** (streaming export with read admission). Phase 1 read API is for verification only; documented. |
| H6 P1 | Slow bodies hold every write slot. | 60 s body deadline, 30 s header read timeout, 4096-connection cap. |
| H7 P2 | Wrong wire types for known fields silently skipped; field 0 accepted. | Known fields with a wrong wire type and field number 0 are errors. |
| H8 P2 | Ten-byte varint overflow accepted. | Tenth byte > 1 rejected. |
| H9 P2 | Finished connection tasks retained forever in the JoinSet. | Reaped every accept. |
| H10 P2 | Export wrote `"+Inf"`/`"NaN"`, not VM's `"Infinity"`/`null`. | Matches VM's export format. |
| H11 P2 | Regex `.` did not match newlines. | `dot_matches_new_line(true)`, still fully anchored. |
| H12 P2 | Go-style string escapes in selectors rejected. | `\xHH`, `\uHHHH`, `\UHHHHHHHH`, octal and control escapes. |
| H13 P2 | RFC3339 times rejected; huge times saturate. | **Deferred** (phase 3 query API). |
| H14 P2 | Non-UTF-8 label bytes collapse in JSON. | Label names and values must be valid UTF-8 at ingest (400 otherwise), like Prometheus; DESIGN 2 updated. |
