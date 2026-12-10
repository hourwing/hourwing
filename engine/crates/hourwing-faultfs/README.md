# hourwing-faultfs

An Apache-2.0 Rust filesystem boundary for the first engine commit. Production
code uses `RealFs`; identical component code can run against `FaultFs<RealFs>`,
`CrashFs`, or `FaultFs<CrashFs>`. The library depends only on `libc`;
`serde_json` is a development dependency for examples and evidence.

This spike implements the boundary and small recovery fixtures. It does not
replace the WAL, parts, index, manifest parser, metadata log, or replication
protocol. It makes no VictoriaMetrics comparison, cardinality-scale claim,
replica-availability claim, or production p99 claim.

## API and durability

`Fs` owns namespace operations and an associated `File` type. `File` owns
positional I/O, append, truncation, allocation, synchronization and metadata.
Handles continue to identify the same inode after rename/unlink. Dropping a
handle does not synchronize it. `read_dir` eagerly returns `Result<Vec<_>>`:
every real iterator error and injected per-entry error aborts the scan. An I/O
failure must never be reinterpreted as an empty directory or malformed bytes.

| Boundary | RealFs behavior |
|---|---|
| `open(path, Open)` | Explicit read/write/append/create/create_new/truncate flags; regular files; rejects final symlinks |
| `read_at`, `write_at` | Unix positional I/O; may return short counts; `write_all_at` / `read_exact_at` handle short progress and EINTR |
| `append` | Native O_APPEND; requires an append handle; one syscall per call, with possible short count |
| `write_at` on append handle | Rejected consistently, avoiding Linux's O_APPEND/pwrite interaction |
| `set_len`, `fallocate` | Not durability barriers; checked range arithmetic; Linux `posix_fallocate`; macOS F_PREALLOCATE/F_ALLOCATEALL and extension with set_len |
| `sync_data` | Linux fdatasync via Rust's File::sync_data; macOS F_FULLFSYNC |
| `sync_all`, `sync_dir` | Linux fsync; macOS F_FULLFSYNC, including directory descriptors; no weaker fallback |
| `rename`, `unlink`, `mkdir` | Namespace visibility changes; parent-directory durability is separate |
| `metadata`, `File::metadata` | Length, directory kind and inode identity; not a persistence receipt |

macOS allocation is from physical EOF and may reserve extra space rather than
precisely matching a Linux range reservation. Allocation success preserves
existing contents and never shrinks the logical file. The tests check logical
contents/length; exact physical extent reservation on sparse APFS files is not
validated. Filesystems that reject allocation or strong synchronization return
an error; there is no pretend-success or zero-fill fallback.

All clones and handles from one Fs session share a **fail-stop latch**. A sync
error, including failure to open a directory for its barrier, permanently rejects
that session's subsequent mutations and syncs with EIO. Reads remain available
for diagnosis. A session gate lets mutations overlap but excludes barriers from
mutations and other barriers. After a failed barrier returns, an older mutation
cannot still complete successfully. This is deliberately conservative and
serializes barriers across files in the session; evaluate the contention before
introducing independent per-file barrier scheduling.

Do not retry a failed sync into success, even on EINTR. Start a new recovery
session, validate stored data, and reestablish durability before accepting
writes or deleting anything. Creating a fresh RealFs is an explicit recovery
decision, not a retry technique. Do not create an independent RealFs for every
component if they must share a failure domain. A failed sync does not prove that
none of its bytes reached storage.

## Ordered protocols

The functions in `src/protocol.rs` return ordinary `io::Result`. Success is the
only completion receipt; propagate every error to the component's failure state.
The caller serializes publication and chooses unique adjacent temp names.

* `ensure_dir_durable`: mkdir (or validate an existing directory), then sync its
  parent **unconditionally**, including initialization retries. Its own parent
  must already be established durably; this is not recursive mkdir.
* `atomic_replace`: exclusively create adjacent temp → complete write → strongest
  file sync → rename → strongest directory sync. Errors leave temps/cache state
  for recovery. No automatic cleanup or sync retry masks the original error.
* `publish_manifest_and_delete`: sync every output and the directory containing
  its name → atomic manifest replacement → unlink old inputs → sync directory.
  Inputs, outputs, manifest and temp must be disjoint and in one directory.
* `stabilize_then_delete`: on recovery, sync the **observed** manifest and its
  directory before unlinking inputs, then sync the directory again. Visibility
  after a process restart is not evidence of power-loss durability.

Before either deletion helper, validate the manifest's checksum/format and every
referenced part/index segment, and derive the exact obsolete set from a complete
scan. Helpers cannot interpret engine-specific manifest bytes. WAL record CRCs,
committed boundaries, replica repair, exclusive-writer locking and recovery
policy remain the component's responsibility. A durable output must precede its
manifest; a durable manifest must precede input reclamation.

## Adoption

Add a path dependency on this package and parameterize storage components by
`F: Fs`; store files as `F::File`. The crate has an isolated empty workspace for
the spike; integrate it into the engine workspace when adopting it. All storage
access, including recovery reads and directory scans, must cross the boundary.
Direct std::fs, raw libc, mmap, background garbage collection and cached file
descriptors outside it evade injection.

```rust
use hourwing_faultfs::{Fs, RealFs, CrashFs, FaultFs, Rule, Op, PathMatch, Action};
use hourwing_faultfs::protocol::atomic_replace;
use std::{io, path::Path};

fn install_part<F: Fs>(fs: &F, temp: &Path, dest: &Path, bytes: &[u8]) -> io::Result<()> {
    atomic_replace(fs, temp, dest, bytes)
}

// Production: create one session, share clones across the store's components.
let real = RealFs::default();
// Component tests call the same install_part with an in-memory filesystem.
let simulated = CrashFs::new();
let injected = FaultFs::new(simulated.clone(), 20261107, vec![
    Rule::once(Op::SyncDir, PathMatch::Exact("/db".into()), Action::SyncFailure),
])?;
// Use real / injected only after establishing their storage directory durably.
// Return Ok(()) from the enclosing io::Result function.
```

For a WAL, acknowledge only after all covering segment syncs and new namespace
barriers succeed. The engine still needs durable acknowledgments on both default
replicas. This crate does not make a local sync a distributed acknowledgment.

Fault rules select an operation and an exact path, component-wise prefix, or any
path. `nth` is one-based among calls matching that rule's op/path; `one_in` adds a
seeded frequency selector. Every matching rule's counter advances, and the first
eligible rule wins. EIO/ENOSPC work at every boundary; special actions add short
reads/writes, torn writes, sync failure and delay. The fault log retains the last
injected events up to its documented bound. There is no success-producing bypass
action. Clones share counters, latch and seed; independent wrappers do not.

Use stable absolute paths. Rules use lexical normalization, reject `..`, and do
not resolve symlinks. Rename tests both source and destination labels. File-handle
rules keep the label used at open, even after rename/unlink; reopen to match the
new path label. A fixed seed is deterministic for a fixed call sequence; it does
not determine thread scheduling. No process-global injection state is used.

`TornWrite(n)` copies/persists the specified prefix and returns EIO. With CrashFs,
only that range is forced durable, preserving unrelated dirty bytes as dirty.
With RealFs, the default hook writes a prefix and strongly syncs the **whole
file**, which can also persist unrelated dirty contents. This is an error-path
fixture, not a real power cut or exact sector-tear emulation.

## CrashFs model and limits

CrashFs has separate live and durable inode trees, file bytes/lengths, pending
namespace changes, and dirty write/length events. File sync copies that inode's
contents and length to the durable tree and retires its dirty events. Directory
sync copies only that directory's entries and retires its namespace changes; it
does not sync file data or make an unsynced ancestor entry durable. New inodes
start empty in the durable tree; without a persisted name they are unreachable.

`start_recording(max_steps)` records a baseline and every subsequent successful
API call, including reads. `steps()` returns immutable snapshots. A failed
pre-call injection changes no modeled state; its prior recorded cut still
covers that state, and FaultFs records the injected error separately.

* `durable_image()` / `CrashFs::crash_image()` returns only the guaranteed floor.
  Dirty bytes, unsynced length changes and unsynced names never become part of
  that guarantee. Explicit torn-persistence injection is the sole exception.
* `Step::crash_images(limit)` enumerates every image in this **explicit bounded
  model** at that call boundary: every valid subset of pending namespace events,
  crossed with none/every prefix of each dirty write and optional length events.
  Events to the same inode are applied in program order; unrelated events can
  persist independently. Namespace preconditions prevent selecting a rename
  without its source creation. One rename's pending edits are atomic, while
  syncing one parent of a cross-directory rename can establish only that side.
* `namespace_images(limit)` holds data at the guaranteed floor while enumerating
  namespace subsets. It is useful for isolating publication ordering failures.
* `image.recover()` cold-starts another Fs from the chosen image.
  `process_restart()` instead retains live kernel-cache state in a fresh session;
  this distinction enables the reviewed double-crash witness.

```rust
use hourwing_faultfs::CrashFs;
let fs = CrashFs::new();
fs.start_recording(64)?;
// Run the actual component protocol using &fs, then test its recovery at each cut.
for step in fs.steps() {
    for image in step.crash_images(4096)? {
        let recovery_fs = image.recover();
        // component_recover(recovery_fs)?; check acknowledged data with an independent oracle
    }
}
// Return Ok(()) from the enclosing io::Result function.
```

The simulator's configured safety bounds are small by design: individual files
up to 64 KiB, live logical file bytes up to 1 MiB, up to 256 allocated inodes,
256 pending namespace events and 256 queued dirty events before further I/O is
rejected, and recording up to 128 cuts. Forced torn-range splitting can divide
older dirty extents. Enumeration permits up to 4096 images and conservatively
budgets 64 MiB of logical image storage per request. Exceeding a bound returns
E2BIG/EFBIG/ENOSPC; it never reports an incomplete campaign as exhaustive.
Snapshots share immutable buffers. Unreachable inodes are retained and count
toward these bounds; use a new fixture for independent sequences.

This is not a complete ext4, XFS, or APFS emulator. Prefix tears approximate one
form of partial persistence; arbitrary non-prefix sector subsets, controller
reordering within a write, stale-sector garbage, damaged directories, lost
successful flushes, medium corruption, permissions, timestamps, symlinks, hard
links, directory rename/removal, Unicode/case folding and mmap are not modeled.
Metadata/data persistence coupling in a particular filesystem can make some
enumerated images infeasible. Conversely, a real filesystem can exhibit images
outside this model. Passing every cut proves a property only for this model and
fixture, not arbitrary storage hardware or concurrent external writers.

The model follows a conservative **application protocol**, rather than relying
on stronger undocumented filesystem-specific ordering:

| Source | What it supports; implication here |
|---|---|
| [POSIX fsync](https://man7.org/linux/man-pages/man3/fsync.3p.html), [POSIX rename](https://man7.org/linux/man-pages/man3/rename.3p.html) | Reproduced POSIX specification text: synchronization and atomic namespace visibility are distinct obligations; don't infer a durable transaction from rename visibility. |
| [Linux fsync manual](https://man7.org/linux/man-pages/man2/fsync.2.html) | File synchronization does not necessarily persist the containing directory entry; explicitly sync the directory. fdatasync also covers metadata needed to retrieve data, such as size. |
| [ext4 journal documentation](https://www.kernel.org/doc/html/latest/filesystems/ext4/journal.html) | Default ordered mode journals metadata, not all file data; writeback and journal modes differ. Journaling alone is not an application transaction. No reliance on auto_da_alloc or implicit rename ordering. |
| [Linux XFS implementation, xfs_dir_fsync / xfs_file_fsync](https://raw.githubusercontent.com/torvalds/linux/master/fs/xfs/xfs_file.c) | Directory synchronization forces the inode's log; file synchronization waits for data and forces the relevant log/cache flush. Do not assume a neighboring file or directory sync substitutes for the required barrier. This is a moving source reference, not a kernel version tested here. |
| [Apple fsync](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html), [Apple fcntl](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fcntl.2.html) | Plain fsync can leave data in the drive cache; F_FULLFSYNC requests the additional device flush. Errors and unsupported operations fail closed. |
| [Apple APFS FAQ](https://developer.apple.com/library/archive/documentation/FileManagement/Conceptual/APFS_Guide/FAQ/FAQ.html) | Copy-on-write and metadata checksums protect filesystem structure; they do not specify this application's multi-file commit. The archived guide is not a current formal APFS persistence specification. Case-sensitive simulator paths also differ from common APFS volumes. |
| [ALICE](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai), [CrashMonkey / B3](https://www.usenix.org/conference/osdi18/presentation/mohan) | Motivate prefix exploration and explicit persistence assumptions. This crate does not implement their syscall/block tracing, real filesystem replay or complete research tools. |

## Reviewed failures and fixture

Read-only provenance and complete consulted review/wrapper text are in
`results/provenance.json`, produced by `python3 scripts/provenance.py`. To inspect
an original file, run `git show <commit>:<path>` from the repository root. Use
the file's path as recorded in that commit.

* WAL review: propagate header-read and per-entry EIO, handle short I/O, establish
  the WAL-parent barrier on initialization retry, and stop on sync failure.
* IndexDB review: recovery may observe a renamed but unsynced manifest after a
  process crash, delete old inputs, and then lose power with the old manifest
  durable but an input deletion persisted. The ordinary publication path in that
  reviewed source already had the correct barriers; the defect is in recovery.
* Membership review: its wrapper adds observational timers to real persistence;
  it found a protocol availability P1 and full-file persistence costs, rather
  than a reproduced missing local fsync. Keep that distinction: this crate
  cannot repair stranded membership handoffs or model Raft/network faults.

`examples/support/demo.rs` builds a minimal manifest/part fixture with the
IndexDB recovery ordering. It simulates process restart after manifest rename,
observes the new cache-visible manifest, and explores power loss around cleanup.
The broken version deliberately asserts that bad images exist; the corrected
version calls `stabilize_then_delete` and requires every image to recover the
referenced acknowledged payload. This reproduces the **ordering defect**;
it does not link or modify the reviewed IndexDB implementation. Each raw crash
report contains every checked image's files, cut, selection, operation, validity
and all failing witnesses. Repeated images/selections are counted separately.

Tests additionally compare generated write/append/truncate/allocation traces
against an independent durability oracle, check torn/short I/O, seeded rule
replay, all errno injection boundaries, initialization retry, failure latching,
concurrent session gating, cross-directory publication, and real/simulated API
round trips. They are bounded fixture tests, not a general recovery proof.

## Workspace commands

From `engine/`:

```sh
cargo test --offline --locked -p hourwing-faultfs
cargo run --offline --locked -p hourwing-faultfs --example measure -- crash
```

Set `HOURWING_FAULTFS_SCRATCH` to override the scratch directory for real-filesystem
tests and the measure example. The older `FAULTFS_SCRATCH` name is also accepted.

## Original spike reproduction and resource control

From the original spike worktree root, enter `crates/faultfs`. The local toolchain pin selects
the installed Rust version without changing the global toolchain. No reference
repository is built or modified. No staging, commit, service, message, cgroup
change, or persistence weakening is part of this spike.

```sh
cd crates/faultfs
python3 scripts/run.py --out results/fmt.json -- cargo fmt --all --check
python3 scripts/run.py --out results/build.json -- cargo build --release --locked -j 1 --examples
python3 scripts/run.py --out results/test.json -- cargo test --locked -j 1 -- --test-threads=1
python3 scripts/run.py --out results/clippy.json -- cargo clippy --locked --all-targets -j 1 -- -D warnings
python3 scripts/measure.py
python3 scripts/summarize.py
python3 scripts/provenance.py
```

The runner invokes the exact argv shown in each JSON, with `/usr/bin/time -l`
on macOS (`-v` on Linux). It confines Cargo home and target to this directory,
uses one build job and one test thread, samples each descendant's RSS, and kills
the command group if a sampled process crosses its guard below the requested
ceiling. Host observation must be permitted: it checks ps/CPU access before
launching. Raw JSON records stdout/stderr, exit status, source hashes, elapsed
time, sampled process peak RSS, time's peak RSS, and uptime/CPU count before and
after. Sampling cannot rule out spikes between polls.

Temporary compilation files and real filesystem fixtures use a unique directory
under `/private/tmp/cx-faultfs/` and are deleted at the end of each runner call;
Linux uses `/tmp/cx-faultfs/`. Cargo artifacts and downloaded registry entries are
ignored inside this task. Direct unwrapped tests/examples use `.scratch/` by
default. No large data is generated.

`scripts/measure.py` runs `target/release/examples/measure crash`, `overhead` and
`real`, each serially three times. The overhead lane uses a fixed order (plain,
empty wrapper, one matching non-firing rule), positional writes to one simulated
file and one simulated sync per batch. The real lane measures adjacent temp
creation/write → strong file sync → rename → strong directory sync, excluding
directory setup and cleanup. Per-run operation counts and sizes are in the raw
payloads. It measures a mean, not a p99. The crash lane is correctness work, not
a performance benchmark.

## Results

<!-- RESULTS_START -->
Generated by `python3 scripts/summarize.py`; all commands run from `crates/faultfs`.

Median [min, max] across three serial runs; load triples are 1/5/15 minutes.

| Observation | Median [min, max] | Exact measured command (each repeated) | Before-load triples; hw.ncpu |
|---|---:|---|---|
| Broken recovery: invalid images | 2 [2, 2] | `target/release/examples/measure crash` | 6.48 8.10 9.50; 6.48 8.10 9.50; 6.48 8.10 9.50; CPUs 14, 14, 14 |
| Broken recovery: total images | 16 [16, 16] | `target/release/examples/measure crash` | 6.48 8.10 9.50; 6.48 8.10 9.50; 6.48 8.10 9.50; CPUs 14, 14, 14 |
| Fixed recovery: invalid images | 0 [0, 0] | `target/release/examples/measure crash` | 6.48 8.10 9.50; 6.48 8.10 9.50; 6.48 8.10 9.50; CPUs 14, 14, 14 |
| Fixed recovery: total images | 19 [19, 19] | `target/release/examples/measure crash` | 6.48 8.10 9.50; 6.48 8.10 9.50; 6.48 8.10 9.50; CPUs 14, 14, 14 |
| CrashFs ns/write | 61.798 [58.929, 61.933] | `target/release/examples/measure overhead` | 6.48 8.10 9.50; 7.08 8.20 9.53; 7.08 8.20 9.53; CPUs 14, 14, 14 |
| FaultFs, no rules: ns/write | 104.027 [95.496, 106.969] | `target/release/examples/measure overhead` | 6.48 8.10 9.50; 7.08 8.20 9.53; 7.08 8.20 9.53; CPUs 14, 14, 14 |
| FaultFs, one matching rule: ns/write | 99.329 [94.992, 109.969] | `target/release/examples/measure overhead` | 6.48 8.10 9.50; 7.08 8.20 9.53; 7.08 8.20 9.53; CPUs 14, 14, 14 |
| RealFs strong replacement: mean ms/op | 10.078 [9.389, 11.586] | `target/release/examples/measure real` | 7.08 8.20 9.53; 7.08 8.20 9.53; 7.08 8.20 9.53; CPUs 14, 14, 14 |

<!-- RESULTS_END -->

Final validation: `cargo build --release --locked -j 1 --examples`,
`cargo test --locked -j 1 -- --test-threads=1` and
`cargo clippy --locked --all-targets -j 1 -- -D warnings` all pass through the
runner above; the test command reports 31 passing tests. Exact outputs, source
hashes, load and RSS are in `results/{build,test,clippy}.json`.

The shared Mac's load is reported beside each run in the table and raw JSON.
Fixed-order timing, tiny cached inputs, simulated allocation/locking and host
contention can distort differences. Wrapper timings include CrashFs work and
batch synchronization; they do not isolate RealFs overhead or predict engine
throughput. A successful F_FULLFSYNC call and readback are not physical
power-loss evidence. Linux compilation, ext4/XFS mounts, actual power cuts,
multi-process recovery, two-replica operation and scale measurements were not
performed here. Run the same checks on Linux before integration, then test the
actual components on their target filesystems with an independent durable
acknowledgment oracle.

Confidence is high for the bounded recovery counterexample, corrected ordering,
and exercised API/failure contracts. Confidence is limited for timing portability
and for behavior outside the documented model. Use the ordered helpers from the
first engine commit, preserve fail-stop behavior, and run every component's own
recovery against all returned images rather than treating this fixture as an
engine durability certification.

`results/diagnostic-error-kind.json` retains the early macOS raw-EIO category
assertion failure; `results/diagnostic-clippy.json` retains a Boolean-expression
lint fixed before final validation. Initial successful check artifacts are
distinct from final checks and excluded from timing summaries.

## Files

`FILES.txt` lists delivered files, excluding ignored build/cache/scratch output.
The main groups are `src/{lib,real,fault,crash,protocol}.rs`,
`tests/{contracts,real}.rs`, `examples/{measure.rs,support/demo.rs}`,
`scripts/{run,measure,summarize,provenance}.py`, package/toolchain/lock/license
files, this README, and `results/` raw JSON, provenance and derived tables.
