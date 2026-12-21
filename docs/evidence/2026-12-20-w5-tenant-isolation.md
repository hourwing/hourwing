# W5 Multi-Tenant, Cross-Product Isolation & Storage Weighted Scheduler Evidence (2026-12-20)

> **2026-12-21 update — W5 open.** The experimental maintenance-aware admission build passed 4/4 single-host isolation cells and reserved lanes with the switch enabled (§8). The same build passed 1/4 and reserved lanes with it disabled. B write p99 rose in both write workloads. The separate 2M deadline failed in both modes. The default path remains unqualified. See §§4, 6 and 7 for earlier failures. Independent review and formal multi-host testing remain outstanding.

- **Plan scope**: `W5` — tenant and product isolation under noisy-neighbor 10× writes or wide scans, plus storage-side weighted scheduling reserving dedicated capacity for heartbeats, replication, and WAL writes.
- **Design comparison**: [availability-and-workload-isolation.md#w5-storage-weighted-scheduler--multi-tenant-isolation-comparison-2026-12-20](../design-proposals/availability-and-workload-isolation.md#w5-storage-weighted-scheduler--multi-tenant-isolation-comparison-2026-12-20)
- **Environment**: Single host (Apple M4 Pro, 14 CPUs, 48 GiB RAM, macOS arm64, APFS loopback TCP, 3 product processes, 32 tablets, RF=2 dual-replica synchronous WAL `F_FULLFSYNC` before HTTP 204 ACK, `--memory-budget-mib 1024`, `--threads 4`).
- **Format & compatibility**: Zero disk, WAL, manifest, `SeriesId`, or peer RPC wire-protocol format changes; `#![forbid(unsafe_code)]`; 100% rolling-upgrade compatible.
- **Binaries measured**:
  - Baseline (`7120f02e`): `sha256: 966bbbc14425cb9bc9968da87d476c58bf8e8aefd0d13a145c828b9039b5653f`
  - W5 Candidate (`Cand3`): `sha256: 8e70681ffb4b32459d8ce4d18cc0987136dccd24efd812493a140c6d0c02f85f`

---

## 1. Architecture Changes Implemented

1. **Storage Dedicated Reserved Lanes & Weighted Fair Read Queue (`engine/crates/hourwing-cluster/src/runtime/product/scheduler.rs`, `product.rs`, `runtime/product.rs`, `partial_rate.rs`)**:
   - Moves storage RPC execution and periodic heartbeat/maintenance steps off the shared Tokio `spawn_blocking` pool into five dedicated bounded lanes: `Control` (2 reserved workers for heartbeats, presence, routing, status, governance), `Replication` (4 reserved workers for `REPLICATE`, `VERIFY`, `VERIFY_BATCH`), `WalDecode` (2 reserved workers feeding `PrimaryWrites`'s 4 WAL threads), `Read` (work-conserving per-`ScopeId` weighted fair queue with quiet-scope headroom and mClock-style proportional cooldown under active multi-scope contention, governing both remote peer RPCs and local tablet reads), and `Maintenance` (2 bounded low-weight workers for `BACKFILL`, `ENROLL`, and `OnlineMaintenance`).
   - Exposes low-cardinality `/metrics` gauges and counters (`hourwing_storage_scheduler_*`).
2. **Peer RPC Transport Isolation (`engine/crates/hourwing-cluster/src/peer_rpc.rs`)**:
   - Gives `REPLICATE` its own `replica_bytes` (`128 MiB`) budget and bypasses the shared `data` semaphore (holding only its dedicated `replicas` permit) so scans and backfills cannot starve RF=2 replication.
   - Admits `read_slots + read_waiters` at the transport layer so `StorageScheduler` fair-queues admitted reads by decoded `ScopeId` instead of blocking blindly FIFO before scope extraction.
   - Prioritizes small replies (`<= 64 KiB`, e.g., alerting query partials) ahead of multi-megabyte wide-scan replies in `Outbox` with bounded 4:1 anti-starvation.
3. **Scope-Fair Primary Write Queue (`engine/crates/hourwing-cluster/src/runtime/product/write.rs`)**:
   - Tracks per-`ScopeId` recent sample volume and virtual cost, unblocks disjoint-tablet cross-scope writes from single-scope head-of-line blocking, prioritizes quiet scopes ahead of dominant-writer backlogs (`write_fair_grants_total`), and applies bounded pre-claim coalescing (`60 ms`, single pacer) exclusively to dominant writers (`>= 4×` the quietest actively writing scope and `>= 1,500` recent samples) while waking immediately (`0 ms`) on quiet-scope arrivals.
4. **Two-Level `(Tenant, Product)` HTTP Query Fairness (`engine/crates/hourwing-cluster/src/http_server/query_slots.rs`, `http_server.rs`)**:
   - Keys `QuerySlots` by both tenant `namespace` and full product `RouteKey`, enforcing independent per-product queues/caps and capping heavy wide-scan scopes to 1 concurrent evaluation per gateway under active multi-scope contention while remaining 100% work-conserving for single-tenant workloads.

---

## 2. Single-Host A/A Noise Floor (`7120f02e`)

Six consecutive `A-alone` windows (`tenant-isolation.py aa`, 10 s windows, 2,000 active series, 10 write/s + 3 query/s):

| Metric | 6-Window P99 Samples (ms) | Median (ms) | A/A Spread |
| --- | --- | ---: | ---: |
| `A_write` p99 | `44.13, 60.25, 51.04, 47.04, 45.82, 51.98` | **49.04** | **`32.88%`** |
| `A_query` p99 | `7.43, 8.61, 8.73, 15.72, 8.48, 9.51` | **8.67** | **`95.71%`** |

---

## 3. Paired Benchmarks: Baseline `7120f02e` vs W5 Candidate (`Cand3`)

All `wide-scan` runs execute noisy Tenant B's `6` concurrent `sum by (pod) (avg_over_time(...[10m]))` range scans (10,000 series, 10 prefilled slices, 8 evaluation timestamps) in an isolated child process (`multiprocessing`) to avoid client-side Python GIL/GC skew, while quiet Tenant A runs `10 write/s` + `10 query/s` grouped alerting `sum by (service) (rate(...[5m]))` verified exact (`0` errors across all runs).

### 3.1 Heavy Wide Scans (3 Alternating Pairs × 10 s)

| Scenario | Build | `A_query` Alone → Noisy P99 (ms) | `A_query` Ratio | `A_write` Alone → Noisy P99 (ms) | `A_write` Ratio | B Scans (HTTP 200) | Control `STATUS` P99 (ms) |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: |
| **Same-tenant cross-product** (`acme:alerts` vs `acme:scans`, shared gateway) | Base `7120f02e` | `8.09 → 138.39` | `17.11×` | `46.67 → 45.40` | `0.973×` | `830` | `14.45` |
| **Same-tenant cross-product** (`acme:alerts` vs `acme:scans`, shared gateway) | **W5 `Cand3`** | **`8.94 → 12.67`** (**`−90.85%`**, `10.9×` faster) | **`1.417×`** (`+3.73 ms`) | **`58.90 → 51.27`** | **`0.870×`** (PASS) | `448` | **`14.21`** |
| **Cross-tenant, separate gateways** (`alpha:alerts` on N1, `beta:batch` on N2/N3) | Base `7120f02e` | `9.17 → 20.07` | `2.187×` | `45.95 → 43.02` | `0.936×` | `834` | `18.72` |
| **Cross-tenant, separate gateways** (`alpha:alerts` on N1, `beta:batch` on N2/N3) | **W5 `Cand3`** | **`9.76 → 13.71`** (**`−31.7%`**) | **`1.405×`** (`+3.95 ms`) | **`50.67 → 49.50`** | **`0.977×`** (PASS) | `844` | **`12.56`** (`−32.9%`) |

- Both wide-scan cases failed query isolation even with zero errors and exact rate verification. Section 2 used a different binary, query, series count and request rate. Its observed spread cannot establish a pass here.

### 3.2 Reserved Storage Lanes Under 12-Worker Scan Saturation (`tenant-isolation.py reserved`)

With `12` concurrent wide-scan workers saturating all 3 storage nodes for 15 s (`818` HTTP 200 wide scans completed, `797` queued storage reads, `333` queued PromQL queries):

- **Verdict**: **PASS** (`passed: true`, `0` control errors, `0` write/replication errors).
- **Control / Heartbeat reserved lane**: `134/134` probes succeeded (`p50 = 4.56 ms`, `p95 = 12.12 ms`, `p99 = 17.70 ms`, `max = 23.09 ms`; `336` control lane executions, `>= 2` reserved workers/node).
- **RF=2 WAL + Replication reserved lanes**: `150/150` synchronous writes succeeded (`p50 = 31.51 ms`, `p99 = 56.75 ms`, `max = 60.63 ms`, matching uncontended `alone` latency; `600/600` Primary/Secondary WAL watermarks exact; `2,136` replication lane executions, `>= 4` reserved workers/node).

### 3.3 G7-7 10× Write Isolation (`tenant-isolation.py tenfold`, 3 Balanced Latin-Square Triplets × 12 s, `8` B Workers)

| Scenario | Build | `A_write` Alone / B1 / B10 P50 (ms) | `A_write` Alone / B1 / B10 P99 (ms) | `A_write` B10 Ratio | `A_query` Alone / B10 P99 (ms) | `A_query` B10 Ratio | B Scale Ratio | Errors / RF=2 |
| --- | --- | --- | --- | ---: | --- | ---: | ---: | --- |
| Cross-tenant (`alpha:alerts` vs `beta:batch`) | Base `7120f02e` | `30.58 / 30.88 / 57.59` | `53.84 / 64.61 / 103.57` | `1.924×` | `11.25 / 9.79` | `0.871×` | `9.934×` | `0` / exact |
| Cross-tenant (`alpha:alerts` vs `beta:batch`) | **W5 `Cand3`** | **`31.06 / 30.81 / 50.50`** (`−12.3%` B10) | **`50.00 / 56.64 / 96.79`** (`−6.5%` B10) | `1.936×` | `13.20 / 15.70` | `1.190×` | `9.951×` | `0` / exact |
| Same-tenant cross-product (`acme:alerts` vs `acme:batch`) | **W5 `Cand3`** | **`30.85 / 30.57 / 49.92`** | **`51.00 / 50.02 / 91.41`** (`B1 0.981×`) | `1.792×` | **`8.47 / 9.37`** | **`1.106×`** | `9.941×` | `0` / exact |

- **Shared device**. The [earlier Linux v7 run](2026-12-08-m1-g7-v7-query-pushdown-and-vm158.md) measured write/query ratios of `1.232× / 1.063×` with a different binary and workload. That write ratio also exceeds the limit. Neither result establishes a hardware floor.

---

## 4. Isolation recheck and next experiments (2026-12-21)

### 4.1 Replaying the original windows

Each ratio divides the median of three loaded-window p99 values by the corresponding median for A alone. The [G7-7 limit](../gates.json) is **1.10× for each of writes and queries**. W5 applies this limit to both interference types on a single host. A reduction relative to an older build measures a different quantity.

| B load | Scope and gateway | A write ratio | A query ratio | B work | Result |
| --- | --- | ---: | ---: | ---: | --- |
| 10× writes | Cross-tenant | 1.9359 | 1.1895 | 9.951× B1 | Fail both |
| 10× writes | Cross-product | 1.7924 | 1.1055 | 9.941× B1 | Fail both |
| Wide scans | Cross-tenant, separate | 0.9770 | 1.4049 | 844 scans | Fail query |
| Wide scans | Cross-product, shared | 0.8704 | 1.4168 | 448 scans | Fail query |

All 30 windows had the expected A sample counts, zero A errors and exact query checks. The write tests also had zero B errors and matching aggregate RF=2 watermark advances. The four original receipts all recorded `passed=false`. At 36 queries per write-test window, nearest-rank p99 selects the maximum. At 100 per scan window it selects the second highest. Keep these statistics and all failures. Obtain matching A/A replicates to interpret variation.

### 4.2 Why write interference survives fair queueing

- All six B10 windows had higher A write p99 than every corresponding alone window. In the cross-tenant run A write p50 also rose from 31.06 to 50.50 ms. The three B10 windows recorded 578 out-of-order write grants and 967 dominant-writer waits. The queue policy was active. Neither PromQL nor storage read queuing was recorded in those windows.
- [PrimaryWrites](../../engine/crates/hourwing-cluster/src/runtime/product/write.rs) chooses the first runnable scope, then can add dominant requests to a quiet group. It holds the active-tablet guard through group execution. The group still shares node WAL service, replication and durable commit. A quiet arrival cannot preempt an in-flight flush. A group-level stall can therefore delay a prioritized request.
- The original probe subtracted operation counts but returned lifetime mean durations including prefill. The corrected probe uses the change in elapsed seconds divided by the change in count. Old snapshots lack the initial sums needed for exact reconstruction. Client p99 and acceptance logic are independent of these counters. Stage means mix A and B and overlap across nodes. They cannot be added together or attributed to A alone.

**Timing control on the archived Cand3 binary.** In one fresh three-process cluster, prefill placed A on primary tablets 3, 15, 22, 25 and B on 11, 18, 24, 28. They shared primary nodes 1 and 3 without sharing primary tablets. Three 12-second windows per condition rotated through alone, B10 and B10 shifted by 10 ms. The normal 10/s A and 50/s B schedules align every A write. The offset is a diagnostic only. Every loaded window completed all 600 B writes and every window completed 120 A writes and 36 verified queries with matching RF=2 aggregate advances.

| Condition | A write p99 per window (ms) | Median p99 (ms) | B samples/s | Primary queue mean (ms) | Primary group mean (ms) | Primary flush / replica RPC / commit flush mean (ms) |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| A alone | 56.254, 47.356, 63.947 | 56.254 | 0 | 1.02 | 25.21 | 7.41 / 9.37 / 8.24 |
| B10 | 99.739, 80.791, 101.823 | 99.739 | 4,955 | 22.64 | 38.35 | 11.87 / 13.86 / 12.32 |
| B10 shifted | 91.124, 91.054, 112.902 | 91.124 | 4,945 | 22.41 | 34.24 | 10.69 / 12.18 / 11.16 |

The two loaded ratios were 1.77× and 1.62×. A phase shift alone leaves a large miss. Dominant-writer pacing contributes to the aggregate queue mean. The larger group service time persists after dequeue, including all three durable stages. No per-request split of A's delay is available yet.

**Original tenfold schedule with extra counters (exit 1).** The same Cand3 binary ran three balanced 12-second triplets using default routes and eight B workers. B delivered 9.926× B1, with zero errors and RF=2 watermark checks passing. A write p99 rose from 44.627 to 92.756 ms (2.0785×), query p99 from 9.246 to 12.166 ms (1.3158×). At that baseline the write budget is 49.090 ms, leaving 43.666 ms to recover. The probe records these cluster-wide medians of window means:

| Stage | Alone | B1 | B10 |
| --- | ---: | ---: | ---: |
| Primary group (ms) | 23.895 | 28.191 | 36.356 |
| WAL prefix wait (ms per waiting operation) | 4.056 | 5.086 | 7.969 |
| WAL prefix wait observations per window | 93 | 261 | 1,130 |
| Data sync (ms) | 6.372 | 6.791 | 7.432 |
| Filesystem session sync lock wait (ms) | 0.179 | 0.316 | 0.758 |

Primary and replica preparation lock waits and WAL gate waits rounded to 0.000 ms at this resolution. [WalIo](../../engine/crates/hourwing-tablet-store/src/wal.rs) requires a contiguous durable node LSN prefix. Its wait timer measures condition-variable waits, excluding the waiter's own I/O and explicit timed collection. Counts grow with load, and waiting can also reflect useful group commit. Trace A's slow requests before assigning blame to prefix gaps, an active sync or the device. This candidate predates the later WAL format change.

### 4.3 Wide-scan tail latency

Across the three original noisy windows, cross-tenant / cross-product tests recorded 13 / 335 PromQL enqueues and 576 / 305 storage read enqueues. These counters mix scopes. Neither measures how long A waited. Both cases had lower A query p50 under load and higher p99. The original cross-product run also completed only 448 scans versus 830 on the earlier binary. Always report B's successful work and errors alongside A latency.

[QuerySlots](../../engine/crates/hourwing-cluster/src/http_server/query_slots.rs) limits heavy work per gateway. [StorageReadQueue](../../engine/crates/hourwing-cluster/src/runtime/product/scheduler.rs) caps heavy scopes at admission. Once admitted, a worker runs its closure to completion. Remote async acquisition checks the cooldown before queueing, while local blocking acquisition and queued handoffs only check eligibility through the concurrency cap. This asymmetry is a testable hypothesis. The existing aggregate counters cannot prove that A was stuck behind a scan.

**Same-binary cross-product recheck (both commands exited 0).** With the original shared-gateway flags the three paired windows yielded median write/query ratios of 0.8065× / 0.7476× (484 scans, zero A errors). With separate gateways the ratios were 0.9850× / 0.7270× (605 scans, zero A errors). The shared case's query p99 changed from 8.941 → 12.668 ms in the original run to 7.162 → 5.354 ms in this repeat. Both outcomes are retained. These sequential runs give no basis for requiring separate gateways. A matching cross-tenant scan repeat and a complete matrix on the current build remain outstanding.

### 4.4 Experiments in priority order

| Candidate | First discriminating test | Trade-off and rejection condition |
| --- | --- | --- |
| **1. Bound in-flight write work per node before assigning WAL positions** | On the current candidate, sample the slowest A requests with bounded trace buffers. Separate queue time, A-only versus mixed groups, replica wait, ready-prefix gaps, active flush and commit. If B is already in flight when A stalls, prototype service credits per scope with unused capacity available to peers. [CockroachDB admission control](https://www.cockroachlabs.com/blog/admission-control-in-cockroachdb/) uses separate store queues and CPU admission. | Medium cost. Preserve contiguous ordering, both durable receipts and every existing deadline. Reject if B loses offered work, backlogs grow or single-scope workloads regress beyond the project limit. |
| **2. Yield wide scans at bounded page or block boundaries** | Attribute A's gateway wait, storage permit wait, execution and reply wait separately. If execution dominates, test a resumable scan with a pinned snapshot, cancellation and fair re-entry. If permit wait dominates, first test consistent eligibility for local, remote and already queued reads. [PreemptDB, PVLDB 2025](https://www.vldb.org/pvldb/vol18/p5299-zhou.pdf) examines long analytical work delaying short requests. | Medium to high cost. Test a single scan operator, preserve the read view, and reject starvation or shifts of work into unbounded queues. |
| **3. Separate resource budgets if CPU and storage both saturate** | Compare matched runs with CPU and I/O telemetry, including cache misses. Only prototype a joint budget if single-resource admission fails to predict tail latency. [HARE, FAST 2026](https://www.usenix.org/system/files/fast26-ye.pdf) studies coupled cache and I/O demand. | High cost. Defer until measurable cross-resource interference justifies the complexity. |

Re-run the four original cells on one pinned build, retaining the full A/B request counts, checks, errors and RF=2 semantics. Use the original `tenfold --window-seconds 12 --triplets 3` with and without `--same-tenant`, and `wide-scan --window-seconds 10 --pairs 3` with either no extra flags or both `--same-tenant --shared-gateway`. Retain the reserved-lane and single-tenant regressions. No alternative topology, pacing change or A/A interval can close a failed cell.

## 5. Single-Tenant Regression Checks & Test Verification (original run)

- **`sweep-dash` (12 rounds churn, 2 QPS dashboards, expiry, 2 restarts)**: **PASS** (`passed: true`, `within_deadlines: true`, `plateau: true`, `tail_span = 16.0 MiB`, `tail_slope = −0.591 MiB/round`, `0` page failures, `1,301,000` points verified live and restarted).
- **`capacity.py` 2M (single-tenant 2M active series)**: Wave 2 `5.004 s` (`lag_ms = 4.14 ms`, faster than `7120f02e` median `7.72 ms`), Wave 3 `5.001 s` (`lag_ms = 1.39 ms`, faster than `7120f02e` median `1.74 ms`), read `p50 = 26.71 ms` (`−3.7%`), write `p50 = 62.70 ms`, `8,000,000` points verified live and restarted.
- **Automated test suites**:
  - `python3 -m unittest discover -s bench/product-path`: **162/162** passed (including `test_tenant_isolation.py`).
  - Engine unit tests: `scheduler::tests` (3/3), `query_slots::tests` (8/8, including same-tenant cross-product headroom), `write::tests::quiet_scope_preempts_dominant_writer_and_dominant_coalesces_before_locking_tablets`, `peer_rpc::tests`.
  - 3-process RF=2 integration test: `tablet_product::isolation::w5_storage_weighted_scheduler_reserves_lanes_and_isolates_tenants_and_products` + full `./tools/check.sh` (`28/28 tablet_product`, `0` clippy warnings).

## 6. W5 on the coalesced WAL (2026-12-21)

### 6.1 Following A through the write path

The experiment pins `240885db` (multi-tablet CoalescedBatch) in an isolated worktree. A preliminary diagnostic overlapped another cluster test and returned 186 ms for A alone. That run is excluded from the comparison. A fresh three-triplet diagnostic (SHA-256 `3133e82f36b7db5b3d9c7c619ba396d451b88a858fb35d53628dfa5cf5e7b790`) joined all 1,080 A writes. A write p99 rose from 51.030 to 100.404 ms at 9.932× B load, with no errors and matching RF=2 progress.

For each condition take all A requests at or above its pooled nearest-rank p95 (19 of 360). Select the last primary group to finish, then its longest linked replica call. Each column shows the median for that set in milliseconds. Nested spans overlap and their medians need not come from one request. Only the original median of per-window p99s determines acceptance.

| Stage | A alone | B10 |
| --- | ---: | ---: |
| Client | 41.725 | 95.282 |
| Gateway dispatch | 39.342 | 91.571 |
| Primary queue including collection | 1.006 | 1.005 |
| Primary group | 37.902 | 90.009 |
| Primary flush | 11.618 | 40.673 |
| Replica RPC | 12.230 | 23.163 |
| Corresponding replica execution | 10.105 | 22.890 |
| Commit flush | 11.375 | 24.731 |
| Primary WAL prefix waits | 0 | 33.337 |
| Primary filesystem session sync lock waits | 0 | 12.494 |
| Primary data sync | 12.292 | 14.958 |
| Ticket verification | 0.386 | 0.543 |

On 18 of these 19 loaded primary starts a B-only primary or replica group was already executing on the same node. On the linked replica the count was 16 of 19. Only 2 primary groups mixed A and B. A and B used disjoint primary tablets. One node handled B as primary and A only as replica. A scheduler looking solely at its local primary queue sees a single writer there.

The main delay sits inside the three durable stages. A worker can reach the front of the queue quickly and still wait for an earlier node-wide WAL position or a filesystem barrier. The trace measures actual waits and concurrent work. It cannot identify the owner of every missing LSN or attribute every pause to B. The same-host devices and CPU are shared. This diagnostic covers writes. A query slowdown needs its own storage and execution measurements.

### 6.2 Experiment and reproduction

**Experimental checkout required.** The admission switch, request tracing and `bench/product-path/write_trace.py` exist only in the archived experimental patch. The four evidence and probe changes on the main branch do not include those components. Both comparison modes in §6.3 used the same patched binary. Running the stock binary with these environment variables cannot reproduce the experiment.

To repeat the comparison with a copy of `w5-240885db.patch` (SHA-256 `84fe732c213c3e3258dd4cac065dd60e72b14114df0b5d146d595149a38f5ead`), apply it to a clean, separate checkout of `240885db`. Build with `cargo build --locked --release -p hourwing --bin hourwing` in `engine/`. Run the probes from the patched checkout using that executable. Leave the admission variable unset for the control. The earlier §6.1 diagnostic predates the admission switch and the extra authorization and decompression timers.

The default-off prototype uses `HOURWING_WRITE_ADMISSION=1` at node startup. The existing heavy-writer test (at least 1,500 recent samples and 4× an active peer) also considers durable replica observations for scopes without active local primaries. Failed receipts cannot train it. Replica feedback uses a nonblocking queue lock after releasing storage resources. A busy lock may lose a hint.

Primary workers separate scopes and admit at most one classified dominant group at a time before acquiring tablets and assigning WAL positions. A lighter primary completion or a replica-only completion from another scope can release one batch when idle. Credits do not accumulate. A queued dominant group can compete after 120 ms even if quiet work continues. Active tablets, work in flight, original deadlines and queue limits still apply. This limits admission delay, with no guarantee of a 120 ms response. The prototype leaves replication, heartbeat service, WAL order, RF=2 durability and confirmation rules unchanged.

For a local diagnostic in this patched checkout, create a fresh private directory and export its absolute path as `HOURWING_WRITE_TRACE_DIR` for the tenfold probe and children. Save the tenfold result with `--out receipt.json`. Run `python3 -B bench/product-path/write_trace.py receipt.json "$HOURWING_WRITE_TRACE_DIR" --out joined.json` on the result. The client interval and unique A scope select the gateway. Existing scope, tablet and sub-batch IDs join the primary and replica. The per-process writer has a 256-entry nonblocking channel, a 100,000-span limit and 128 links per span. Check complete counts after each run. Missing, truncated or ambiguous chains cannot establish a latency breakdown. Use one machine and a fresh directory per run. Gateway fields ending in `_at` are cumulative offsets. The final build also records authorization and decompression. Disable tracing for all decision runs.

### 6.3 Matched release comparison

Both modes used SHA-256 `02b8a52c82ea948281c1f8f34b5cd6500a6f988cf619941efc61d581c66a424a`. Trace logging was off. The tenfold and wide-scan commands in §4.4 ran unchanged, followed by `reserved --window-seconds 15 --b-scan-workers 12`. For each workload, the tenant case ran off then on, the product case on then off. Independent runs have independent A-alone denominators.

All tenfold windows in both modes completed 120 A writes and 36 verified queries. B completed 60 and 600 writes per B1 and B10 window respectively. Errors were zero and primary committed advances matched secondary durable advances in every window. The controlled B10 comparison shows the following costs. Values are medians of three windows. Cluster counters include all scopes.

| Measurement | Tenants off → on | Products off → on |
| --- | ---: | ---: |
| Classified dominant grants | 0 → 273 | 0 → 269 |
| Primary groups | 950 → 753 | 929 → 757 |
| WAL prefix wait observations | 1,138 → 817 | 1,150 → 877 |
| Total prefix wait across workers, s | 9.457 → 6.186 | 9.731 → 6.251 |
| B confirmed samples/s | 4,957 → 4,922 | 4,953 → 4,920 |
| B write p99, ms | 152.484 → 171.631 | 171.005 → 163.529 |

Loaded A write p99 fell by 12.7% and 17.3%. Both changes fall inside the control A/A range. The prototype also increased cross-tenant B p99 by 12.6%. At the enabled baselines A has budgets of 52.300 and 50.769 ms, leaving 35.391 and 39.998 ms to recover. The current design fails both write cells. Keep the switch off. A/A variation cannot change a failing ratio.

| Interference | Scope | Admission | A write p99, ms (ratio) | A query p99, ms (ratio) | B work | Result |
| --- | --- | --- | ---: | ---: | ---: | --- |
| 10× write | Tenants | off | 44.493 → 100.450 (2.2577×) | 7.294 → 13.766 (1.8873×) | 9.94× | Fail |
| 10× write | Tenants | on | 47.545 → 87.690 (1.8444×) | 9.792 → 9.969 (1.0181×) | 9.872× | Fail |
| 10× write | Products | off | 45.112 → 109.730 (2.4324×) | 14.044 → 9.844 (0.7009×) | 9.934× | Fail |
| 10× write | Products | on | 46.154 → 90.767 (1.9666×) | 4.070 → 3.913 (0.9614×) | 9.866× | Fail |
| Wide scan | Tenants | off | 41.577 → 39.385 (0.9473×) | 5.353 → 5.147 (0.9615×) | 629 scans | Pass |
| Wide scan | Tenants | on | 46.226 → 37.907 (0.8200×) | 10.363 → 5.769 (0.5567×) | 633 scans | Pass |
| Wide scan | Products | off | 53.106 → 40.274 (0.7584×) | 8.377 → 5.700 (0.6804×) | 500 scans | Pass |
| Wide scan | Products | on | 47.749 → 41.022 (0.8591×) | 9.610 → 8.010 (0.8335×) | 499 scans | Pass |

With admission off, reserved lanes passed with 4.784 ms status p99, 562 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.
With admission on, reserved lanes passed with 16.794 ms status p99, 537 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.

Six 12-second A-alone windows (off) yielded median write/query p99 of 44.798/8.271 ms and range divided by median of 33.26%/191.53%.
Six 12-second A-alone windows (on) yielded median write/query p99 of 40.562/4.109 ms and range divided by median of 51.08%/58.56%.

Each wide-scan arm completed 100 A writes and 100 verified queries per window. All reported scans succeeded. Neither scan case issued a dominant grant with the prototype enabled. The large changes in A-alone denominators and the earlier conflicting results prevent attributing scan performance to write admission. Reserved-lane success does not offset either write failure.

### 6.4 Where admission still fails

A separate enabled diagnostic on the release comparison binary joined 1,080/1,080 A writes. Write/query ratios were 1.8211×/2.1351× at 9.869× B throughput, with zero errors and matched watermarks. The query result diverged from the untraced 1.0181×. Both observations are retained. No diagnostic replaces a decision run.

At B10 none of the 360 linked final primary groups mixed scopes, down from 115 in §6.1. Among the 19 slowest requests the median queue remained 1.006 ms, primary prefix wait was 22.132 ms and session sync wait was 10.806 ms. At the start of A's last primary branch, a B-only primary group was already active on that node for 18/19 requests. On that branch's replica node the count was 19/19. The corresponding B group had started a median of 29.01 ms and 28.00 ms earlier respectively.

The overlap is concentrated near load transitions. Splitting the enabled trace at three seconds after the first A write in each B10 window gives the following diagnostic counts. The split was chosen after data collection. All windows remain intact for acceptance.

| Portion | A writes | Already executing B primaries at both branch starts | A writes at or above pooled p95 |
| --- | ---: | ---: | ---: |
| First 3 s | 92 | 75 | 15 |
| Remainder | 268 | 11 | 4 |

This is consistent with late detection. The classifier charges claimed samples, decays every two seconds and needs an active peer plus at least 1,500 samples. Previously issued WAL work cannot be overtaken. The traces do not expose the exact classification instant or the blocker LSN. To test this explanation, record the first classification, credit source and outstanding work by node. Compare an immediate per-scope in-flight service budget driven by queued demand against the current history-based trigger. Include local primary and replica demand in the estimate while preserving an independent, nonblocking replication path. Keep the initial burst in the measured interval and report B latency and successful work. No recommendation to enable this prototype.

### 6.5 Additional checks

Both modes completed 30 isolation windows each with 3,360 A writes, 1,848 verified A queries and 3,960 B writes per mode. Across the wide-scan windows, B completed 1,129 scans off and 1,132 on. All 60 windows shared the same release hash. The verifier returned exit 1 on the original 1.10× criterion.

With admission enabled, the 12-round churn and dashboard run passed including expiry, two restarts and 1,301,000 points verified after late writes. Its tail range was 14.7 MiB with zero page failures. Other compilation overlapped this additional check, so use it for correctness only.

The separate 2M-series capacity test failed the original 5 s deadline in both modes (exit 1). Timed waves ran 34.45 and 106.44 ms late with admission off, and 3.68 and 0 ms late with admission on. Both modes verified 8,000,000 points live and after restart. These individual runs in separate time slots do not establish a causal speedup or regression. Retain the deadline failures independently of the W5 matrix.

On the pinned worktree, `./tools/check.sh` passed (format, Clippy, 1,329 tests passed, one manual cache comparison ignored). The two isolation-filtered `tablet_product` tests also passed with admission enabled. All 174 Python product-path tests passed. These checks cover correctness and do not override the isolation and capacity failures. The prototype stays in the experimental worktree. This is a single-host investigation with no formal G7 verdict.

## 7. Immediate write admission on the coalesced WAL (2026-12-21)

**W5 remains open.** The default path passed two of four cells. The new prototype passed three. Both passed reserved lanes. Cross-tenant 10× writes still fail both A limits with admission enabled. Keep admission off.

### 7.1 What changed and how to reproduce

Use a clean checkout of `d693bff522ee72a1e5b13a1a8842bf41a6e03875` with the archived `w5-budget.patch` (SHA-256 `2c0931856103144c33d3a0aed90e1c1aac50d38c83c8b5c851d5491bd58fabbe`). The archive contains the trace tools and implementation required for this experiment. Apply this patch alone, build as in §6.2 and run the commands from §4.4 and §6.3 with tracing unset. The comparison used one release executable (SHA-256 `29500ca6c4040d8ea4dfb7e152e5dfd462d4bc45c3639134d84c350bc61ebdce`). Alternate which mode runs first across scopes. Leave `HOURWING_WRITE_ADMISSION` unset for off and set it to `1` for on.

The optional scheduler detects overlapping demand at enqueue using pending work, active groups and measured service time. With a live light peer, it gates heavy groups before tablet ownership and WAL assignment. It keeps scopes separate, permits one heavy group at a time and consumes a completion credit once. It estimates the gap to the next arrival and reserves time for a remote primary to finish after a replica receipt. A timed fallback allows progress under sustained pressure, subject to active groups, tablet conflicts and the original request deadline. Replication never waits for a credit. A missing nonblocking feedback update can delay the next grant. No changes to wire or disk formats, WAL ordering, synchronous barriers, RF=2, fences or commit rules.

### 7.2 Untraced decision runs

All 30 windows per mode completed with 3,360 A writes, 1,848 verified queries and 3,960 B writes per mode. The 10× windows included the initial burst. Every offered B write finished and all primary committed and secondary durable advances matched. All scans succeeded. A cell requires **both** p99 ratios at or below 1.10× and the original workload and correctness checks. The separate verifier also compared the saved per-window medians before rounding the final ratios; these legacy receipts were captured before the raw-nanosecond probe fix, so per-window `p99_ms`, `elapsed_s` and `b_confirmed_sps` were already rounded at collection time ("unrounded" refers only to the ratio comparison over those saved medians). It returned exit 1.

| Interference | Scope | Admission | A write p99, ms (ratio) | A query p99, ms (ratio) | B work | Result |
| --- | --- | --- | ---: | ---: | ---: | --- |
| 10× write | Tenants | off | 56.443 → 107.920 (1.9120×) | 14.049 → 13.846 (0.9856×) | 9.942× | Fail |
| 10× write | Tenants | on | 44.855 → 57.843 (1.2896×) | 7.798 → 21.952 (2.8151×) | 9.845× | Fail |
| 10× write | Products | off | 53.142 → 112.384 (2.1148×) | 7.956 → 12.573 (1.5803×) | 9.934× | Fail |
| 10× write | Products | on | 52.780 → 57.110 (1.0820×) | 10.359 → 9.591 (0.9259×) | 9.867× | Pass |
| Wide scan | Tenants | off | 53.428 → 38.877 (0.7277×) | 7.520 → 4.361 (0.5799×) | 643 scans | Pass |
| Wide scan | Tenants | on | 44.396 → 39.658 (0.8933×) | 9.604 → 5.396 (0.5618×) | 637 scans | Pass |
| Wide scan | Products | off | 47.566 → 41.858 (0.8800×) | 8.550 → 4.769 (0.5578×) | 503 scans | Pass |
| Wide scan | Products | on | 52.847 → 42.895 (0.8117×) | 8.305 → 6.168 (0.7427×) | 503 scans | Pass |

With admission off, reserved lanes passed with 3.647 ms status p99, 579 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.
With admission on, reserved lanes passed with 5.035 ms status p99, 575 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.

Six 12-second A-alone windows (off) yielded median write/query p99 of 49.253/9.467 ms and range divided by median of 65.36%/77.71%.
Six 12-second A-alone windows (on) yielded median write/query p99 of 47.554/8.402 ms and range divided by median of 17.67%/103.6%.

The cross-tenant write and query limits were 49.341 and 8.578 ms with admission on. Loaded medians exceeded them by 8.503 and 13.374 ms. Cross-product writes passed by just 0.948 ms. The two loaded write medians differ by less than 1 ms. Different A-alone medians matter to the verdict. Neither the A/A spread nor the faster scan runs offset a failure.

| Median per B10 window | Tenants, off → on | Products, off → on |
| --- | ---: | ---: |
| Heavy grants | 0 → 363 | 0 → 362 |
| Primary groups | 934 → 609 | 933 → 609 |
| WAL prefix wait observations | 1,153 → 354 | 1,170 → 353 |
| Total prefix wait across workers, s | 9.610 → 1.930 | 10.086 → 1.820 |
| Total session sync wait across workers, s | 2.210 → 0.841 | 2.392 → 0.793 |
| B confirmed samples/s | 4,955.0 → 4,907.6 | 4,952.1 → 4,919.6 |
| B write p99, ms | 160.883 → 159.415 | 167.492 → 157.141 |

No heavy grants occurred in the A-alone or wide-scan windows. The A query p99 values in the enabled cross-tenant B10 windows were 22.461, 11.995 and 21.952 ms. Each window had 36 verified queries and zero queued or throttled storage reads. These counters cannot identify a slow individual query.

### 7.3 Burst and steady-state diagnostics

Each cross-tenant diagnostic joined 1,080/1,080 A writes end to end. The first version issued a credit on local completion without protecting the remaining primary cycle. Its write/query ratios were 1.2415×/0.9751× at 9.865× B. The final build measured 2.1617×/0.7560× at 9.939× B off and 1.3279×/0.8221× at 9.853× B on. All had zero errors and matching progress. The enabled diagnostic query result differs materially from the untraced failure. Diagnostic results never replace the matrix.

For each A request use the last primary branch to finish and its corresponding replica. Count a collision when a B-only primary was already running on each respective node at both branch starts. The three-second split follows §6.4. The last column includes any overlapping B primary, replica or mixed group on either branch during execution.

| Mode and portion | A writes | Both starts | Any overlap |
| --- | ---: | ---: | ---: |
| Off, first 3 s | 91 | 78 | 91 |
| Off, remainder | 269 | 119 | 269 |
| First version, first 3 s | 92 | 3 | 39 |
| First version, remainder | 268 | 2 | 121 |
| Final, first 3 s | 91 | 3 | 10 |
| Final, remainder | 269 | 2 | 17 |

Among the 19 slowest B10 writes the last primary's median prefix wait fell from 21.769 ms off to 8.815 ms in the first version and 0 ms in the final version. Median session sync wait was 11.630, 12.462 and 10.713 ms respectively. An observed WAL head LSN identifies the start of the pending prefix, which can be part of the current flush. It does not establish which operation caused a delay.

In the final trace B replicas arrived during 12 of those 19 last primary spans. All 12 came from credit-based grants. In six cases the sender's last local A operation was a replica and in six it was a primary. Local completion cannot establish that all branches have finished. A longer A request also has more opportunity to overlap. The timing alone cannot establish cause.

### 7.4 Identifying the sync lock holder

A separate diagnostic added `w5-barriers.patch` (SHA-256 `ecebbb0f4cc7e1206fcb4283338046ef9732d2f4b76827259b4ac1eddb3ae48b`) on top of the budget patch. It recorded each real filesystem sync attempt, acquisition and return with an opaque process-local session number and the issuing span. Intersect an A wait only with exclusive holds in that process and session. Leave gaps unattributed. The observer emits after unlocking. The trace is bounded and can drop events.

With the immediate budget enabled, the diagnostic recorded 15,016 barriers. The B10 last primaries spent 550.773 ms waiting across 360 requests. Maintenance held the same session for 371.985 ms of those waits, compared with 167.908 ms of 246.198 ms alone. For the slowest 19 B10 requests, maintenance occupied 149.560 ms of 232.876 ms, with at least 1 ms of overlap on 12 requests. No B barrier directly accounted for a measured overlap on these last primary waits. B can still increase maintenance demand and device contention.

In this diagnostic the write/query ratios were 1.3236×/1.0048×. In the slowest B10 gateway span, the query worker ran for 17.292 of 17.318 ms. Parsing, permit acquisition and dispatch together took 26 µs. These timings cover execution including any downstream waits. They cannot identify which query operation or resource accounted for the earlier untraced failure.

## 8. Bounded maintenance yielding under contention (2026-12-21)

### 8.1 Design and diagnostic comparison

The next candidate extends the existing maintenance yield points to light primary writes and replica activity when another scope shows overlapping demand. A replica uses a nonblocking check. Only maintenance yields, outside pool locks. The existing limits remain 40 ms per yield and 240 ms per step, with no budget when the backlog needs draining. Bulk WAL collection rules are unchanged. The probe also retains end-of-window backlog gauges and checkpoint and yield counter deltas from the existing scrapes.

Use `w5-paced.patch` (SHA-256 `274372f07f960db7f1446ac188d63ecd7ab7d75fc0dae328d0129d71193ece05`) alone on the same clean `d693bff5` base. This self-contained candidate includes the extra diagnostic hooks. Build and run as in §7.1. The release SHA-256 was `03485fe1f9c044c2b218054304425ca6a80305af18a6b2d94903a004a713f2e1`.

The enabled cross-tenant diagnostic joined 1,080/1,080 writes. Ratios were 0.9507×/1.0667× at 9.867× B, zero errors and matching progress. Across 360 B10 requests, maintenance occupied 95.146 ms of 158.600 ms of sync waits. Among the slowest 19 it occupied 45.906 ms of 82.892 ms, with at least 1 ms of overlap on five requests. Median prefix wait and median session sync wait were both zero in that tail. The initial three seconds had 3/91 simultaneous collisions at both starts, the remainder 1/269. Six and fourteen requests respectively saw any overlapping B work on either branch. These are diagnostics from different runs.

The same executable with admission off joined all 1,080 writes, measured 1.8396×/0.6145× at 9.928× B and showed 79/91 collisions at both starts during the burst and 114/269 thereafter. The tail median prefix and session sync waits were 19.323 and 12.805 ms.

### 8.2 Untraced decision runs

**The enabled experimental build passed all four single-host cells and reserved lanes.** The same binary with the switch off passed one cell and reserved lanes. Every window is included. Each mode completed 3,360 A writes, 1,848 verified A queries and 3,960 B writes without errors over 30 windows. B completed 1,132 scans off and 1,143 on. All tenfold primary and secondary advances matched. The verifier checked the original probe verdicts, exact counts, SHA-256 and unrounded ratios over the saved per-window medians. As in §7.2, these legacy receipts already rounded per-window `p99_ms`, `elapsed_s` and `b_confirmed_sps` at collection time ("unrounded" refers only to the ratio calculation, not raw nanosecond collection); the hardened strict-mode evaluator in `bench/product-path/tenant-isolation.py` rejects all 8/8 legacy receipts for lacking raw `p99_ns`/`elapsed_ns` and matches 8/8 only under explicit historical replay (`allow_legacy_rounded=True`). Subsequent validation must re-run the full original workloads with raw-nanosecond capture. It returned exit 0 for the enabled candidate.

| Interference | Scope | Admission | A write p99, ms (ratio) | A query p99, ms (ratio) | B work | Result |
| --- | --- | --- | ---: | ---: | ---: | --- |
| 10× write | Tenants | off | 48.756 → 87.354 (1.7917×) | 9.452 → 6.058 (0.6409×) | 9.943× | Fail |
| 10× write | Tenants | on | 45.551 → 45.590 (1.0009×) | 11.203 → 5.570 (0.4972×) | 9.859× | Pass |
| 10× write | Products | off | 42.396 → 95.359 (2.2492×) | 5.942 → 9.885 (1.6636×) | 9.938× | Fail |
| 10× write | Products | on | 51.290 → 50.955 (0.9935×) | 7.936 → 7.207 (0.9081×) | 9.87× | Pass |
| Wide scan | Tenants | off | 41.840 → 47.552 (1.1365×) | 10.161 → 5.935 (0.5841×) | 643 scans | Fail |
| Wide scan | Tenants | on | 49.675 → 41.250 (0.8304×) | 7.225 → 5.857 (0.8107×) | 641 scans | Pass |
| Wide scan | Products | off | 43.505 → 43.005 (0.9885×) | 4.872 → 4.207 (0.8635×) | 489 scans | Pass |
| Wide scan | Products | on | 47.603 → 43.557 (0.9150×) | 10.870 → 5.823 (0.5357×) | 502 scans | Pass |

With admission off, reserved lanes passed with 5.400 ms status p99, 561 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.
With admission on, reserved lanes passed with 4.151 ms status p99, 552 scans and 150 successful RF=2 writes. Primary committed and secondary durable progress was 600/600.

Six 12-second A-alone windows (off) yielded median write/query p99 of 46.505/9.304 ms and range divided by median of 34.8%/93.66%.
Six 12-second A-alone windows (on) yielded median write/query p99 of 48.186/9.602 ms and range divided by median of 56.87%/45.59%.

| Median per B10 window | Tenants, off → on | Products, off → on |
| --- | ---: | ---: |
| Primary groups | 975 → 608 | 991 → 606 |
| Total prefix wait across workers, s | 9.012 → 1.900 | 9.358 → 1.931 |
| Total session sync wait across workers, s | 2.125 → 0.661 | 2.191 → 0.650 |
| Maintenance yield across workers, ms | 0 → 483.789 | 0 → 477.255 |
| Checkpoint rows | 122,274 → 125,023 | 121,604 → 126,054 |
| End pending durable staging rows | 9,735 → 6,977 | 10,937 → 6,277 |
| B confirmed samples/s | 4,957.4 → 4,916.8 | 4,956.2 → 4,920.0 |
| B write p99, ms | 134.135 → 150.654 | 140.460 → 150.494 |

The six enabled B10 windows ended with 4,153 to 10,636 pending durable staging rows, no closed WAL segments and no maintenance failures. These are endpoint samples. They do not establish long-term drainage. No heavy grants or maintenance yields occurred in the loaded scan windows. Cross-tenant scan write p99 failed with the switch off in this comparison, although it passed in §7. Do not attribute variation in the scan cells to admission.

**Keep the switch off by default.** Loaded A write p99 fell by 47.8% across tenants and 46.6% across products. Neither exceeds twice the observed A/A spread. B write p99 rose by 12.3% and 7.1%, both above the separate 5% regression guard for turning a feature on by default. All B writes completed, with confirmed throughput less than 1% below the control in each case. This trade-off and the independent review remain open even though the enabled isolation matrix passed. Do not change the workload, exclude outliers or relax either p99 limit.

### 8.3 Separate capacity and correctness checks

The two-wave 2M-series probe failed its original 5 s deadline in **both** modes. Timed waves finished 0 and 17.87 ms late off, 6.81 and 0 ms late on. Each run verified all 8,000,000 points live and after restart. The deadline was the only failure reason. The runs used different time slots and cannot establish a capacity improvement. Keep this failure separate from the W5 isolation result.

The enabled 12-round churn run used 90,000 hot series, 10,000 cold series per period and 2 dashboard queries/s. All 100 dashboard calls succeeded. The tail RSS range was 17.2 MiB. Expiry, two restarts and the final audit of 1,301,000 points after late writes passed with zero page failures.

The candidate passed `./tools/check.sh` with the switch off (format, Clippy, 1,343 tests passed, one manual cache comparison ignored). Both isolation-filtered `tablet_product` tests passed with the switch on. All 175 Python product-path tests passed. The experimental patch is local. W5 remains open on the default path. This single-host run does not establish a formal G7 verdict.
