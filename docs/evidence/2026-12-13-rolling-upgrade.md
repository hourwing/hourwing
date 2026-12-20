# Rolling Upgrade Gate

- **Date**: 2026-12-13
- **Code**: `8733260`, release build (SHA-256 prefix `99a2176a`, `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`). The upgrade baseline is `0aa1d76`, the commit that introduced peer protocol negotiation and the replicated cluster version (SHA-256 prefix `3c578eb4`). It predates `--version` and replica redistribution. No release has been tagged, so it stands in for `v0.1.0`. [Section 3](#3-after-the-fix-73f1d1b) repeats the runs on `73f1d1b`, which fixes the planned leader stop (release build, SHA-256 prefix `97439eee`).
- **Environment**: Apple silicon (arm64) macOS laptop with 48 GiB of memory and other workloads running, loopback 3-process RF=2 product cluster, 32 tablets. All processes share one disk, kernel and clock. Compare these numbers only with each other.
- **Verdict**: The gate works and runs before every release. On `8733260`, rolling restarts and an upgrade from the baseline with one-second outages passed, and ten-second outages failed at the leader's step: the cluster never recovered, writes to some tablets were refused for the rest of the run and the export failed. On `73f1d1b`, rolling restarts with one- and ten-second outages refuse no write at all, every returning process keeps all its replicas, placement is balanced after every step and every acknowledged write is read back, so the gate passes and the [release dry run](#3-after-the-fix-73f1d1b) passed both outage lengths on GitHub's runners. An upgrade from the development snapshot `0aa1d76` to `73f1d1b` still keeps every write and replica but refuses writes for up to 4.3 s at the first step. Development snapshots do not promise compatibility with each other, so this is recorded as a risk, not a failure of the release gate. The P0 exit criterion, an upgrade from `v0.1` within the same bounds, stays open until a release exists to upgrade from.

## 1. The Gate

[`rolling-upgrade.py`](../../bench/product-path/README.md#rolling-upgrade-gate-rolling-upgradepy) starts a three-process cluster on the old binary, spreads one tenant over 32 tablets and runs six writers, each sending one sample every 20 ms to a process that is up. It then replaces the processes one at a time, followers first and the control-plane leader last:

1. Record the committed position of every replica on the process (the return-prefix baseline).
2. Take the process out of the writers' rotation and wait one second, like a load balancer's grace period.
3. Send `SIGTERM` (a planned departure) and wait for a clean exit.
4. Keep it down for `--down` seconds and start the new binary on the same data.
5. Put it back into the rotation once `/-/ready` answers. The step ends when every tablet has a leased primary and a caught-up secondary on two processes, the process holds replicas again and both roles are within one tablet across processes (`--balance final` checks the balance only after the last step, for an old binary that cannot rebalance).

It records refusal bursts (refusals less than a second apart) separately for each step's departure (removal until restart) and return (restart until the end of the step), the longest time without an acknowledgement, the slowest write, the errors, the leader, term and cluster version, each process's build and the [return-prefix audit](../../bench/product-path/return-prefix.md). It fails when a burst lasts more than one second, a step does not end within 120 s, the audit finds copied history or no evidence, the final placement is uneven, an acknowledged write is missing or the replica pairs differ. Unit tests in `test_rolling_upgrade.py` check the burst grouping, the windows, the placement checks and every failure reason.

`release.yml` now runs the gate with 1 s and 10 s outages from the newest earlier release (`tools/previous-release.sh` downloads its Linux archive and checks it against `SHA256SUMS`) to the new Linux binary, and publishes neither the image nor the release unless both pass. Before the first release the new binary replaces itself. CI runs the 10 s case from the newest release on every change once a release exists.

## 2. Results

Each row is one run of 2 to 3 minutes for 1 s outages and 4 to 5 minutes for 10 s outages. A cell gives the refused writes and the longest refusal burst in seconds.

| Run | Writes acked / refused | Follower 1: departure, return | Follower 2: departure, return | Leader: departure, return | Final primaries, secondaries | Gate |
| --- | ---: | --- | --- | --- | --- | --- |
| `8733260` rolling restart, 1 s | 5,546 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `8733260` rolling restart, 1 s | 5,956 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `0aa1d76` → `8733260`, 1 s | 3,317 / 66 | 15 (0.34), 6 (0.14) | 15 (0.25), 5 (0.12) | 25 (0.70), 0 | 11/11/10, 10/11/11 | Pass |
| `0aa1d76` → `8733260`, 1 s | 3,785 / 127 | 6 (0.21), 9 (0.11) | 36 (0.60), 39 (0.66) | 37 (0.41), 0 | 11/11/10, 10/11/11 | Pass |
| `8733260` rolling restart, 10 s | 18,971 / 1,261 | 0, 0 | 0, 0 | 6 (6.66), 722 (110.49) | 0/21/11, 0/11/21 | **Fail** |
| `8733260` rolling restart, 10 s | 19,294 / 1,467 | 0, 0 | 0, 0 | 5 (6.48), 645 (56.58) | 0/21/11, 0/11/21 | **Fail** |

- **Rolling restarts of `8733260` with 1 s outages** refused no write at all. The longest time without any acknowledgement was 0.56 s and the slowest write took 1.41 s. Each step ended 19 to 31 seconds after its `SIGTERM`, once redistribution had restored both roles. Leadership moved to node 2 in term 2 when node 1 stopped.
- **The upgrade from `0aa1d76`** refused writes only in short bursts of at most 0.7 s. Every departing process ran the old build, and each departure refused 6 to 37 writes (`primary lease unavailable`, `read lease revoked`, `RF=2 write placement unavailable`). The returns of the two followers, while old processes still held primaries, refused 5 to 39. The leader's return, with only new processes left, refused none, as did every step of the `8733260` rolling restarts. Both builds report release 0.1.0, peer protocol 1 and cluster versions 1, so the mixed cluster ran cluster version 1 throughout. `8733260` starts redistribution only once every process supports it, so after the last step node 1 held no primary (`[0, 22, 10]`) until redistribution evened both roles. The ledger found 14 and 30 visible points without an acknowledgement: writes whose refusal reached the client after the data had been stored, which the client must retry.
- **Returning processes kept their history**: in all four passing runs every returning process kept every replica it held (`enrollments_kept` 21 or 22, `enrollments_fresh` 0) and copied only the writes it missed, 51 to 406 rows per step, all counted as rejoin tail. No step copied a covered or earlier prefix.
- **Ten-second outages**: both followers' steps passed (no refusal, 22 of 22 replicas kept, 470 to 568 tail rows each). When the leader stopped, only 5 and 6 writes were refused before the restart, but from about 8 seconds after the `SIGTERM`, close enough together to form one burst of 6.5 to 6.7 seconds. After the restart, `secondary did not confirm a contiguous dual-disk prefix` continued for the rest of the run, 645 and 722 times. Node 1 never got a replica back (`[0, 21, 11]`), its repair counters stayed at zero, the export through it returned 503, and the replica check found a primary on node 2 whose durable position was one write ahead of its committed position (tablets 25 and 22). The two surviving processes logged `EpochSeqSpan requires epoch >= 1 and 1 <= start_seq <= end_seq` for those tablets. This matches the defect found in the review of planned leader stops: after a planned leadership handoff, an outage longer than the new leader's 7.1-second election silence leaves tablets stuck. A fix is in progress in the change that owns redistribution.

## 3. After the Fix (`73f1d1b`)

`73f1d1b` fences uncertain primary moves and recovers replicas through long rolling restarts ([planned return report](2026-12-13-planned-return.md)). The same probe ran serially on one cluster at a time.

| Run | Writes acked / refused | Follower 1: departure, return | Follower 2: departure, return | Leader: departure, return | Final primaries, secondaries | Gate |
| --- | ---: | --- | --- | --- | --- | --- |
| `73f1d1b` rolling restart, 1 s | 5,494 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `73f1d1b` rolling restart, 1 s | 5,011 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `73f1d1b` rolling restart, 10 s | 7,570 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `73f1d1b` rolling restart, 10 s | 7,625 / 0 | 0, 0 | 0, 0 | 0, 0 | 10/11/11, 11/11/10 | Pass |
| `0aa1d76` → `73f1d1b`, 1 s | 3,241 / 176 | 30 (2.48), 25 (1.86) | 54 (0.76), 43 (0.47) | 24 (0.27), 0 | 11/11/10, 10/11/11 | Fail |
| `0aa1d76` → `73f1d1b`, 10 s | 5,293 / 155 | 21 (0.43), 34 (0.62) | 21 (0.58), 54 (1.07) | 25 (0.44), 0 | 11/11/10, 10/11/11 | Fail |

- **Rolling restarts** refused nothing with either outage length. Every step ended 20 to 32 seconds after its `SIGTERM` with both roles within one tablet across processes, every returning process kept 22 of 22 replicas (`enrollments_fresh` 0) and copied only the writes it missed (82 to 638 rows, all rejoin tail), the ledger verified every acknowledged write with no unacknowledged visible point, and both copies of all 32 tablets matched. The longest time without an acknowledgement was 1.76 s with 1 s outages and 0.75 s with 10 s outages; the slowest write took 2.03 s.
- **A long planned leader stop**: `failover-probe.py <build> <dir> leader 20 stop --planned-gate` acknowledged 5,065 and 4,763 writes and refused none in two runs, with 32 matching pairs. On `8733260` the same command left tablets stuck in both runs.
- **The release dry run** `v0.1.0-dryrun6` on `73f1d1b` passed the 1 s and 10 s gate jobs on GitHub's Linux runners; `v0.1.0-dryrun5` on `f7782db`, before the fix, failed the 10 s job. The gate stops a release with this defect.
- **Mixed development snapshots**: in the upgrade from `0aa1d76`, the old node 2 took 618 ms to depart at the first step and the refusals of its departure and of its return as a new build ran together into one 4.33 s burst (`RF=2 write placement unavailable`, `read lease revoked`, `secondary did not confirm a contiguous dual-disk prefix`). With 10 s outages the second follower's return refused writes for 1.07 s. In both runs every returning process kept all its replicas, placement ended balanced and the ledger verified every acknowledged write; 36 and 37 visible points had no acknowledgement, writes whose refusal reached the client after the data was stored. On `8733260` the same 1 s upgrade stayed within 0.7 s. One unconfirmed explanation: `73f1d1b` accepts placement evidence from a build without redistribution only after the failure-detection interval. The [compatibility policy](../compatibility.md) binds releases from `v0.1` on, and the development snapshots support only matching revisions, so the release gate, which upgrades from the previous release, is the check that matters.

## 4. What It Does Not Cover

- **One host.** The three processes share a disk, a kernel and a clock. The gate checks the protocol, the formats and the handoffs, not network partitions, separate disks or clock drift.
- **No released baseline yet.** `0aa1d76`, `8733260` and `73f1d1b` all speak peer protocol 1 and run cluster version 1, so these runs do not exercise a cluster version raise. The three-process upgrade test in `tests/tablet_product/upgrade.rs` covers the raise with debug builds that act as the next release (`HOURWING_TEST_VERSIONS`). The release gate will exercise a real version change from `v0.1.0` on.
- **One run per mixed upgrade after the fix.** The two upgrades from `0aa1d76` to `73f1d1b` ran once each.
- **Sustained load only from six writers.** Wide tenants, long histories and query load during the upgrade are separate P0 items.

## 5. Reproduce

```bash
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
python3 -B bench/product-path/rolling-upgrade.py engine/target/release/hourwing engine/target/release/hourwing "$WORK" --down 1
python3 -B bench/product-path/rolling-upgrade.py "$PREVIOUS" engine/target/release/hourwing "$WORK" --down 10
```

Use an empty `WORK` for every run; it holds generated credentials. [`2026-12-13-rolling-upgrade.json`](2026-12-13-rolling-upgrade.json) holds each run's `rolling-upgrade.json`, including half-second buckets of acknowledged and attempted writes (the runs of Section 3 are the keys starting with `fixed-`), and the summaries of the two long leader stops under `failover_probe`.

## 6. W6 Recovery Under Sustained Load (2026-12-20)

- **Code**: W6 working build (release binary SHA-256 prefix `1d1f387d`, Rust `1.88.0`, `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`). Zero disk, WAL, manifest, or Raft-command format changes.
- **Environment**: Single Apple silicon (arm64) macOS host with 48 GiB memory, 3-process loopback RF=2 cluster (32 tablets) plus deterministic `SimCluster` harness. Single-host development evidence only; independent-host `M1-G7` formal acceptance remains deferred to Stage 2.
- **Verdict**: All four W6 criteria passed on the post-edit release binary: G6 `v3` simulation (`1,000 × 30`) reported `0` invariant violations and `0` harness errors; Raft Pre-Vote blocked isolated-follower term inflation while preserving failover; relative slow-disk evacuation moved all primaries off a stalled node in `5.87 s` and all secondaries in `40.6 s` with `10.4×` throughput recovery and `-93.7%` write P99 while the fault remained active (`2,459 / 2,459` acked points verified); and sustained-write rolling restarts with `--down 1` and `--down 10` both refused `0` writes (`longest_burst_s = 0.0 s < 1 s`).

### 6.1 G6 Simulation Matrix `v3`

`hourwing-cluster/tests/g6_seed_matrix.rs` preserves `v1` and `v2` unchanged and adds `Profile::V3` (`HOURWING_G6_PROFILE=v3`), exercising three additional recovery operations in `sim_harness.rs`:

- `planned_stop`: revokes primary leases via `confirm_lease_revoked` and promotes surviving replicas immediately (`dt = 0`, no 8 s timeout wait).
- `short_stop_return`: reopens the preserved local disk, rejoins as secondary via `rejoin_secondary`, and strictly asserts `ReturnPrefixPreserved` (zero pre-stop sequences re-copied; only missing tail transferred).
- `long_stop_backfill`: advances simulated time `305 s` past the dead-node delay while keeping surviving leases alive, completes full interim backfill while the stopped node stays offline, and asserts `LongStopInterimBackfillComplete`.

| Profile | Matrix | Elapsed | Acked samples | Invariant violations / Harness errors | Key effective ops |
| --- | --- | ---: | ---: | ---: | --- |
| `v3` (full) | 1,000 seeds × 30 steps | 335.7 s | 13,447 | 0 / 0 | `planned_stop: 759`, `short_stop_return: 205`, `long_stop_backfill: 552`, `reclaim_donors: 230`, `retry_write: 2,410`, `strong_read: 3,098`, `stale_router_write: 1,497` (`497` rejected), `migrate: 1,076`, `crash_failover: 936`, `crash_with_voter: 247`, `isolate_leader: 553`, `isolate_follower: 414`, `cut_leader_link: 275` |
| `v2` (regression) | 32 seeds × 20 steps | — | — | 0 / 0 | Unchanged baseline profile |
| `v1` (regression) | 32 seeds × 20 steps | — | 338 | 0 / 0 | Unchanged baseline profile |

In the `1,000 × 30` `v3` run, peak simulated disk stayed bounded (`max_disk_bytes = 42,227`, `max_disk_inodes = 63`). Default CI runs `g6_v3_planned_stop_short_return_long_backfill` (`32 × 30`).

### 6.2 Raft Pre-Vote

- Enabled `openraft` `enable_pre_vote: Some(true)` in both `SocketControlPlane` and `OpenRaftCluster`.
- Added side-effect-free `peer_rpc::PRE_VOTE` (`35`), dispatched via `raft.pre_vote(req)` without touching `ContactLog`. For rolling-upgrade compatibility with older peers that do not implement method `35`, `SocketConnection::pre_vote` falls back to granting the pre-vote on `unknown peer RPC method` / `unknown Raft RPC`.
- Unit test `pre_vote_blocks_term_inflation_from_isolated_follower_and_allows_real_failover` verifies that an isolated follower does not inflate cluster term or disrupt a healthy leader, and that real leader failure still completes failover cleanly.

### 6.3 Relative Slow-Disk Detection and Bounded Evacuation

- Storage heartbeats attach an optional `StoragePresence.sync_health` (`SyncHealthReport`, backward-compatible serde default) summarizing per-window `DATA_SYNC` / `FULL_SYNC` latency deltas from `hourwing-faultfs`.
- `SlowDiskMonitor` on the control-plane leader marks a node suspect after `>= 3` consecutive windows with `avg_ms >= max(35 ms, 3× peer_median)` only while `>= 2` healthy peers remain (rejecting single spikes and cluster-wide slowdowns), with healthy-window hysteresis and exponential idle cooldown to suppress flapping.
- `Transfer::choose_with_slow` reuses existing `CpRequest::BeginRebalance` (no new Raft commands): Priority 1 zero-copy primary handoff off suspect nodes (`<= 16` per pass), Priority 2 bounded secondary evacuation onto healthy spares (`<= 4` per pass, retaining donors until verified), Priority 3 normal rebalance once recovered. Live state is exposed at `raft.slow_disk` in `/api/v1/status/cluster`.

Live 3-process release run (`1d1f387d`, 32 tablets, 4 writers × 8 series, `85 ms` injected sync delay on node 1 via test-only `HOURWING_TEST_SYNC_DELAY_FILE`):

| Phase | Placement (primaries / secondaries) | Ack rate | Write p50 | Write p99 | Errors |
| --- | --- | ---: | ---: | ---: | ---: |
| Healthy baseline | `11/11/10`, `10/11/11` | 39.36 req/s | 68.03 ms | 137.42 ms | 0 |
| Node 1 stalled (`85 ms`), before evacuation | `11/11/10`, `10/11/11` | 5.14 req/s | 676.38 ms | 1,380.06 ms | 0 |
| Evacuated (node 1 still stalled at `85 ms`) | `0/22/10`, `0/10/22` | **53.61 req/s (10.4×)** | **43.06 ms** | **86.40 ms (−93.7%)** | 0 |

- **Time to zero primaries on node 1**: `5.87 s`.
- **Time to full evacuation** (`suspect_nodes: [1]`, `migrations_triggered: 7`): `40.6 s`.
- **Time to rebalance back to `11/11/10`, `10/11/11` after clearing fault**: `27.01 s`.
- **Readback ledger**: `2,459 / 2,459` acknowledged points verified (`0` missing).
- Automated regression test: `w6_slow_disk_evacuates_primaries_and_secondaries_under_writes_with_zero_acked_loss` in `engine/crates/hourwing/tests/tablet_product/recovery.rs`.

### 6.4 Sustained-Write Rolling Restart (`rolling-upgrade.py`)

| Run (`1d1f387d`) | Writes acked / refused | Longest refusal burst | Longest gap without ACK | Slowest write | Enrollments kept / fresh per step | Final placement | Pairs matched / Ledger |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| Rolling restart, `--down 1` | 7,176 / 0 | 0.0 s | 0.39 s | 0.61 s | 22/0, 22/0, 22/0 | `10/11/11`, `11/11/10` | 32/32, `7,176` verified (`0` unacked visible) |
| Rolling restart, `--down 10` | 9,256 / 0 | 0.0 s | 0.36 s | 0.70 s | 22/0, 22/0, 22/0 | `10/11/11`, `11/11/10` | 32/32, `9,256` verified (`0` unacked visible) |

All three steps in both runs copied only missed rejoin-tail rows (`0` covered or prior-prefix rows copied) and exited with `failures: []`.
