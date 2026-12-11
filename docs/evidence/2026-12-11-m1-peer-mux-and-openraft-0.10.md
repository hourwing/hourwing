# M1 Peer RPC Multiplexing and OpenRaft 0.10

- **Date**: 2026-12-11
- **Code**: working tree on top of `448fe50` with all earlier 2026-12-11 changes, uncommitted when measured. The baseline binary is the final build of the [peer mutual TLS report](2026-12-11-m1-peer-mtls-and-readiness.md): `openraft` 0.9.26 and `HWPEER03` frames with a 16-connection idle pool. The candidate adds the multiplexed transport (`HWPEER04`) and `openraft` 0.10.2.
- **Environment**: Apple silicon (arm64) macOS 26.6 laptop with 48 GiB of memory and other workloads running (load average about 9–13), loopback 3-process RF=2 product cluster, 32 tablets, `--threads 4` per node. Compare these numbers only with each other.
- **Verdict**: Both changes ship. During a 1M-series ingest the cluster used 8 long-lived peer connections instead of opening 2,664, and spent 5.4% less CPU per sample. Ingest throughput was 2.4% lower by median over five interleaved pairs. Query latency, answers and restart readiness did not change. Raft state written by 0.9 opens unchanged, the durable store passes openraft's storage test suite, and `chrono` is gone from the dependency tree.

## 1. What Changed

### Peer transport (`HWPEER04`)

- **Two lanes per peer**: a process keeps one client connection per peer for Raft and control-plane calls (vote, append, snapshot, routing, route creation, lease heartbeat, status) and one for data-plane calls (primary writes, replication, reads, verification, rebuild, metadata). A saturated data plane never queues an election or a lease heartbeat behind its bodies. A runtime with two threads (`hourwing-peer-io`) drives all client connections of a process.
- **Frames**: after the preface `HWPEER04`, a connection carries frames `stream:u32 kind:u8 len:u32 payload` of seven kinds: request, reply, data, cancel, grant, ping and pong. Writers interleave bodies in 64 KiB chunks and gather up to 256 KiB per write.
- **Admission**: a server decides on each stream without waiting. A call it cannot take gets `peer busy: lane is full` on its stream, and the connection stays open; the previous server closed it. Buffered request bodies count against per-lane budgets shared by all connections: 256 MiB for Raft, 64 MiB for other control calls and 512 MiB for data calls. A primary write keeps its own 192 MiB budget and four decoders, announces its length first and sends its body only after the server grants the memory.
- **Cancellation**: a caller that times out or is dropped sends a cancel. A primary write is cancelled at every stage, including while its handler runs. Other calls lose their reply.
- **Liveness**: a client pings every second, and a connection that receives nothing for 8 seconds fails all of its streams at once. A server closes a connection when a whole frame takes longer than 30 seconds. Idempotent calls (routing, heartbeat, reads, verification and status) are sent once more when their connection is lost.
- **Unchanged**: body limits (96 MiB for snapshots, primary writes, replication and reads, 8 MiB for other calls), deadlines (4 s for control calls, 10 s for data calls, 17 s on the server and 18 s on the client for primary writes), 512 open sockets and 128 concurrent handshakes per server, and the certificate rules of the TLS report.

### OpenRaft 0.10.2

- **Dependencies**: `openraft` 0.10.2 with `openraft-rt-tokio`. `chrono` (`RUSTSEC-2026-0543`), `clap`, `byte-unit` and `futures`, which only `openraft` 0.9 used, are no longer in the lock file.
- **Storage**: a voter still keeps its log, vote, committed log ID, state machine and current snapshot in one durable JSON image, replaced atomically. Appends report completion only after the image is on disk, and applies write one image per batch before answering their clients.
- **Network**: each Raft call runs within openraft's soft deadline, three quarters of the hard one. A full snapshot travels as one `SNAPSHOT` request (a JSON header with vote and metadata, then the snapshot bytes) instead of 1 MiB chunks, so it must arrive within 7.5 seconds of the 10-second install timeout and is limited to 96 MiB. Append replies no longer carry the follower's conflict hint, so a leader searches for the match point itself. The retry backoff stays at 150 ms.
- **Leadership on restart**: a former leader no longer resumes in its old term. It campaigns in a higher term at startup (openraft leader restore). Pre-vote, new in 0.10, stays off.
- **State format**: the 0.10 image no longer stores the snapshot counter and snapshot IDs. A 0.10 build reads 0.9 images as they are, and a 0.9 build refuses a 0.10 image.

## 2. Correctness Checks

- **Workspace**: `cargo test --workspace` ran 63 suites with 570 tests and no failures. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean, and `cargo tree -i chrono` matches no package.
- **Storage suite**: `durable_store_passes_the_openraft_storage_suite` runs `openraft::testing::log::Suite` against the durable store.
- **0.9 state**: `voter_state_written_by_openraft_0_9_opens_and_restarts_raft` loads `testdata/openraft-0.9-raft-state.json`, written by a 0.9 voter after 20 route keys (snapshot at index 15, log purged through 15, entries 16–22). It checks the vote, committed and purged log IDs, log and catalog, installs the 0.9 snapshot image on a fresh 0.10 state machine, starts a 0.10 Raft on the store, waits until it has applied index 22, builds a 0.10 snapshot and reopens the rewritten image.
- **Upgrading a cluster**: a copy of the three data directories of that 0.9 cluster started twice with the final build. It became ready in 12.2 and 10.1 seconds at terms 3 and 4, and each of the 20 tenants' series was found by a read through a different node. The snapshot stayed at index 15 and each new term appended one blank entry (log 16–23, then 16–24). A 0.9 build then refused the upgraded state with `missing field snapshot_idx` and exited.
- **Peer RPC**: 15 tests cover one connection per lane under concurrent calls, chunk interleaving, bodies parked until their grant, busy answers on a full lane while other methods and Raft proceed, primary bodies waiting for memory without blocking their connection, cancellation of a running primary write, keepalive failure of a silent peer, replacement of a lost connection, oversized frames failing before they are sent, closing a stalled connection, the gateway method allowlist and certificate-bound identities. Six consecutive runs passed.
- **Quickstart**: `deploy/docker-compose/test_quickstart.py` passed with the final build.

## 3. Peer Connections

During one 1M-series ingest per transport, `lsof` sampled the established client ends of peer connections once per second for 100 seconds:

| Transport | Open after the first 10 s | Opened after the first 10 s | Distinct connections | Acked samples/s |
| --- | ---: | ---: | ---: | ---: |
| `HWPEER03`, 16-connection idle pool | 61–97 | 2,557 | 2,664 | 513,620 |
| `HWPEER04` | 4–8 | 4 | 8 | 538,906 |

- Four connections opened in the first 2 seconds and four more at about 12 seconds, after the cluster became ready and writes began. None closed or opened after that.
- A 3-process cluster needs at most 12 client connections with `HWPEER04`, two per process and peer. This run used 8, because not every process calls every peer on both lanes.
- A client process now holds at most two of a server's 512 socket permits, instead of up to 16 idle connections plus one per Raft call in flight, so many more gateways can connect before Raft competes for permits.
- The two ingests ran an hour apart and are not paired, so their throughput is not a comparison. Section 4 compares throughput.

## 4. Ingest A/B

Each run ingested the 1M-series corpus of the earlier reports (40M samples, 20 targets, 40 rounds, `replay --concurrency 32` through node 1) into fresh data directories. Session 1 ran baseline, multiplexed, multiplexed, baseline, baseline, multiplexed. Session 2 ran baseline, multiplexed, multiplexed without grant, multiplexed without grant, multiplexed, baseline, and recorded each node's user plus system CPU seconds over the whole run (ingest and settle). "Without grant" sends primary-write bodies at once instead of waiting for the server's grant, an experiment switch in that binary only.

| Session | Build | Acked samples/s | Write p50 (ms) | Write p99 (ms) | CPU µs/sample, 3 nodes | Peak RSS, sum of 3 nodes (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Baseline | 543,903 / 544,900 / 529,157 | 99.7 / 99.4 / 101.9 | 674.8 / 673.5 / 691.8 | — | 8,364 / 8,164 / 8,844 |
| 1 | Multiplexed | 535,097 / 530,866 / 493,269 | 101.6 / 102.3 / 108.8 | 675.0 / 704.1 / 657.9 | — | 9,424 / 9,056 / 6,331 |
| 2 | Baseline | 555,868 / 536,186 | 95.8 / 101.4 | 690.9 / 680.1 | 4.41 / 4.50 | 6,174 / 6,457 |
| 2 | Multiplexed | 530,419 / 536,194 | 101.6 / 101.0 | 702.9 / 679.1 | 4.22 / 4.22 | 6,711 / 6,378 |
| 2 | Multiplexed without grant | 447,564 / 526,145 | 123.2 / 104.1 | 677.4 / 680.9 | 4.25 / 4.26 | 6,030 / 6,965 |

- Over the five pairs, the multiplexed build was 2.4% lower by median (530,866 against 543,903 samples/s) and 3.1% lower by mean (525,169 against 542,003). It was lower in four pairs and equal in one. Its write p50 was 1.9 ms higher by median, and the write p99 ranges overlapped.
- It spent 5.4% less CPU per sample (4.22 against 4.46 µs). Likely reasons: the baseline reopened TLS connections throughout the ingest and wrote each call with its own system calls, while multiplexed writers batch the frames of many calls into one write.
- The replay keeps 32 requests in flight, so its throughput follows write latency. A likely reason for the small loss: on loopback a TLS handshake costs almost nothing, while the hand-offs between caller threads and connection tasks add a little latency to every call. The gains of the new transport, no handshake per Raft call and no idle pool holding server permits, grow on a real network.
- Not waiting for the grant did not help: 447,564 and 526,145 samples/s at the same CPU per sample. The grant stays, because it keeps bodies the server cannot admit off the wire and out of its memory.
- Peak RSS showed no difference beyond run-to-run noise: every build ran about 2 GiB higher in session 1 than in session 2.

## 5. Query A/B

Each build served its own copy of the same ingest directory, the shared-key arm's third ingest from the TLS report, in the order baseline, final, final, baseline. The 7-query dashboard mix ran at 40 QPS for 60 seconds after 10 seconds of warmup.

| Run | Overall p50 (ms) | Overall p99 (ms) | Statuses | CPU seconds, 3 nodes | Ready (s) |
| --- | ---: | ---: | --- | ---: | ---: |
| Baseline 1 | 21.7 | 60.4 | 2,400 × 200 | 104.6 | 3.06 |
| Final 1 | 21.6 | 67.7 | 2,400 × 200 | 105.3 | 13.65 |
| Final 2 | 21.3 | 47.8 | 2,400 × 200 | 103.8 | 12.64 |
| Baseline 2 | 21.5 | 50.0 | 2,400 × 200 | 104.1 | 3.04 |

- Every query's answer hash was identical in all four runs and equal to the shared-key and TLS runs on the same data in the TLS report.
- Overall p99 varied as much between runs of one build as between builds. The TLS report measured 48.4–60.9 ms on the same data. Per-query p50 differed by at most 0.4 ms.
- The data set was still at Raft term 1. The baseline's leader resumed in term 1, which skips the post-election silence window, and was ready after about 3 seconds. The final build's leader campaigns in a higher term, so it waited out the window (section 6).

## 6. Restart Readiness

Each build restarted its own copy of the 1M-series cluster at Raft term 2 from the TLS report, written by the 0.9 build, two rounds per run in the order baseline, final, final, baseline. `query-latency.py restart` polls `/-/ready` on all nodes every 20 ms and, once all answer 200, writes 256 new series through node 1 for 3 seconds and then until the first HTTP 204.

| Build | Ready (s) | First 204 (s) | Writes after ready | Raft term after start |
| --- | --- | --- | --- | --- |
| Baseline | 12.30 / 12.12 / 12.16 / 12.87 | 12.36 / 12.17 / 12.24 / 12.94 | 44–63 × 204, no errors | 2 / 2 / 2 / 2 |
| Final | 13.09 / 12.40 / 12.40 / 12.44 | 13.14 / 12.44 / 12.47 / 12.50 | 49–63 × 204, no errors | 4 / 6 / 8 / 10 |

- No write failed after readiness with either build. The first final-build start, which also upgraded the 0.9 state, took 0.8 seconds longer. Later starts were within 0.5 seconds of the baseline.
- Each final-build restart advanced the term by two. That fits a first election that starts before the other processes listen, followed by one that wins.
- From term 2 on, both builds wait out the silence window after every leader start, so production restarts keep their timing. Only a cluster that never changed leader now waits about 9.2 seconds longer after a restart than before.

## 7. Limits and Follow-Ups

- **Upgrades restart the whole cluster**: `HWPEER04` cannot talk to `HWPEER03`, and 0.9 and 0.10 voters do not form one cluster. Raft state, WAL and parts reopen unchanged. Downgrades are not supported once a 0.10 build has written its Raft state.
- **Snapshots travel whole**: one RPC of at most 96 MiB that must arrive within 7.5 seconds. A control-plane snapshot holds only the catalog. The whole Raft state of the 1M-series cluster, its catalog of 32 tablets plus the log, was 19.5 KB.
- **Conflict hint**: without the follower's hint, a lagging follower costs the leader a search over the log after the last snapshot. The leader snapshots every 16 entries, so the search is short.
- **Pre-vote**: a node that was partitioned and campaigned in higher terms still forces an election when it returns, and every new term costs about 9.2 seconds of lease silence. Implementing openraft 0.10's pre-vote RPC would avoid that. It is not implemented and stays off, as in 0.9.
- **Loopback only**: all three processes shared one laptop. The formal three-host run measures the transport over a real network.

## 8. Artifacts

Receipts are in the local run directory `<bench-dir>`: `churn-t16*` and `churn-mux*` (sampled ingests), `mux-ab-*/ingest.json` (session 1), `grant-ab-*/ingest.json` (session 2), `qa-base/query-*.json` and `qa-final/query-*.json` (queries), `rr-base/restart-*.json` and `rr-final/restart-*.json` (restarts), and `up-final/upgrade.jsonl` (upgrade and downgrade).

| Artifact | SHA-256 |
| --- | --- |
| 1M corpus `payloads.bin` | `ae071348131f36cab45f9ad320b5f0cfd94d9f7b60a2c470271eabb79003f38a` |
| Baseline `hourwing` (`openraft` 0.9.26, `HWPEER03`; macOS arm64 release) | `2d3bfba6a8cb693ef3309a1473f829535fd030c96a6c7c543a4e0d5689bc1f3a` |
| Multiplexed `hourwing`, sampled ingest and session 1 | `0b8a5dc433ca88c4f36a2974f97c238dc8bf879acbcf320d9ff266ee84d1f8f6` |
| Multiplexed `hourwing` with the grant switch, session 2 (switch not adopted) | `625ed564447b83b3a740abab08135d4a4ccc48be03bdd2a159067a4754b23e6c` |
| Final `hourwing`, queries, restarts and upgrade | `6a0075a07901d9ef409a5213a5964b0e4a35be9295914196aadde183ab60f6ee` |
| `hourwing-loadgen` | `585bcf66463845c6371a24eebb86c25b473ae2b9e337ab7e0ece593cc85f3aa6` |

The final binary's `__text` and `__const` sections are identical to the session 1 binary. The source changed in between only in comments.
