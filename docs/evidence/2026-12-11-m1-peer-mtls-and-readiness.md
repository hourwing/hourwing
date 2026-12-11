# M1 Peer RPC Mutual TLS and the Readiness Gate

- **Date**: 2026-12-11
- **Code**: working tree on top of `448fe50` with the part format version 2 codec, the legacy-engine removal, the label index, peer mutual TLS and the readiness gate (uncommitted when measured). The baseline binary is the label index build from the [query latency report](2026-12-11-m1-label-index-query-latency.md), which authenticates peers with a shared key. The two binaries differ only in peer RPC transport and readiness.
- **Environment**: Apple silicon (arm64) macOS 26.6 laptop with 48 GiB of memory and other workloads running, loopback 3-process RF=2 product cluster, 32 tablets, `--threads 4` per node. Compare these numbers only with each other.
- **Verdict**: TLS 1.3 with client certificates kept every request bound to a certificate identity. Over six interleaved ingest pairs in two sessions, TLS throughput was within run-to-run noise of the shared key (1.4% lower by mean, 0.9% higher by median), and query latency and answers did not change. After a restart, the shared-key build answered `/-/ready` about 9.2 seconds before writes succeeded and refused 2,203–2,316 writes in that window. The gated build became ready when writes became possible and refused none.

## 1. What Changed

- **Peer identities**: `hourwing cert --out DIR` creates a per-cluster ECDSA P-256 CA and one certificate for each storage node (`node-N.hourwing`, server and client) and one shared gateway certificate (`gateway.hourwing`, client only). Each process loads only its own directory with `--peer-tls-dir`, which replaces `--tablet-peer-key-file`.
- **Transport**: every peer connection is TLS 1.3 with a mandatory client certificate from the cluster CA. A client checks that it reached `node-<target>`. A server takes the caller's identity from the verified certificate, so frames (`HWPEER03`: magic, method, length, body) no longer carry a secret, a sender or a target. Gateways can still call only client and status methods. Session tickets and resumption are disabled, so pooled connections never hold unread bytes.
- **Readiness**: in product mode, `/-/ready` answers 200 only after the process has seen every tablet served by a healthy primary with a valid lease. The gate latches once passed. Storage health and catalog reachability are still checked on every probe.
- **Client listener**: without `require_route_key`, a process exits at startup when `--listen` resolves to an address outside loopback, unless it runs with `--allow-anonymous`. The check runs once, before the process binds any port.
- **Dependencies**: `serde_json` 1.0.157 (fixes `RUSTSEC-2026-0649` and `RUSTSEC-2026-0650`), and `rustls` 0.23 with the *ring* provider, `tokio-rustls` 0.26 and `rcgen` 0.14. `chrono` remains through `openraft` 0.9 (see [`SECURITY.md`](../../SECURITY.md)).

## 2. Security Checks

The peer RPC tests start a TLS server as node 2 and check each case:

| Client | Expected | Result |
| --- | --- | --- |
| Node 1, node 3, gateway with this cluster's certificates | Handler sees the certificate identity (1, 3, gateway) on fresh and pooled connections | Pass |
| Node 1 dialing "node 3" at node 2's address | Client rejects the server certificate | Pass |
| Valid certificate from another cluster CA | Handshake fails | Pass |
| TLS client without a certificate | Handshake fails | Pass |
| Foreign certificate offered to this cluster | Handshake fails | Pass |
| Cleartext frame with the old magic | Never answered | Pass |
| Gateway calling Raft or replication methods | Connection closed without a handler call | Pass |

At startup, a process refuses a certificate that does not chain to its `ca.pem` or does not name exactly its own identity, for example node 1 started with `node-2/` or with `gateway/`.

A unit test checks the client listener rule: loopback IPv4 and IPv6 listeners start in relaxed mode, while `0.0.0.0`, a private address and `[::]` start only with strict authentication or `--allow-anonymous`. The quickstart test starts the gateway entrypoint on `0.0.0.0` without the opt-in and expects `refusing anonymous HTTP access`.

## 3. Ingest A/B

Two sessions on the same 1M-series corpus as the query latency report (40M samples, 20 targets, 40 rounds, `replay --concurrency 32` through node 1), each run into fresh data directories. Session 1 alternated three pairs. Session 2 interleaved three runs per binary (key, TLS, TLS-64, TLS, TLS-64, key, TLS-64, key, TLS). TLS-64 differs from TLS only in keeping up to 64 instead of 16 idle connections per peer.

| Session | Binary | Acked samples/s | Write p50 (ms) | Write p99 (ms) | Settle (s) | Peak RSS, sum of 3 nodes (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Shared key | 510,399 / 554,859 / 505,599 | 105.9 / 96.0 / 106.8 | 694.8 / 665.1 / 738.7 | 116.7 / 122.7 / 119.7 | 5,508 / 5,422 / 5,558 |
| 1 | TLS | 503,923 / 487,625 / 517,168 | 108.1 / 108.5 / 104.5 | 711.7 / 757.9 / 691.7 | 115.7 / 119.7 / 122.7 | 5,844 / 5,893 / 5,493 |
| 2 | Shared key | 516,036 / 516,608 / 524,361 | 105.2 / 105.2 / 103.4 | 701.8 / 687.1 / 693.6 | 112.9 / 115.9 / 117.9 | 6,130 / 6,013 / 6,315 |
| 2 | TLS | 527,103 / 524,515 / 524,356 | 102.6 / 104.1 / 103.1 | 691.1 / 705.1 / 702.1 | 115.9 / 116.9 / 117.9 | 6,017 / 6,499 / 5,886 |
| 2 | TLS-64 | 531,870 / 515,930 / 529,348 | 101.7 / 105.9 / 101.4 | 673.0 / 676.3 / 674.2 | 116.9 / 112.9 / 118.0 | 6,038 / 5,705 / 6,299 |

- Against the shared key, TLS mean throughput was 4.0% lower in session 1 (502,905 against 523,619) and 1.2% higher in session 2 (525,325 against 519,002). Over all six pairs, TLS was 1.4% lower by mean and 0.9% higher by median. Any TLS cost is below the run-to-run noise of this laptop, where all three nodes share one CPU.
- Write p50 and p99 ranges overlapped between TLS and the shared key in both sessions.
- Peak RSS with TLS was 4.5% higher in session 1 and 0.3% lower in session 2. Every binary ran about 650 MiB higher in session 2, and earlier runs of a single binary varied by up to 1.3 GiB, so these runs do not resolve a TLS memory cost. Each accepted peer connection holds a 64 KiB read buffer in front of TLS plus the rustls record buffers.
- Both sessions ran below the 557k–581k samples/s of the query latency report, because this host carried more load during these runs.

### Idle Connection Pool

A process keeps up to 16 idle connections per peer and closes any connection checked in beyond that. During one more ingest per pool size, `lsof` sampled the established peer connections once per second:

| Idle pool per peer | Open peer connections, whole cluster | New connections after warm-up | Distinct connections | Acked samples/s |
| --- | ---: | ---: | ---: | ---: |
| 16 | 61–97 | 2,596 in 91.6 s | 2,664 | 513,620 |
| 64 | 94–119 | 32 in 90.2 s | 126 | 507,549 |

- With the larger pool, the cluster held about 16–20 connections per process and peer, so the 16-connection pool closed and reopened connections throughout the ingest and paid a TLS handshake for each. The sampler misses connections that open and close between samples, so 28 handshakes per second is a lower bound.
- The 64-connection pool removed the churn without changing throughput: 0.1% higher by mean than the 16-connection pool in session 2, and 0.2% lower including the sampled runs. Its write p99 was 673–676 ms in session 2 but 711 ms in the sampled run, against 677 ms for the sampled 16-connection run. On the session 1 data, its query latency matched the shared key in alternating runs (overall p99 51.9 and 48.4 ms against 49.7 and 48.5 ms), with identical answer hashes.
- The pool stays at 16. An idle connection holds one of the server's 512 socket permits until the 30-second idle timeout, and Raft opens a new connection for every call. With 64 idle connections per peer, eight client processes, for example two storage peers and six gateways, could fill that limit and stall Raft. Multiplexing peer RPC over a few long-lived connections removes both the churn and this limit.

## 4. Query A/B

Both binaries served the shared-key arm's third ingest directory, alternating key, TLS, key, TLS. The 7-query dashboard mix ran at 40 QPS for 60 seconds after 10 seconds of warmup, as in the query latency report.

| Run | Overall p50 (ms) | Overall p99 (ms) | Statuses | Peak RSS per node (MiB) |
| --- | ---: | ---: | --- | --- |
| Shared key 1 | 21.5 | 60.9 | 2,400 × 200 | 524 / 347 / 288 |
| TLS 1 | 21.7 | 59.1 | 2,400 × 200 | 528 / 348 / 300 |
| Shared key 2 | 21.6 | 60.4 | 2,400 × 200 | 527 / 346 / 297 |
| TLS 2 | 21.4 | 51.3 | 2,400 × 200 | 524 / 349 / 298 |

For each query, the canonical answer hash was identical in all four runs and equal to the 1M-series hashes in the query latency report. The p99 here is higher than that report's 34.1 ms for both binaries, again because of host load.

## 5. Readiness After a Restart

The shared-key build's `/-/ready` answered 200 as soon as storage was healthy and the catalog was reachable. Until its first leader change, a cluster stays at Raft term 1, and its leader skips the post-election lease silence. Writes in the first 30 ms after ready could still fail there, because the first lease heartbeats had not arrived. From term 2 on, every leader start, including a restart in which the old leader resumes, must wait out the silence window before it grants a primary lease. Any failover of the control-plane leader moves a cluster to term 2, so this applies to nearly every production restart. The window is the 3-second election timeout plus the 6-second lease, widened for 1% clock drift: about 9.2 seconds.

**Method**: a copy of a 1M-series data directory at term 2, restarted four times by each build, alternating. `query-latency.py restart` polls `/-/ready` on all three nodes every 20 ms. After every node answers 200, it writes 256 new series through node 1 in a loop for 3 seconds, then until the first HTTP 204.

| Build | Ready (s) | First 204 (s) | Writes after ready |
| --- | --- | --- | --- |
| Shared key | 2.16 / 2.24 / 2.15 / 2.45 | 11.36 / 11.46 / 11.36 / 11.66 | 2,288 / 2,203 / 2,316 / 2,254 × 503, then 1 × 204 |
| Readiness gate | 12.20 / 12.11 / 13.18 / 12.27 | 12.25 / 12.16 / 13.24 / 12.33 | 64 / 66 / 65 / 68 × 204, no errors |

The 503 responses read `storage partition … is temporarily unavailable`. To check whether the gate delays availability, a second probe wrote from launch rather than from ready, twice per build:

| Build | Ready (s) | First 204 (s) | Writes before ready | Writes after ready |
| --- | --- | --- | --- | --- |
| Shared key | 2.38 / 2.24 | 11.61 / 11.46 | refused connections only | 605 / 594 × 503, then 36 × 204 |
| Readiness gate | 11.44 / 11.37 | 11.43 / 11.35 | refused connections, 585 / 580 × 503, 1 × 204 | 36 / 35 × 204 |

- Under write traffic, the gated build became ready 13–14 ms after its first successful write, which is within one poll. Write availability itself did not change: about 11.4–11.6 seconds after launch for both builds.
- Without write traffic, readiness came up to about 1 second later. A write renews its primary's lease as part of the request, but an idle primary renews only on its 1-second heartbeat.
- On a cluster still at term 1, the gated build was ready 0.5–0.6 seconds later than the shared-key build (3.05 / 3.15 s against 2.54 / 2.54 s, 0.5 s polling, from the restarts of the query runs above). That is the wait for the first lease heartbeat.
- The gate latches, so a failover of single tablets after startup leaves every process ready and returns HTTP 503 only for writes to the affected tablets until the new primary holds its lease.

## 6. Limits and Follow-Ups

- **No revocation**: a leaked key requires a new CA and identities followed by a restart of every process. Rotating one identity from the same CA works without restarting the others, but does not invalidate the old certificate.
- **Connection churn**: votes, appends and snapshots go through `call_async`, which opens one TLS connection per call, and under ingest the 16-connection idle pool reopens at least 28 connections per second (section 3). Neither cost showed in throughput on loopback, where a handshake is cheap. On a real network each new connection adds round trips. Multiplexing peer RPC over a few long-lived connections per peer removes both.
- **The *ring* provider has no post-quantum key exchange** and rustls 0.23.48 marks it deprecated. It keeps the build free of a C crypto library. Peer links must stay on private networks either way.
- **Wire and flag compatibility**: TLS builds cannot talk to shared-key builds, so upgrading requires a full-cluster restart. Data directories reopen unchanged. Deployments that served the relaxed policy beyond loopback must enable strict authentication or add `--allow-anonymous` (see [`SECURITY.md`](../../SECURITY.md)).
- **Binaries**: the session 1 TLS binary, also used for the restarts, predates two later edits that change only the order and text of startup certificate errors. The session 2 TLS binary has the same code as a rebuild of the final peer transport and readiness code (identical `__TEXT` and `__DATA_CONST` segments). The final tree adds only the startup check of the client listener.

## 7. Artifacts

Receipts are in the local run directory `<bench-dir>`: `tls-ab-*/ingest.json` (session 1), `pool-ab-*/ingest.json` (session 2), `churn-t16*` and `churn-t64*` (sampled ingests), `tls-ab-b3/query-*.json` and `rs-term2/restart-*.json`.

| Artifact | SHA-256 |
| --- | --- |
| 1M corpus `payloads.bin` | `ae071348131f36cab45f9ad320b5f0cfd94d9f7b60a2c470271eabb79003f38a` |
| Shared-key `hourwing` (macOS arm64 release) | `587f96470933343a029f735e6640053deededb180abddaf934c6ea413cab4b26` |
| TLS `hourwing`, session 1 | `60d56e9f41c2a3c481b42434e2d360ad8a7a3ea6a768fc27864a7e1cc49e01f9` |
| TLS `hourwing`, session 2 | `6b714415411e11793626803fd45d30400c225369c0aaa353b7cd8c938715e327` |
| TLS-64 `hourwing`, session 2 (not adopted) | `c3d12fb33dfcf71259805d8bee9080c43ecc7e905c6f4fb8c5c4d14d45c51d0b` |
| `hourwing-loadgen` | `585bcf66463845c6371a24eebb86c25b473ae2b9e337ab7e0ece593cc85f3aa6` |
