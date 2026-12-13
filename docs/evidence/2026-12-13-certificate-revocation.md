# Peer Certificate Revocation

- **Date**: 2026-12-13
- **Code**: working tree on top of `faa9daa`, uncommitted when measured. Release binary with SHA-256 prefix `91715b29`. Receipts: [`2026-12-13-certificate-revocation.json`](2026-12-13-certificate-revocation.json).
- **Environment**: Apple silicon (arm64) macOS laptop with other workloads running, loopback only. Three storage processes and a gateway share one disk and kernel. Times are functional measurements, not capacity figures.
- **Verdict**: Ships. In each of two runs, revoking the gateway's certificate while six writers ran cut the gateway off within 0.8 s: no write through it succeeded afterwards, and no write through the storage processes failed. Revoking a storage node's certificate cut it off within 0.6 s and moved its tablets to the other two nodes 8.2 s after the revocation, as after a crash. Replacement identities served without restarting anything else, every acknowledged write was read back and both copies of every tablet agreed. A leaked node or gateway key no longer requires a new CA and a restart of every process.

## 1. What Changed

- **Revocation list**: `hourwing cert --out DIR --revoke node-N|gateway|CERT_FILE` adds the certificate's serial number to `DIR/crl.pem`, an X.509 v2 CRL (RFC 5280) signed with `DIR/ca.key`. It replaces `crl.pem` in every identity directory of `DIR`, each file in one rename, and moves a named identity directory to `DIR/revoked/`, so that `hourwing cert` issues a replacement with a new key. Revocations accumulate, and revoking a certificate again changes nothing. A new CA starts with an empty, signed `crl.pem`.
- **Checks**: each process loads `crl.pem` from its `--peer-tls-dir` at startup and rereads it every two seconds. Both directions of the TLS handshake check it: a server refuses a revoked client certificate, and a client refuses a revoked server certificate. When a list applies, every established connection is checked against it, and connections with a revoked certificate close in both directions; other connections continue. A process refuses to start with a revoked certificate of its own.
- **What a process refuses**: a list that does not verify against its CA, so that a CRL of another cluster cannot make every peer untrusted (all Hourwing CAs carry the same name); a list that drops a revocation in force, which only a restart applies; and a missing file, which keeps the list in force. Each refusal is logged once and counted.
- **Metrics**: `hourwing_peer_crl_revoked`, `hourwing_peer_crl_refused_total`, `hourwing_peer_certificate_revoked` and `hourwing_peer_revoked_total{event="handshake"|"connection"}`.
- **Deployment**: the Helm chart links `crl.pem` into each pod's TLS directory from the ConfigMap `peerTLS.crlConfigMap` (default `<existingSecret>-crl`, optional), which `create-peer-tls-secret.sh` creates and updates, so an updated list applies without restarting pods. Docker Compose processes read it from the shared certificate volume.
- **Compatibility**: no Raft command, disk format, peer frame or RPC method changes, and no cluster version raise. A build without revocation ignores `crl.pem`.

## 2. Correctness Checks

- **TLA+ and G6**: unchanged and not rerun. Revocation acts on TLS connections; the G6 harness simulates nodes without peer RPC or TLS, and no replication, lease or failover step changed. Cutting a node off follows the same path as a network partition, which the [single-host failure gate](2026-12-13-single-host-failure-gate.md) measured.
- **Workspace**: `cargo test --workspace` ran 912 tests with no failures (one ignored by design). `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean. The Helm chart checks pass.
- **New tests**:
  - `revocations_reach_every_identity_and_only_valid_growing_lists_apply` issues a CA, revokes `node-2`, checks the directory move and the copies of `crl.pem`, applies the list to a running identity, refuses to start the revoked identity, issues and starts its replacement, revokes again by file without a change, refuses another cluster's list at startup and when reread, refuses a list that drops a revocation, keeps the list when the file disappears, and refuses to revoke a foreign certificate, the CA itself or a missing identity.
  - `a_revoked_certificate_loses_its_connections_and_cannot_reconnect` runs a peer RPC server and three clients with real certificates. After the server rereads a list that revokes node 3, node 3's established connection closes and it cannot connect again, while node 1 and the gateway keep their connections without reconnecting. After node 1 rereads a list that revokes node 2, the server, node 1 drops its own connection and refuses the server's certificate, while the gateway keeps writing.
  - Eight offline tests of the probe (`test_revocation_probe.py`) run in CI.

## 3. Revoking a Gateway and a Storage Node Under Writes

[`revocation-probe.py`](../../bench/product-path/README.md#certificate-revocation-probe-revocation-probepy) started three storage processes with 32 tablets and a gateway, and six writers that each posted one sample every 20 ms to the next entry point in their rotation: the gateway, node 1 and node 2. Node 1 led the control plane in both runs, and node 3, a follower that no writer used, was the storage node to revoke. Times are seconds after `hourwing cert --revoke` returned; the command itself took 0.08 to 0.14 s.

**Gateway.** The gateway kept running with its revoked certificate for five seconds, then restarted with a replacement identity.

| Run | List applied (nodes 1, 2, 3) | Last gateway ack | First gateway refusal | Acks after it | Gateway writes refused | Writes refused via nodes 1, 2 | Replacement ready, first ack |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| 1 | 0.81, 0.81, 0.81 | 0.63 | 0.77 | 0 | 184 of 203 | 0 of 204, 0 of 202 | 0.18, 0.13 |
| 2 | 0.74, 0.80, 0.74 | 0.60 | 0.76 | 0 | 181 of 200 | 0 of 202, 0 of 202 | 0.18, 0.14 |

- Each storage process closed the revoked gateway's connections (four in total per run) and refused its reconnection attempts, about 270 handshakes per node in five seconds, until the gateway stopped.
- The gateway's clients saw `503` with `peer connection lost: received fatal alert: CertificateRevoked`, or `control plane quorum unavailable` when the refused call was a routing lookup.
- Two and four writes found no listener while the gateway restarted (`connection refused`).

**Storage node.** The other two processes cut node 3 off; the probe waited until every tablet had a leased primary and a secondary on nodes 1 and 2, stopped node 3, issued its replacement identity and started it on the same data directory.

| Run | List applied (nodes 1, 2) | Connections closed (nodes 1, 2) | Writes refused | Refusals | Slowest write | Tablets moved | Replacement ready | Even again |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 0.55, 0.55 | 4, 3 | 457 of 1,951 | 0.53 to 4.98 | 3.65 | 8.17 | 3.51 | 17.16 |
| 2 | 0.55, 0.61 | 4, 3 | 475 of 2,007 | 0.53 to 5.00 | 3.40 | 8.16 | 3.79 | 16.45 |

- Node 3 held replicas of 21 of the 32 tablets (10 primaries, 11 secondaries). Writes to those tablets failed with `peer connection lost: invalid peer certificate: Revoked` or `the CRL revokes the peer's certificate` from 0.5 s to 5.0 s; later writes waited up to 3.7 s and succeeded once the tablets were reconfigured. Each writer waits for its current request, so the longest interval without any acknowledgement at an entry point was 3.3 to 3.4 s. By 8.2 s every tablet had a leased primary and a secondary on nodes 1 and 2 (primaries 21, 11, 0 and secondaries 11, 21, 0 on nodes 1, 2, 3): interim replicas and promoted secondaries, as after a crash. "Replacement ready" and "even again" count from the restart.
- `SIGTERM` took 15.1 s to stop node 3: its planned departure ran for 15 s without reaching the leader. Until it stopped, nodes 1 and 2 each refused about 400 of its handshakes.
- After the restart the leader returned node 3's 21 replicas to it and handed 10 primaries back, as after a planned return; the placement ended at 11, 11, 10 primaries and 10, 11, 11 secondaries. The probe does not audit how much history the returning replicas copied; the [rolling-upgrade gate](2026-12-13-rolling-upgrade.md) does.

**Ledger.** Every acknowledged write was exported exactly once with its value: 4,799 in run 1 and 4,832 in run 2. Twelve and fourteen writes whose reply was an error were visible as well: they took effect although the reply failed, which a client must expect after any `503` or lost connection. Both durable copies of all 32 tablets agreed at the end.

## 4. What This Does Not Show

- **Kubernetes**: the chart's ConfigMap and symlink are covered by the chart checks, not by a run on a cluster. The time until a pod applies an updated ConfigMap depends on the kubelet's sync period, typically up to a minute.
- **Separate hosts**: every process read the same certificate directory. On separate hosts an operator copies `crl.pem` to each identity directory, and a process that does not get the file keeps accepting the revoked certificate.
- **The revoked process itself**: the probe moved the revoked identity directory aside, so the revoked process kept running with its old list. It cannot reach peers that applied the new list, but nothing stops it from serving clients that reach it directly.
- **Shared gateway identity**: all gateways share one certificate, so revoking it stops every gateway until each restarts with the replacement. The rotation without a gap in the [configuration guide](../configuration.md#revoking-a-certificate) avoids that for planned changes.
- **Short-lived certificates and OCSP**: not implemented. A leaked CA key still requires a new CA, new identities and a restart of every process.
