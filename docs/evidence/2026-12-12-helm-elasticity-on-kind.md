# Helm Chart Elasticity on kind

- **Date**: 2026-12-12
- **Code**: the Helm chart, host-name peer addresses and `--peer-listen`, on top of `d9ae7ef`. The commit rebased the change onto `9d261c8` (the single-host launcher and a range-query fix) without conflicts. The workspace tests ran on the rebased change.
- **Environment**: Apple silicon (arm64) macOS laptop with other workloads running, including a Docker Compose Hourwing cluster. Docker ran in a Linux VM with 6 vCPUs and 12 GiB of memory. kind v0.33.0 ran Kubernetes v1.37 with one control-plane node and six workers, all containers in that VM. Storage pods used local-path volumes on the VM's virtual disk. The chart used [`values-kind.yaml`](../../deploy/helm/test/values-kind.yaml): 32 tablets, one storage pod per worker (`podAntiAffinity: hard`), gateways on the control-plane node, `minReadySeconds: 10`.
- **Verdict**: The chart runs a cluster that survives pod deletion with a new IP, process kills, a frozen Kubernetes node, online growth from three to six storage nodes, more gateways and a rolling restart of every storage pod. Every acknowledged sample was read back in both runs. Adding nodes refused no writes. Two gaps remain for the next P0 items. Primaries never move back, so a rolling restart left 29 of 32 primaries on one node and one node with no replica at all. One rolling restart refused 587 writes in six seconds. This setup also cannot measure latency: the laptop's disk stalled for up to 3.5 s at a time once four or more storage nodes wrote to it.

## 1. What Changed

A Kubernetes pod gets a new IP whenever it is rescheduled, but `cluster.json` named every peer by a private IP and port, and the disk identity recorded those addresses. A StatefulSet could not run Hourwing without pinning pod IPs.

- **Host names in `peers` and `join_peers`**: a peer address is now an `IP:PORT` or a `HOST:PORT`. A name is resolved for every new connection and only its private or loopback addresses are used, the rule that applies to a literal IP. IP addresses serialize exactly as before, so existing disk identities still match.
- **`--peer-listen`**: a storage node listens for peer RPC on its manifest address, retrying for up to 60 s until a host name resolves to an address of its host, or on `--peer-listen`, for example `0.0.0.0:9301`. In a pod the name can still resolve to the previous pod's IP for a few seconds after a restart. Peers always dial the manifest address. The container image maps `HOURWING_PEER_LISTEN`.
- **Helm chart** ([`deploy/helm/hourwing`](../../deploy/helm/hourwing/README.md)): storage nodes in a StatefulSet, peers named through a headless Service, optional gateways in a Deployment, `cluster.json` in a ConfigMap and PodDisruptionBudgets. Raising `storage.replicas` appends `join_peers` and the running nodes admit the new node online. The chart refuses to lower `storage.replicas` and refuses changes to the fields recorded on every disk. [`lint.sh`](../../deploy/helm/test/lint.sh) checks the rendered peer names and the refused values in CI. A version tag packages the chart, attaches it to the GitHub Release and pushes it to GHCR as an OCI chart.
- **Probe** ([`elasticity-probe.py`](../../deploy/helm/test/elasticity-probe.py)): eight writers each send one sample every 20 ms through the client Service while the probe applies Kubernetes operations. After each step it waits until every pod is ready, every tablet has a healthy, caught-up primary and secondary, and new nodes hold primaries, then 15 s more. At the end every writer reads its samples back.

## 2. Results

Two runs on fresh volumes applied the same steps. The cells give run 1 · run 2. *No ack* is the longest interval in which no write was acknowledged. *Converged* runs from the start of the step until the cluster met the conditions above. Placement lists primaries/secondaries per node after the step. The [receipts](2026-12-12-helm-elasticity-on-kind.json) hold each run's summary, including error messages and repair counters per step.

| Step | Refused / attempted | No ack (s) | Converged (s) | Placement after the step (run 1 = run 2) |
| --- | ---: | ---: | ---: | --- |
| `baseline:30` | 0/10,567 · 0/7,883 | 0.12 · 0.24 | — | 11/10, 11/11, 10/11 |
| `delete:2`: planned stop, new pod IP | 13/6,050 · 29/5,231 | 0.07 · 0.16 | 12.6 · 12.4 | 11/20, **0/3**, 21/9 |
| `crash:3`: `SIGKILL`, restart in place | 136/4,715 · 76/2,758 | 0.07 · 0.17 | 5.7 · 5.0 | unchanged |
| `freeze:1:30`: pause node 1's Kubernetes node | 14/8,431 · 23/6,132 | **8.31 · 8.58** | 34.5 · 32.0 | **0/3**, 2/29, 30/0 |
| `scale:4` | 0/13,101 · 0/18,174 | 3.91 · 4.38 | 83.0 · 96.7 | 0/3, 2/13, 22/8, 8/8 |
| `scale:5` | 0/17,103 · 0/17,376 | 3.80 · 4.15 | 93.0 · 89.3 | 0/3, 2/7, 16/8, 8/8, 6/6 |
| `scale:6` | 0/16,896 · 0/13,129 | 4.37 · 2.08 | 91.6 · 82.8 | 0/3, 2/2, 11/8, 8/8, 6/6, 5/5 |
| `gateways:4` | 0/2,718 · 0/2,877 | 4.07 · 1.50 | 2.9 · 2.9 | unchanged |
| `rollout`: restart every storage pod | 55/19,887 · **636**/17,909 | 4.56 · 2.39 | 125.9 · 125.4 | 0/3, 2/28, **29/0**, 0/1, 1/0, **0/0** |
| `baseline:30` | 0/7,267 · 0/5,699 | 3.62 · 4.53 | — | unchanged |
| **Total** | 218/108,556 · 764/98,471, all HTTP 503 | 8.31 · 8.58 | | |

- **Acknowledged writes**: the read-back found every acknowledged sample in both runs. 18 and 26 samples whose writes the client saw fail were stored as well, the documented *outcome unknown* case. No writer had more samples than it attempted.
- **Planned stop with a new IP**: deleting a pod moved its primaries away and the replacement pod, with a different IP and the same volume, rejoined under its DNS name. Writes to the moving tablets were refused over 2.5 to 3.0 s, 13 and 29 writes in total, with `RF=2 write placement unavailable`. The node kept the history it had (`enrollments_kept = 3`, 11 to 22 retained replicas) and copied only what it missed (170 and 332 rows). It came back with no primaries.
- **Crash and restart in place**: the kubelet restarted the killed process within about a second. Writes to its tablets failed with `peer connection lost: Connection refused` for 1.0 to 1.5 s, much less than the 8 s crash bound, because peers saw the connection refused and the node returned before the leader declared it dead.
- **Frozen Kubernetes node**: `docker pause` stops a node without closing its connections, like a hung machine. Node 1 held a replica of 31 of the 32 tablets at that point, because the earlier steps had concentrated replicas on it. Nearly every write therefore hung, without an error, until peers gave up on node 1 after 8 s (`peer stopped answering`) and interim replicas took over: 8.3 and 8.6 s without an acknowledged write. This matches the documented 8 s bound for a crashed node. Fewer than 25 writes failed.
- **Adding storage nodes**: each step appended a DNS name to `join_peers`. The running nodes saw the ConfigMap change, the leader admitted the learner and moved replicas and primaries to it. No write was refused in six additions. Each step took 83 to 97 s, including the kubelet's ConfigMap refresh, which can take up to a minute. A separate run added a fourth node to a fresh, balanced three-node cluster in 26 s and left every node with 8 primaries and 8 secondaries. The new nodes took 8, 6 and 5 primaries. The older nodes kept the imbalance from earlier steps, because the planner fills new nodes and does not rebalance between existing ones.
- **Rolling restart**: `kubectl rollout restart` replaced the six storage pods from the highest ordinal down, one at a time. Run 1 refused 55 writes in windows of at most 2 s. Run 2 refused 587 writes in one 6-second window late in the rollout, with `secondary did not confirm a contiguous dual-disk prefix`. That is longer than the documented planned-restart blip of under 0.5 s. Afterwards, node 3 held 29 of 32 primaries, node 2 held 28 secondaries and node 6 held no replica. Both runs ended in the same placement.

## 3. Pauses of Up to 4.6 Seconds

With three storage nodes, writes were acknowledged without pause. From four nodes on, every step had intervals of 1.5 to 4.6 s without an acknowledged write and without an error, several times a minute, even when the cluster was balanced and idle apart from the writers. These intervals come from the laptop's storage, not from Hourwing:

- A writer in a pod on the control-plane node, inside the cluster, saw the same gaps at the same times. The probe's own scheduling heartbeat never stalled, and neither did a heartbeat inside a kind node.
- During a separate four-node run, the VM's virtual disk had requests in flight and completed almost none for 1 to 3 s in each gap. A 4 KiB synchronous write inside a kind node took up to 3.5 s at those moments. An `F_FULLFSYNC` of an unrelated file on the macOS host, outside the VM, stalled for up to 3.2 s at the same moments.
- With the four-node cluster running and no client writes, neither the synchronous write in a kind node nor the host flush exceeded 42 ms in 100 s.
- The pauses appeared once four or more storage processes held replicas and synced their write-ahead logs on the same virtual disk. After the rolling restart, with two nodes holding nearly all replicas, two later runs of about 90 s, with 8 and with 64 writers, had none.

An acknowledgement waits for `fdatasync` on two storage nodes, so a stalled disk under both replicas holds every write until the disk answers. Hourwing does not yet detect a slow disk or move primaries off it. The [single-host failure gate](../../ROADMAP.md) plans `fdatasync` latency metrics as the basis for that. Latency and throughput measurements belong on dedicated machines. This setup checks correctness and elasticity behaviour.

## 4. What Remains

- **Move primaries back to returning nodes**: after a pod returns it catches up and serves as a secondary, but primaries stay where the stop moved them, and replicas that moved to other nodes while it was away stay there. This is the next P0 item. The rolling restart above is its acceptance scenario on Kubernetes: each node's primaries within one of the mean, and every handoff refusing writes for less than 0.5 s.
- **The rolling-restart refusals of run 2**: 587 writes in six seconds failed because a secondary did not confirm the written prefix. The probe does not record which tablets failed. Reproduce it with per-tablet logging while working on the item above.
- **Planned stops on Kubernetes**: deleting a pod refused writes over 2.5 to 3.0 s, longer than the blips of under 0.5 s measured with loopback processes, with `RF=2 write placement unavailable` while the leader placed interim replicas.
- **Rebalancing between existing nodes**: adding a node fills the new node but leaves older nodes as unbalanced as before.
- **Same host**: all Kubernetes nodes share one machine's CPUs, disk, kernel and clock. The runs say nothing about independent machines, disks or networks.

## 5. Reproducing

[`deploy/helm/test/README.md`](../../deploy/helm/test/README.md) lists the requirements, including `fs.inotify.max_user_instances` of at least 512 in the Docker VM. Then, from the repository root:

```bash
kind create cluster --config deploy/helm/test/kind.yaml
docker build -f deploy/docker-compose/Dockerfile -t hourwing:dev .
kind load docker-image hourwing:dev --name hourwing
kubectl create namespace hw
HOURWING="docker run --rm -u $(id -u) -v $PWD:/w -w /w --entrypoint hourwing hourwing:dev" \
  HOURWING_CA_DIR=kind-peer-tls deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls hw
helm install hw deploy/helm/hourwing -n hw -f deploy/helm/test/values-kind.yaml --wait
python3 deploy/helm/test/elasticity-probe.py <out-dir> \
  baseline:30 delete:2 crash:3 freeze:1:30 scale:4 scale:5 scale:6 gateways:4 rollout baseline:30
```
