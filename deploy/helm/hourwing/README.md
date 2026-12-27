# Hourwing Helm Chart

This chart runs a Hourwing cluster on Kubernetes: three to six storage nodes in a StatefulSet and, optionally, stateless gateways in a Deployment. Every write is acknowledged once two storage nodes have it on disk, as described in the [main README](../../../README.md).

| Object | Purpose |
| --- | --- |
| StatefulSet `<release>-storage` | Storage node N runs in pod N-1, with its own PersistentVolumeClaim |
| Service `<release>-peers` (headless) | Stable DNS names that storage nodes and gateways use for peer RPC |
| Service `<release>` | Remote write, PromQL and the status API, on the gateways if enabled, otherwise on the storage nodes |
| Deployment `<release>-gateway` | Optional stateless gateways (`gateway.enabled`) |
| ConfigMap `<release>` | The cluster manifest `cluster.json`, generated from the values |
| PodDisruptionBudgets | At most one storage node and one gateway down for voluntary disruptions |

## Install

1. Use the native archive matching the chart's Hourwing version and the operator host's OS and architecture. The chart and container image omit the helper and backup scripts. Verify the archive against `SHA256SUMS`, enter the extracted root, and check `./hourwing --version`. Use a POSIX shell with `kubectl` configured for the target cluster and an existing `monitoring` namespace.

   Create the peer TLS Secret. Storage nodes and gateways prove their identity to each other with certificates from a cluster CA. The script runs `hourwing cert` and stores the identities of nodes 1 to 6 and the gateway, but not the CA key:

   ```bash
   HOURWING=./hourwing ./deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring
   ```

   Keep the `ca.key` it prints offline. It is needed only to issue replacement identities.

2. Choose how clients authenticate. Either store a [`tokens.json`](../../../docs/configuration.md#strict-mode-require_route_key-true--tokensjson) with bearer tokens and route grants in a Secret (`kubectl create secret generic hourwing-tokens --from-file=tokens.json`) and set `auth.existingSecret=hourwing-tokens`, or set `auth.allowAnonymous=true` on a network where every client is trusted.

3. The command below assumes a source checkout. From the native archive directory, replace `deploy/helm/hourwing` with `oci://ghcr.io/hourwing/charts/hourwing --version <release>` to use a published chart:

   ```bash
   helm install hourwing deploy/helm/hourwing --namespace monitoring \
     --set peerTLS.existingSecret=hourwing-peer-tls \
     --set auth.existingSecret=hourwing-tokens \
     --set storage.persistence.size=100Gi
   kubectl -n monitoring rollout status statefulset/hourwing-storage
   helm test hourwing --namespace monitoring
   ```

Prometheus writes to `http://hourwing.monitoring.svc:9201/r/<route>/api/v1/write` and Grafana queries `http://hourwing.monitoring.svc:9201/r/<route>`. Forward the Service to local port 9201 and run `hourwing status --json` to inspect each storage node's primaries, secondaries and build.

## Values

| Value | Default | Notes |
| --- | --- | --- |
| `cluster.tablets` | `32` | Power of two, at least `storage.replicas`. Fixed at install. |
| `cluster.genesisNodes` | `3` | Storage nodes created at install; nodes 1 to 3 vote in the metadata log. Fixed at install. |
| `cluster.retentionPeriod`, `cluster.selfMonitoring` | unset, `false` | Can change at any time; storage pods restart one at a time. |
| `cluster.extraConfig` | `{}` | Other [`cluster.json`](../../../docs/configuration.md#field-reference--mutability-rules) fields, such as `cardinality_quotas` or `route_key_shared_k` (fixed at install). |
| `storage.replicas` | `3` | `genesisNodes` to 6. Raising it adds nodes online; it cannot be lowered. |
| `storage.persistence.*` | `20Gi`, default StorageClass | One ReadWriteOnce volume per node. Supports optional `labels` and `annotations` on `volumeClaimTemplates[0].metadata` (for example TKE/multi-AZ binding hints or managed labels). Use local or block storage with low `fdatasync` latency. |
| `storage.resources`, `gateway.resources` | unset | Hourwing sizes its caches from the container memory limit (`storage.memoryPercent`, default 60). |
| `storage.podAntiAffinity` | `soft` | `hard` requires one storage pod per Kubernetes node, so a node failure stops only one copy of any tablet. Use `hard` in production. |
| `storage.terminationGracePeriodSeconds` | `60` | A stopping node first moves its primaries to their secondaries. |
| `storage.minReadySeconds` | `30` | Pause after a node is ready before a rolling update restarts the next one. |
| `gateway.enabled`, `gateway.replicas`, `gateway.httpPort` | `false`, `2`, `9201` | Stateless gateways scale freely. `gateway.httpPort` matches `service.port` (`9201`) so platforms that rewrite ClusterIP Services to Headless (`ClusterIP: None`) route directly without port mismatch. |
| `peerTLS.existingSecret`, `peerTLS.crlConfigMap` | required, `<existingSecret>-crl` | The identities from `hourwing cert`, and the ConfigMap with its revocation list `crl.pem`. Pods start without the ConfigMap. |
| `service.type` | `ClusterIP` | |

## How Storage Nodes Find Each Other

Pod IPs change whenever a pod is rescheduled, so the generated manifest names each peer by the DNS name of its pod in the headless Service, for example `hourwing-storage-0.hourwing-peers.monitoring.svc.cluster.local:9301`. Peers resolve the name for every new connection and accept loopback, RFC 1918 private, RFC 6598 CGNAT (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`) addresses by default, the rule that applies to an IP written in the manifest. Each storage node listens on `0.0.0.0:9301` (`--peer-listen`) because its name can still resolve to the old pod's IP for a few seconds after a restart. The headless Service publishes pods before they are ready, since the first nodes must reach each other to elect a leader. Certificates name `node-N.hourwing`, not addresses, so they survive any address change.

### Non-RFC-1918 Enterprise VPCs and Multi-AZ PVC Metadata (e.g., TKE)

On clusters whose pods receive non-RFC-1918 corporate VPC addresses (such as `21.0.0.0/8`), declare the pod CIDR explicitly in `cluster.extraConfig.peer_allowed_cidrs` (shared by both storage and gateway pods via `cluster.json`), or append it via `HOURWING_PEER_ALLOWED_CIDRS` in `storage.extraEnv` and `gateway.extraEnv`. You can also attach PVC `labels` or `annotations` (such as multi-AZ or managed-resource metadata) under `storage.persistence`:

```yaml
cluster:
  extraConfig:
    peer_allowed_cidrs:
      - "21.0.0.0/8"

storage:
  persistence:
    storageClass: cbs
    size: 100Gi
    labels:
      app.kubernetes.io/part-of: hourwing
    annotations:
      volume.kubernetes.io/selected-node: "worker-az1"
  # Optional alternative / addition via environment variable:
  # extraEnv:
  #   - name: HOURWING_PEER_ALLOWED_CIDRS
  #     value: "21.0.0.0/8"
```

## Adding Storage Nodes

```bash
helm upgrade hourwing deploy/helm/hourwing --namespace monitoring --reuse-values --set storage.replicas=4
```

The chart appends the new pod's DNS name to `join_peers` in the ConfigMap and creates the pod with an empty volume. Running storage nodes reread `join_peers` every half second once the kubelet updates their ConfigMap volume, which takes up to about a minute; they do not restart. Gateways restart one at a time so that they reach the new node as soon as it takes primaries. The leader admits the node once every storage node agrees on the new list, copies replicas to it and then moves primaries with planned handoffs, as in [online storage expansion](../../../docs/configuration.md#online-storage-expansion). Add one node at a time and wait until `/api/v1/status/cluster` shows `data.raft.expansion` is `null` and the new node holds primaries.

The chart does not support storage scale-down. It refuses to lower `storage.replicas` against the running StatefulSet. Do not use [native node retirement](../../../docs/configuration.md#operator-inspection--cluster-membership-cli) to shrink it. The StatefulSet can recreate the retired ID, and deleting a PersistentVolumeClaim loses that node's copies. The chart checks cluster name, tablet count and founding addresses against the running ConfigMap because disks pin them.

## Upgrades and Restarts

Before the `v0.1.0` release, including release candidates, keep every pod on the same revision. Stop the entire cluster, back it up and rehearse recovery on an isolated copy before changing builds. See the [compatibility policy](../../../docs/compatibility.md).

For supported releases, move one minor release at a time. The storage StatefulSet rolls from the highest ordinal down and waits `minReadySeconds` after readiness. The gateway Deployment and storage StatefulSet share `image.tag` and roll independently. Before storage can raise the cluster version, upgrade incompatible gateways or take them out of traffic. They cannot delay the raise and may return `503` afterward. Check `data.raft.cluster_version` and `data.nodes[].build` with `hourwing status --json` before deciding whether rollback on the same disks is safe.

A returning node can catch up and take replicas back. Check both replica coverage and placement after each restart. The [early kind report](../../../docs/evidence/2026-12-12-helm-elasticity-on-kind.md) predates [replica return](../../../docs/evidence/2026-12-13-planned-return.md).

If a pod exceeds `terminationGracePeriodSeconds`, Kubernetes can kill it. Affected writes may return `503`. The default `8 s` crash detection interval does not bound recovery time. Failover also needs a quorum, an eligible replacement and valid leases.

## Revoking a Certificate

Each pod reads `crl.pem` from the ConfigMap `peerTLS.crlConfigMap` through a symlink in its TLS directory and rereads it every two seconds, so an updated list applies once the kubelet refreshes the mounted file, typically within a minute, without a restart. On the host that keeps `ca.key`, revoke the certificate and run the Secret script again: it issues the replacement identity, updates the Secret and publishes the new list.

```bash
hourwing cert --out hourwing-peer-tls --revoke node-2
deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring
kubectl -n monitoring delete pod hourwing-storage-1
```

The other pods close their connections with node 2 and refuse it, so its tablets move to their secondaries as after a crash. The recreated pod copies the replacement identity from the Secret and rejoins on its volume. Revoking `gateway` stops every gateway until its pods are recreated (`kubectl -n monitoring rollout restart deployment/hourwing-gateway`). The [configuration guide](../../../docs/configuration.md#revoking-a-certificate) describes the list and a rotation without a gap.

## Testing on One Machine

[`test/`](../test/README.md) runs the chart on [kind](https://kind.sigs.k8s.io), where every Kubernetes node is a container on the same host, and measures availability while pods are deleted, killed and frozen, nodes are added and the StatefulSet is restarted. It exercises Kubernetes scheduling, DNS, Services and volumes, but not independent disks, networks or clocks. See its [report](../../../docs/evidence/2026-12-12-helm-elasticity-on-kind.md).
