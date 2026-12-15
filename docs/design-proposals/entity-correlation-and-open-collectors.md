# Design Proposal: Temporal Entity Correlation & Open-Source Collector Integration

- **Status**: Design Proposal (Post-M1 / `M3–M4` Pre-Research — **Not implemented in M1**)
- **Target Milestones**: [`M3` (Record Engine, Events & Entity Context) & `M4` (Native Logs & Traces)](../../ROADMAP.md)
- **Related Documents**: [Product Roadmap](../../ROADMAP.md) · [Cluster Architecture Decisions (D1–D12)](cluster-architecture-decisions.md) · [Tablet Engine Contract](tablet-engine-contract.md) · [Product Partitioning & Adaptive Compaction](product-partitioning-and-adaptive-compaction.md)

---

## 1. Motivation & Hard Constraints

Hourwing should let a user start with an entity and a time window, reconstruct its relationships during that window, and inspect the evidence behind each association. The model applies to both software and physical systems.

| Question | Entities and relationship | Evidence |
| --- | --- | --- |
| Which host served checkout during a latency spike? | Service instance `RUNS_ON` host | Deployment events, latency samples, logs, spans and CPU profiles |
| Which pack held a cell when it overheated? | Cell `INSTALLED_IN` battery pack | Temperature samples, pack attributes, maintenance events and controller logs |

Both examples use the same temporal join. A tenant defines entity kinds, identity fields, relationship types and signal bindings. Domain-specific collectors supply facts through open interfaces. A metrics-only installation requires no topology feed or separate graph service.

The [roadmap](../../ROADMAP.md#entity-acceptance-scenarios) puts the cold tier in M2, entity history and events in M3, and native logs and traces in M4. Profile storage is a research question. All stages share these constraints:

1. **Open ingestion**. Accept standard open-source collectors and documented adapters for domain records such as equipment inventories. No proprietary agent is required.
2. **Bounded metric overhead**: Entity ingestion, alias resolution, and multi-hop graph traversal must remain isolated from hot metric ingestion and PromQL evaluation (`≤ 5%` p99 impact on concurrent metric workloads). `SeriesID` must never embed `trace_id` or unbounded graph edges.
3. **Strict `RouteKey` Multi-Tenant Isolation**: Every entity, alias, edge, and multi-hop expansion must enforce `RouteKey` scope boundaries—cross-tenant alias hijacking or topology leakage is forbidden.
4. **Deterministic, Auditable Evidence**: The storage engine returns exact, time-bounded, reproducible graph and telemetry slices with explicit truncation metadata. It does **not** bake opaque black-box root-cause claims into the storage layer.

---

## 2. Reality Check: What Open-Source Collectors Cover Today

A key design question is whether existing open-source collectors can supply **both** structural ownership relations (`Pod -> ReplicaSet -> Deployment -> Node`) and dynamic traffic dependencies (`Pod <-> Pod`, `Service -> DB/MQ`).

### 2.1 Capability & Gap Matrix

| Correlation Class | Examples | Open-Source Collectors Today | Real-World Gaps |
| :--- | :--- | :--- | :--- |
| **K8s Ownership & Placement** | `Pod -> ReplicaSet -> Deployment -> Namespace`, `Pod -> Node` | **Mature**: OpenTelemetry Collector (`k8s_cluster`, `k8sobjects`, `k8sattributes` processor), `kube-state-metrics` (`kube_pod_owner`, `kube_replicaset_owner`, `kube_pod_info`). | Snapshot/polling metrics (`kube-state-metrics`) delay deletion timestamps; data arrives as flat labels/info metrics rather than explicit time-bounded graph edges. |
| **Non-K8s / Cloud Topology** | `Process -> Host -> VPC / LB / RDS` | **Fragmented**: OTel `resourcedetection` captures host/cloud instance metadata, but cloud-service dependencies lack one universal node agent. | Requires thin, optional cloud-API / CMDB sync adapters rather than bloating node-side agents. |
| **Zero-Instrumentation Traffic (`Pod <-> Pod`)** | L4 TCP flows, L7 HTTP/gRPC/DNS/SQL/Redis/Kafka edges | **Mature via eBPF**: **Cilium Hubble** (CNI-native K8s identity flows), **Grafana Beyla / OTel eBPF Instrumentation (OBI)**, **DeepFlow**, **Coroot node-agent**. These already handle K8s `conntrack`/NAT translation (`Pod A -> Service VIP -> Pod B`) and language TLS `uprobe`s. | Pure network eBPF cannot reliably link asynchronous queue hops (Kafka/MQ) or in-process business context; maintaining custom TLS `uprobe`s across runtimes is high-cost and should be reused from OSS, not rewritten. |
| **Application & Async Call Graphs** | `Service A -> Service B`, `Producer -> Kafka -> Consumer`, `Service -> DB` | **Mature when instrumented**: OTel Collector `servicegraph` connector derived from distributed traces (`parentSpan -> childSpan`). | Covers only instrumented services; blind to uninstrumented legacy workloads and black-box infrastructure. |

### 2.2 The Two Last-Mile Gaps (Where Hourwing Adds Value)

Open-source collectors already capture **85%+ of the raw observations**, so building a custom OneAgent is unnecessary. What is genuinely missing in the open-source ecosystem is the **server-side unification layer**:

1. **No Universal Entity-Graph Wire Format**: `kube-state-metrics` emits Prometheus `info` series, `k8sobjects` emits JSON watch streams, Hubble/Beyla emit flow logs or spans/metrics, and OTel `servicegraph` emits aggregated metrics (the OTel Entity SIG specification is still evolving).
2. **Cross-Source Temporal Entity Resolution**: The same Pod appears as `instance="10.0.1.5:8080"` in Prometheus scrape metrics, `pod_uid="a1b2..."` in Kubernetes watches, `(src_ip=10.0.1.5, cgroup_id=9876)` in eBPF flows, and `service.name="checkout"` in OTel traces—and `10.0.1.5` may be reassigned to a completely different Pod 60 seconds later. Resolving these aliases accurately over time belongs **inside the storage engine**, not duplicated across every collector.

---

## 3. Target Architecture: Open Collectors + Thin Ingest Protocol + In-Engine Resolution

```text
  Tier 0 (Baseline — Zero Extra Agents)        Tier 1 (Optional — Zero-Code Traffic Edges)
  ┌─────────────────────────────────────┐      ┌──────────────────────────────────────────┐
  │ Prometheus / Alloy / OTel Collector │      │ Cilium Hubble / OTel eBPF (Beyla) /      │
  │  • Remote Write / OTLP Signals      │      │ DeepFlow (DaemonSet eBPF L4/L7 + NAT)    │
  │  • k8s_cluster / k8sobjects Watch   │      └────────────────────┬─────────────────────┘
  │  • OTel servicegraph Connector      │                           │
  └──────────────────┬──────────────────┘                           │
                     └──────────────────────┬───────────────────────┘
                                            ▼
               ┌────────────────────────────────────────────────────────┐
               │ Thin Ingest Adapters / Standard Entity & Edge API      │
               │   POST /r/<route_key>/api/v1/topology/ingest           │
               │   (OTLP Resource/Entity, K8s Watch, Flow/ServiceGraph) │
               └────────────────────────────┬───────────────────────────┘
                                            ▼
  ┌──────────────────────────────────────────────────────────────────────────────────────┐
  │                         Hourwing Unified Storage & Query Engine                      │
  │  ┌───────────────────────────────┐   ┌────────────────────────────────────────────┐  │
  │  │ Temporal Entity & Edge Store  │   │ Multi-Signal Store (Shared WAL + COS/S3)   │  │
  │  │  • Canonical Entities         │◄─►│  • Local metrics (RF=1 or RF=2)           │  │
  │  │  • Temporal Alias Index       │   │  • Change Events (M3), Logs/Traces (M4)    │  │
  │  │  • Owned-By & Traffic Edges   │   │  • Cold Immutable Parquet Parts on COS/S3  │  │
  │  └───────────────┬───────────────┘   └─────────────────────┬──────────────────────┘  │
  │                  └────────────────────┬────────────────────┘                         │
  │                                       ▼                                              │
  │     Bounded Context Query API (/api/v1/context/query) · PromQL · SQL/Arrow · MCP     │
  └──────────────────────────────────────────────────────────────────────────────────────┘
```

### Progressive Adoption Model
- **Tier 0 (Zero Extra Agents)**: Teams already running Prometheus + OpenTelemetry Collector connect existing Remote Write / OTLP pipelines plus `k8sobjects` and `servicegraph`. They immediately gain Kubernetes ownership topology and trace-derived service dependencies.
- **Tier 1 (Zero-Instrumentation `Pod <-> Pod` Flows)**: Teams optionally add an open-source eBPF collector (e.g., OTel eBPF / Grafana Beyla or existing Cilium Hubble) forwarding summarized flow edges to Hourwing—unlocking full `Pod <-> Pod` and `Pod -> Service -> Pod` traffic graphs without modifying application code.

---

## 4. Temporal Data Model (Cardinality-Safe)

All topology state is strictly scoped by `RouteKey` and modeled with **half-open validity intervals `[valid_from, valid_until)`** (`valid_until = ∞` while active), enabling exact point-in-time historical graph reconstruction for postmortems.

### 4.1 Canonical Entity Record
An entity represents one logical or physical resource over its lifetime. Use a canonical key scoped to its issuer, such as a Kubernetes cluster and Pod UID or a manufacturer and cell serial number. Renaming an object keeps its identity. Replacing it under the same name produces a new identity. Verify the full key on hash collisions.

Each record describes one version. A change to an attribute or display name closes the previous interval and opens the next under the same `entity_id`. Deletion closes the lifetime. Preserve earlier versions for the retention window. A relationship can match only while both endpoints exist.

```text
EntityRecord {
  route_key:     RouteKey,
  entity_id:     EntityId,          // deterministic hash(route_key, kind, canonical_key)
  kind:          EntityKind,
  canonical_key: String,            // e.g., "k8s:prod-a/pod-uid:9f3c..."
  display_name:       String,            // e.g., "prod/checkout-7d9f8c-x4k2p"
  attrs:              Map<String, String>,
  valid_from:         TimestampMs,       // == first_observed_ms (or authoritative create time)
  valid_until:        Option<TimestampMs>, // None == currently active
  last_observed_ms:   TimestampMs,       // updated by heartbeats / telemetry / watches
  keep_alive_seconds: Option<u32>,       // None for authoritative DELETE watches; TTL for dynamic entities
  source:             SourceKind,        // k8s_watch | otel_resource | asset_registry
}
```

### 4.2 Temporal Alias Record (Core of Entity Resolution)
Maps transient or source-specific identifiers to a canonical `EntityId` over a bounded time interval, safely handling **Pod IP reuse** and **host port reassignment**.

```text
TemporalAlias {
  route_key:   RouteKey,
  alias_type:  AliasType,           // pod_ip | instance_addr | k8s_pod_name | cgroup_id | otel_service
  alias_value: String,              // e.g., "10.0.1.5" or "10.0.1.5:8080"
  entity_id:   EntityId,
  valid_from:  TimestampMs,
  valid_until: Option<TimestampMs>,
  precedence:  u8,                  // authoritative watch (high) > inferred telemetry (low)
}
```

Example: If IP `10.0.1.5` belongs to `pod-A` during `[14:00, 14:25)` and is reassigned to `pod-B` at `14:26`, a Prometheus sample or eBPF flow carrying `10.0.1.5` at `14:18` resolves deterministically to `pod-A`, while one at `14:27` resolves to `pod-B`.

### 4.3 Temporal Edge Record
Record the distinction between declared relationships (a scheduler placement or equipment installation), observed activity (a request) and an inference from other evidence. Define cardinality per relationship kind. A cell may be installed in at most one pack at a time, while a service can call many databases.

```text
TemporalEdge {
  route_key:     RouteKey,
  src_entity_id: EntityId,
  dst_entity_id: EntityId,
  edge_type:     EdgeType,          // OWNED_BY | RUNS_ON | INSTALLED_IN | CALLS | CONNECTS_TO
  protocol:      Option<String>,    // tcp | http | grpc | dns | mysql | redis | kafka
  source:        SourceKind,        // k8s_watch | ebpf_flow | trace_servicegraph | asset_registry
  attrs:              Map<String, String>,
  valid_from:         TimestampMs,       // == first_observed_ms
  valid_until:        Option<TimestampMs>,
  last_observed_ms:   TimestampMs,
  keep_alive_seconds: Option<u32>,       // e.g., 300–3600s for observed traffic edges
}
```

### 4.4 Declarative `DataLink` Bindings (`EntityKind` → Golden Signals & Telemetry)
To prevent UI views and AI/SRE agents from guessing raw metric names or log filter schemas per workload, each `RouteKey` supports lightweight declarative **`DataLink`** templates (with sensible built-in defaults for `k8s.pod`, `k8s.node`, `service`, and `database` that tenants can override):

```text
DataLinkBinding {
  route_key:   RouteKey,
  entity_kind: EntityKind,              // e.g., "k8s.pod" | "service" | "database"
  signal_kind: SignalKind,              // metric | log | trace | event | profile (research)
  link_name:   String,                  // e.g., "golden_signals" | "oom_events" | "error_logs"
  selector:    TemplateExpr,            // binds entity attrs/aliases -> PromQL / log / trace filter
}
```

For example, a built-in `k8s.pod` `DataLink` binds `golden_signals` directly to standard cAdvisor/kube-state PromQL templates (CPU usage/throttling, working-set memory vs limit, container restarts), while a `service` `DataLink` binds RED metrics (request rate, error ratio, p99 latency) plus error logs/traces. When `/api/v1/context/query` requests `signals.metrics.summary: "golden_signals"`, the engine evaluates only the declared `DataLink` templates for the traversed entities—eliminating schema guesswork for AI agents while keeping queries strictly bounded.

### 4.5 Why Metric Cardinality Stays Bounded
- Prometheus time series keep their exact standard labels and `SeriesID` allocation rules (`D2`).
- Neither `entity_id` chains nor `Pod <-> Pod` peer edges are injected into Prometheus metric labels.
- Instead, metrics link to entities via **label-to-alias lookup** (e.g., `(namespace, pod)` or `(instance, t)` → `TemporalAlias` → `entity_id`) and optional lightweight entity anchor metadata on OTLP `Resource` batches.

### 4.6 Joining records across time

Use **valid time** for attributes, aliases and relationships, **event time** for observations and **ingestion time** to describe when evidence arrived. Normalize timestamps to a common clock for comparisons and preserve source precision. Do not infer order within a timestamp that the source cannot distinguish.

1. Resolve the anchor within the caller's `RouteKey` over the requested half-open window. Split the window wherever identity, attribute or relationship versions change.
2. Carry the intersection of the remaining window, each edge interval and both endpoint lifetimes through every hop. Drop empty intersections. This prevents a historical path from connecting edges that never existed together.
3. Bind metrics, events and log records at their observation timestamps. For spans and profiles, return the original record identity and its overlap with each segment. Count a record only once in a whole-window result. An aggregate profile spanning a move cannot be split into per-host CPU totals without timed samples.
4. Return the evidence source, matched interval and coverage. Report gaps and equally authoritative conflicts on exclusive relationships as unresolved. Apply late corrections to the affected valid interval, preserving provenance and invalidating stale derived associations. Reproducing what an operator knew at an earlier ingestion time would require a separate revision history and is outside this proposal.

#### Worked example

All times below are UTC on the same day. Cell C was installed in pack A before noon and in pack B from noon onward. At 12:00 its inspection status also changed from pending to cleared. The query asks for C's pack, status and temperature over `[11:55, 12:05)`.

| Input | Expected association |
| --- | --- |
| Sample at 11:59, received at 12:03 | A and pending, even though B is current at ingestion |
| Maintenance event and sample at 12:00 | B and cleared only |
| Controller log at 12:05 | Outside the query window |
| Alternative input with no assignment from 11:58 to 12:00 | The 11:59 sample remains visible for C with unknown pack |
| Alternative input with two equally authoritative assignments at 12:00 | Report a conflict. Do not duplicate the sample across packs. |

Run the same fixture with a service instance moving between hosts. A profile covering `[11:59, 12:01)` overlaps both hosts and retains one profile ID. An equipment inventory or scheduler feed can supply the change independently of metric ingestion.

---

## 5. Entity Resolution Rules & Edge Cases

### 5.1 Deterministic Resolution Precedence
Each domain registers the authority order for its identifiers. For infrastructure telemetry, use this order within the tenant and valid interval:
1. **Immutable Platform UID**: `k8s.pod.uid`, `host.id`, `cloud.resource_id`.
2. **Scoped Logical Identity + Time**: `(k8s.cluster.name, k8s.namespace.name, k8s.pod.name, t)` or `(host.name, process.pid, start_time)`.
3. **Ephemeral Network Address + Time**: `(net_zone/cluster, ip, port, t)` or `(node, cgroup_id, t)` looked up against `TemporalAlias` intervals.
4. **Logical Service Fallback**: `(service.namespace, service.name)` when only application-level trace/metric labels exist.
5. **Synthetic External Endpoint**: Unmatched remote `ip:port` or DNS hostname maps to a bounded `external_endpoint` entity (never silently dropped, and capped by per-tenant cardinality quotas).

### 5.2 Key Production Edge Cases
- **NAT & Kubernetes Service ClusterIP**:
  - When an eBPF collector reports both the pre-NAT Service VIP (`10.96.0.42:80`) and post-NAT backend Pod IP (`10.0.2.19:8080`), Hourwing records both the logical edge (`Pod A --CALLS--> Service X`) and the concrete backend edge (`Service X --ROUTES_TO--> Pod B`) or direct `Pod A --CONNECTS_TO--> Pod B` tagged with `via_service=Service X`.
  - If a collector only sees the Service VIP, Hourwing can correlate `Service -> Pod` via Kubernetes `EndpointSlice` ownership edges during `[t_start, t_end)`—marked explicitly as `inferred_via=endpoint_slice` so consumers distinguish observed from inferred paths.
- **Late-Arriving Watch Events**:
  - Network/trace telemetry occasionally arrives a few seconds before the corresponding Kubernetes watch event. Hourwing supports a bounded resolution grace window (e.g., 30s) at ingest and falls back to **query-time alias resolution** for unresolved raw keys, ensuring zero data loss on hot writes.
- **Unified Liveness & `keep_alive_seconds` Expiry**:
  - Authoritative control-plane objects (such as Kubernetes Pods watched via Informer/`k8sobjects`) close immediately when an explicit `DELETE` event arrives (`valid_until = delete_ts`), while also retaining a coarse safety `keep_alive_seconds` bound against missed watches.
  - Non-watch dynamic entities (external endpoints, uninstrumented services, bare-metal processes) and observed traffic edges (`CALLS` / `CONNECTS_TO`) share the same `(valid_from, last_observed_ms, keep_alive_seconds)` lifecycle: heartbeats/flow summaries advance `last_observed_ms`, and when `now - last_observed_ms > keep_alive_seconds`, the record closes automatically (`valid_until = last_observed_ms + keep_alive_seconds`) and moves out of the active hot index—preventing stale CMDB-style zombie graphs without manual cleanup.

---

## 6. Bounded Context Query & AI / Agentic SRE Interface (`M3`)

The proposed endpoint serves both operators and read-only AI tools. In M3 the logs and traces in this example come from configured external stores. Native ingestion follows in M4.

```http
POST /r/<route_key>/api/v1/context/query
```

```json
{
  "anchor": { "alias_type": "k8s_pod_name", "alias_value": "prod/checkout-7d9f8c-x4k2p" },
  "window": { "start": "2026-12-11T14:00:00Z", "end": "2026-12-11T14:15:00Z" },
  "traversal": {
    "edge_types": ["OWNED_BY", "RUNS_ON", "CALLS", "CONNECTS_TO"],
    "direction": "both",
    "max_hops": 2,
    "max_entities": 100,
    "max_edges": 300
  },
  "signals": {
    "metrics": { "summary": "golden_signals" },
    "events": { "limit": 50 },
    "logs": { "severity_min": "WARN", "limit": 50 },
    "traces": { "error_only": true, "limit": 20 }
  }
}
```

### Mandatory Execution Guardrails
- **Hard Budgets**: Enforced `max_hops` (default `2`, hard cap `4`), `max_entities`, `max_edges`, per-hop fanout limits, cycle detection, and strict query timeout.
- **Declarative `DataLink` Signal Expansion**: Signal summaries (such as `golden_signals`) resolve strictly through registered `DataLink` bindings per `EntityKind` rather than arbitrary wildcard fanout across all metrics or log streams.
- **Explicit completeness**. A complete query fails explicitly if required data cannot be read. In an explicitly requested exploratory view, report `truncated`, `truncation_reason`, `resolution_coverage` and missing intervals per authorized source. Distinguish a successful empty result from missing history, unresolved identity or an unavailable source. Never substitute a partial result for a complete PromQL answer.
- **Zero Cross-Tenant Leakage**: Every traversed hop re-checks `route_key` membership; shared infrastructure entities (e.g., cluster nodes) are exposed only if explicitly authorized by the tenant policy.
- **Native MCP Read-Only Surface**: An optional read-only MCP adapter sits directly over `/api/v1/context/query`, `/api/v1/query_range`, and `/api/v1/status/cluster`, allowing SRE agents to retrieve bounded entity-correlated evidence in 1–2 tool calls instead of dozens of ad-hoc queries.

---

## 7. Storage, Replication & COS Tiering Alignment

Native data types can share a local disk and the same tablet, WAL, compaction and recovery machinery. Each type selects its own physical layout, codec, indexes, retention policy and resource budgets. For example, stack samples need different indexing from numeric samples. Cap disk, memory and background I/O per workload so that log bursts cannot consume the resources reserved for metrics. A context query must report when a shorter retention period has removed part of the evidence.

- **Deployment modes**. A single node acknowledges after a local WAL sync (RF=1). A cluster requires WAL sync on both replicas (RF=2). Records on the same disk share its failure risk. No cross-tablet atomic write is implied. Object storage and entity resolution stay off the synchronous metric write path.
- **Control Plane vs Data Plane**: High-frequency entity/alias/edge mutations **never** go through the OpenRaft control plane (`D1`). They use dedicated per-`RouteKey` topology tablets and immutable parts, with PacificA replication in cluster mode.
- **Hot Tier (Local NVMe + Compact Memory Index)**: Active entities (`valid_until == None`), active alias intervals, and active adjacency lists remain compact in memory/L0 for sub-10ms neighborhood lookups.
- **Cold tier**. M3 uses the M2 cold tier for closed entity, alias and edge intervals. Compact them into immutable Parquet segments and offload them asynchronously to COS or S3-compatible storage. Native log and trace parts follow in M4.

### Logical datasets on shared storage

In M3, compare separate placement with grouping small logical datasets on compatible physical tablets within the same `RouteKey`. The [GreptimeDB Metric Engine](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/metric-engine/src/lib.rs#L15-L28) illustrates how multiple logical tables can share physical storage. For Hourwing, keep three identities distinct.

| Identity | Purpose | What must survive a change |
| --- | --- | --- |
| Tenant-scoped dataset ID | Select schema, record type, retention and indexing rules | A dataset rename preserves earlier records. A reused name cannot expose a retired dataset |
| Prometheus series identity | Select one label set under the existing scope and metric rules | An entity link never rewrites the original series or adds historical attributes to metric labels |
| Stable entity ID | Bind records through time-bounded aliases and edges | A renamed service or reassigned cell keeps its history even when its labels change |

Resolve a logical dataset only after authorization. Include its identity in record lookup, indexes and retention decisions. Share placement only when isolation and recovery contracts match. Keep the existing topology tablets and metric identity rules. This experiment adds no synchronous graph lookup or cross-tablet atomicity requirement.

Replay the service and battery examples in both modes. Expire events in one dataset, write a late sample to another, restart and rebuild indexes. Verify tenant isolation, historical ownership and unaffected retention. Compare metadata memory, small-file counts, disk bytes, recovery time and metric write p99 under equal load. Keep separate placement when sharing interferes with recovery or resource limits.

---

## 8. Phased Implementation & Verification Gates

This proposal remains **design-only until M1 closes and the M2 cold-tier format is fixed**. The four proposed gates below apply to both deployment modes where applicable. Cluster fault tests remain specific to RF=2. No gate has been marked passed.

| Gate | Target Phase | Verifiable Pass Criteria |
| :--- | :--- | :--- |
| **EC-G1 (Ingest & Temporal Resolution)** | `M3` | Unit & property tests proving deterministic resolution across `k8s_watch`, `prometheus`, `otel_trace`, and `ebpf_flow` inputs—including Pod IP reuse with zero misattribution and late-arriving watch fallback. Replay the [two-domain fixture](#worked-example) before and after restart in both modes. Require exact identities, attribute versions and interval boundaries, with gaps and conflicts preserved. |
| **EC-G2 (NAT & Multi-Source Fidelity)** | `M3` | Real K8s cluster test (Kind/3-node) combining OTel Collector (`k8sobjects` + `servicegraph`) and an open-source eBPF collector (Beyla/Hubble), verifying accurate `Pod -> Deployment -> Node` and `Pod -> Service -> Pod` graphs. |
| **EC-G3 (Isolation & Overhead Budget)** | `M3–M4` | Concurrent benchmark proving topology ingestion + bounded 2-hop `/api/v1/context/query` causes `≤ 5%` metric write/query p99 regression, with `0` cross-`RouteKey` entity or alias leaks under adversarial fuzzing. Compare against metrics alone on identical hardware with the same load and replica count. Repeat under native log and trace ingestion in M4. |
| **EC-G4 (COS Cold Replay & AI Context)** | `M3` | Historical context reconstruction across local NVMe hot data + COS/S3 Parquet cold segments returning byte-identical bounded neighborhoods with explicit truncation flags and sub-second p99 latency. |

For M4, replay a fixed request across hot and cold native logs and spans. Compare record IDs, timestamps and entity associations with the input, then expire one source and verify explicit missing coverage. For profile research, replay a CPU profile across the host move above and a memory profile with different units. Check stack identity, units, window overlap and absence of double counting. Publish storage and latency costs before assigning a release.
