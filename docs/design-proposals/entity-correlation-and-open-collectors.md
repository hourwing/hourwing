# Design Proposal: Temporal Entity Correlation & Open-Source Collector Integration

- **Status**: Design Proposal (Post-M1 / `M3–M4` Pre-Research — **Not implemented in M1**)
- **Target Milestones**: [`M3` (Record Engine, Events & Entity Context) & `M4` (Native Logs & Traces)](../../ROADMAP.md)
- **Related Documents**: [Product Roadmap](../../ROADMAP.md) · [Cluster Architecture Decisions (D1–D12)](cluster-architecture-decisions.md) · [Tablet Engine Contract](tablet-engine-contract.md) · [Product Partitioning & Adaptive Compaction](product-partitioning-and-adaptive-compaction.md)

---

## 1. Motivation & Hard Constraints

In AI-assisted operations and Agentic SRE workflows, root-cause investigation fails less from model reasoning limits and more from **fragmented observability context**. Metrics live in Prometheus, logs in Loki/Elasticsearch, traces in Tempo/Jaeger, and service/infrastructure topology in Kubernetes or CMDB—forcing agents to issue slow, brittle, multi-system queries and stitch mismatched identifiers by hand.

Hourwing's long-term goal (`M2–M4`) is to push **COS/S3 cold tiering** (`M2`), **time-bounded entity correlation** (`M3`), and **one record engine for events, logs, and traces** (`M3–M4`) down into the same durable storage and query substrate—while strictly preserving the invariants that define Hourwing's core engine:

1. **Zero Proprietary Agent Lock-In**: Hourwing stays a storage and query engine. All telemetry and topology inputs must come from standard open-source collectors rather than requiring users to deploy a monolithic, closed-source OneAgent.
2. **Zero Hot-Path Metric Regression**: Entity ingestion, alias resolution, and multi-hop graph traversal must remain isolated from hot metric ingestion and PromQL evaluation (`≤ 5%` p99 impact on concurrent metric workloads). `SeriesID` must never embed `trace_id` or unbounded graph edges.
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
  │  │  • Canonical Entities         │◄─►│  • Hot NVMe RF=2 Metrics (PromQL)          │  │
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
Represents a durable logical or physical resource (`cluster`, `node`, `namespace`, `deployment`, `replicaset`, `pod`, `container`, `service`, `host`, `database`, `external_endpoint`).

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
  source:             SourceKind,        // k8s_watch | otel_resource | ebpf | cloud_api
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
Explicitly separates **control-plane structural truth** from **observed traffic dependencies**:

```text
TemporalEdge {
  route_key:     RouteKey,
  src_entity_id: EntityId,
  dst_entity_id: EntityId,
  edge_type:     EdgeType,          // OWNED_BY | RUNS_ON | EXPOSES | CALLS | CONNECTS_TO | PRODUCES_TO | CONSUMES_FROM
  protocol:      Option<String>,    // tcp | http | grpc | dns | mysql | redis | kafka
  source:        SourceKind,        // k8s_watch | ebpf_flow | trace_servicegraph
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
  signal_kind: SignalKind,              // metric | log | trace | event
  link_name:   String,                  // e.g., "golden_signals" | "oom_events" | "error_logs"
  selector:    TemplateExpr,            // binds entity attrs/aliases -> PromQL / log / trace filter
}
```

For example, a built-in `k8s.pod` `DataLink` binds `golden_signals` directly to standard cAdvisor/kube-state PromQL templates (CPU usage/throttling, working-set memory vs limit, container restarts), while a `service` `DataLink` binds RED metrics (request rate, error ratio, p99 latency) plus error logs/traces. When `/api/v1/context/query` requests `signals.metrics.summary: "golden_signals"`, the engine evaluates only the declared `DataLink` templates for the traversed entities—eliminating schema guesswork for AI agents while keeping queries strictly bounded.

### 4.5 Why Metric Cardinality Stays Bounded
- Prometheus time series keep their exact standard labels and `SeriesID` allocation rules (`D2`).
- Neither `entity_id` chains nor `Pod <-> Pod` peer edges are injected into Prometheus metric labels.
- Instead, metrics link to entities via **label-to-alias lookup** (e.g., `(namespace, pod)` or `(instance, t)` → `TemporalAlias` → `entity_id`) and optional lightweight entity anchor metadata on OTLP `Resource` batches.

---

## 5. Entity Resolution Rules & Edge Cases

### 5.1 Deterministic Resolution Precedence
When an incoming signal or flow edge carries multiple identifying fields, Hourwing resolves its `EntityId` in strict descending authority order:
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

To serve both UI topology views and AI/SRE agents safely without triggering unbounded graph explosions, Hourwing exposes a single bounded context primitive:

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
- **Explicit Completeness Metadata**: Responses include `truncated: bool`, `truncation_reason`, and `resolution_coverage` (e.g., percentage of edges resolved from observed flows vs control-plane watches) so AI agents never hallucinate completeness over a truncated neighborhood.
- **Zero Cross-Tenant Leakage**: Every traversed hop re-checks `route_key` membership; shared infrastructure entities (e.g., cluster nodes) are exposed only if explicitly authorized by the tenant policy.
- **Native MCP Read-Only Surface**: An optional read-only MCP adapter sits directly over `/api/v1/context/query`, `/api/v1/query_range`, and `/api/v1/status/cluster`, allowing SRE agents to retrieve bounded entity-correlated evidence in 1–2 tool calls instead of dozens of ad-hoc queries.

---

## 7. Storage, Replication & COS Tiering Alignment

The topology subsystem reuses Hourwing's existing storage and replication primitives rather than introducing an external graph database (no Neo4j, no separate metadata cluster):

- **Control Plane vs Data Plane**: High-frequency entity/alias/edge mutations **never** go through the OpenRaft control plane (`D1`). They are replicated through dedicated per-`RouteKey` topology partitions/tablets using the same PacificA RF=2 WAL and immutable columnar part pipeline.
- **Hot Tier (Local NVMe + Compact Memory Index)**: Active entities (`valid_until == None`), active alias intervals, and active adjacency lists remain compact in memory/L0 for sub-10ms neighborhood lookups.
- **Cold Tier (COS / S3 + Parquet in `M2–M3`)**: Closed historical entity, alias, and edge intervals compact into immutable Parquet segments offloaded asynchronously to Tencent COS / S3-compatible storage alongside cold metric/log/trace parts—supporting low-cost historical postmortems and direct SQL/Arrow lakehouse analytics.

---

## 8. Phased Implementation & Verification Gates

This proposal remains **design-only until M1 closes and the M2 cold-tier format is fixed**. When execution starts, progress is governed by four verifiable gates:

| Gate | Target Phase | Verifiable Pass Criteria |
| :--- | :--- | :--- |
| **EC-G1 (Ingest & Temporal Resolution)** | `M3` | Unit & property tests proving deterministic resolution across `k8s_watch`, `prometheus`, `otel_trace`, and `ebpf_flow` inputs—including Pod IP reuse with zero misattribution and late-arriving watch fallback. |
| **EC-G2 (NAT & Multi-Source Fidelity)** | `M3` | Real K8s cluster test (Kind/3-node) combining OTel Collector (`k8sobjects` + `servicegraph`) and an open-source eBPF collector (Beyla/Hubble), verifying accurate `Pod -> Deployment -> Node` and `Pod -> Service -> Pod` graphs. |
| **EC-G3 (Isolation & Overhead Budget)** | `M3–M4` | Concurrent benchmark proving topology ingestion + bounded 2-hop `/api/v1/context/query` causes `≤ 5%` metric write/query p99 regression, with `0` cross-`RouteKey` entity or alias leaks under adversarial fuzzing. |
| **EC-G4 (COS Cold Replay & AI Context)** | `M3` | Historical context reconstruction across local NVMe hot data + COS/S3 Parquet cold segments returning byte-identical bounded neighborhoods with explicit truncation flags and sub-second p99 latency. |
