# Hourwing Alerting Guide (`vmalert` & Grafana)

Hourwing implements the standard Prometheus HTTP query API (`/api/v1/query`, `/api/v1/query_range`) both globally (relaxed single-tenant mode) and per tenant (`/r/<route_key>/api/v1/query`). Any Prometheus-compatible alerting evaluator — including **`vmalert`** and **Grafana-managed alerting** — can evaluate alert rules directly against Hourwing with zero external adapter.

---

## 1. Choosing the Query Endpoint

| Target | Endpoint URL | Auth & Routing |
| --- | --- | --- |
| Built-in self-monitoring | `http://<gateway>:9201/r/hourwing-internal` | Enable `"self_monitoring": true` in `cluster.json` (or `--self-monitoring`). Emits `hourwing_self_*` series every `self_monitoring_interval` (default `15s`). |
| Strict multi-tenant scope | `http://<gateway>:9201/r/<tenant>` (or `X-Scope-OrgID: <tenant>`) | Send `Authorization: Bearer <token>` matching `auth_tokens_file` with read permission for `<tenant>`. |
| External Prometheus scrape of `/metrics` | `http://<node>:9201/metrics` | Every storage node and gateway exposes raw node counters/gauges (`hourwing_*`, `process_resident_memory_bytes`). |

> **Freshness & fail-closed guarantee**: Every **acknowledged** Remote Write sample in Hourwing is immediately visible to subsequent `/api/v1/query` evaluations on a healthy serving primary (`write -> query` visibility in single-digit milliseconds without memory-flush lag). During primary failover, storage-node crash recovery (roughly 8 s before an interim replica takes over; see [What clients see during cluster failures](../README.md#what-clients-see-during-cluster-failures)), or primary lease expiry, queries touching affected tablets return an explicit error (typically HTTP `503`) rather than silently serving stale or partial results.

### Freshness, Failover & Cross-Tablet Visibility

Keep two operational properties in mind when configuring alert rules against a multi-tablet cluster:

1. **No cross-tablet atomic visibility for in-flight batches**: Remote Write routes each time series by its full canonical label set — including the `le` bucket label of classic histograms — so series in the same write request can land on different tablets and commit independently on their respective primaries. Once a write returns HTTP `204`, all of its samples are visible; however, a query evaluated **while a batch is still in flight** (or partially committed while waiting for a client retry after a partial `503`) can observe some tablets ahead of others. For classic histograms (`histogram_quantile(q, sum by (le, ...) (rate(..._bucket[...])))`), observing `le="+Inf"` committed before finite buckets can briefly skew the quantile upward toward the highest finite bucket with no monotonicity warning, while observing finite buckets before `le="+Inf"` can trigger monotonicity repair and briefly under-report a latency spike.
   - **Recommendation**: Set a group-level `query_offset` (or equivalent evaluator offset, such as `eval_offset` in `vmalert` / PromQL `offset` when the evaluator does not support group-level `query_offset`) large enough to stay clear of the active ingestion and retry tail — typically `15s`–`30s` for a `15s` scrape interval — and pair it with a reasonable `for:` duration (for example `3m`–`5m`) so transient skew cannot page on a single evaluation.
2. **Failover and lease expiry return errors instead of stale values**: Consistent with [What clients see during cluster failures](../README.md#what-clients-see-during-cluster-failures), Hourwing never serves stale values or silently drops unavailable tablets when a primary is switching or its lease has expired; affected queries fail with HTTP `503`. Configure your rule evaluator to monitor evaluation failures (for example `vmalert_alerting_rules_errors_total`, Grafana rule evaluation error metrics, and `HourwingQueryErrorRatioHigh` below) so sustained failover or query outages are surfaced explicitly.

---

## 2. Writing High-Churn Alert Rules for Storage Pushdown

Hourwing's distributed query planner pushes strong-reduction alert expressions down to storage nodes (`READ_WINDOW_NODE` RPC 33) before returning compact grouped state to the coordinator. To stay on the pushdown fast path under high Pod/instance churn:

- Prefer **`rate(metric[5m])`** or **`increase(metric[5m])`** wrapped in **`sum by (...)`**, **`count by (...)`**, **`min by (...)`**, **`max by (...)`**, or **`histogram_quantile(q, sum by (le, ...) (rate(..._bucket[5m])))`**.
- Keep grouping keys bounded (`<= 8` labels in `by (...)`, avoiding high-cardinality ephemeral labels such as `pod` or `instance` in the final aggregation key).
- When a query exceeds the per-query pushdown group budget, Hourwing falls back cleanly to exact series evaluation within the configured memory budget (`hourwing_memory_query_limit_bytes`).
- For classic histogram SLO rules (`histogram_quantile`), configure `query_offset` (or `eval_offset` in `vmalert`, e.g. `15s`–`30s`) and a `for:` duration to avoid the in-flight cross-tablet commit window described in [Freshness, Failover & Cross-Tablet Visibility](#freshness-failover--cross-tablet-visibility).

Example application SLO alert rule that executes on the pushdown path:

```yaml
groups:
  - name: app.slo
    interval: 30s
    query_offset: 30s # Prometheus/compatible evaluators (use `eval_offset` in vmalert)
    rules:
      - alert: ServiceLatencyP99High
        expr: histogram_quantile(0.99, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m]))) > 0.5
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High p99 latency on {{ $labels.service }}"
          description: "p99 latency exceeded 500ms for 5m."

      - alert: ServiceErrorRateHigh
        expr: sum by (service) (rate(http_requests_total{status=~"5.."}[5m])) / clamp_min(sum by (service) (rate(http_requests_total[5m])), 1) > 0.05
        for: 3m
        labels:
          severity: critical
        annotations:
          summary: "5xx error rate > 5% on {{ $labels.service }}"
```

---

## 3. Ready-to-Use Hourwing Cluster Alert Rules

Split alert rules by datasource so queries against `/r/hourwing-internal` alone do not silently miss node `/metrics` alerts:

- **`hourwing-internal-alerts.yml` (datasource: `http://<gateway>:9201/r/hourwing-internal`)**: evaluates `hourwing_self_*` series emitted by built-in self-monitoring (`availability`, `disk_and_membership`, `ingestion_and_queries`, and `wal_backlog`).
- **`hourwing-scraped-alerts.yml` (datasource: external Prometheus / `vmagent` scraping `http://<node>:9201/metrics`)**: evaluates raw node counters (`hourwing_memory_*`, `hourwing_promql_*`, `hourwing_governance_*`, `hourwing_identity_*`, `hourwing_peer_*`). Note that `HTTP 429` cardinality refusal bodies attribute contributors within the rejecting node's primary shards for that product over the last 15 whole-minute buckets (including the current in-progress minute, covering at most 899 whole seconds); use `GET /api/v1/status/cardinality` for cluster-wide rankings.

```yaml
# --- hourwing-internal-alerts.yml (evaluate against /r/hourwing-internal) ---
groups:
  - name: hourwing.availability
    interval: 15s
    rules:
      - alert: HourwingStoragePoisoned
        expr: max by (node, instance) (hourwing_self_storage_poisoned) > 0
        for: 0m
        labels:
          severity: critical
        annotations:
          summary: "Hourwing storage pool fail-stop poisoned on {{ $labels.node }}"
          description: "A durable WAL or manifest sync failed and poisoned local storage. Drain or replace the disk immediately; never delete markers on an enrolled directory."

      - alert: HourwingSelfMonitoringMissing
        expr: absent(hourwing_self_up)
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "No hourwing_self_up series in hourwing-internal"
          description: "Cluster self-monitoring stopped emitting samples for 2m."

      - alert: HourwingFrequentRestarts
        expr: resets(hourwing_self_uptime_seconds[10m]) > 2
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Hourwing process restarting repeatedly on {{ $labels.node }}"
          description: "hourwing_self_uptime_seconds reset more than twice in 10m (normal continuous operation increases every 15s with 0 resets)."

  - name: hourwing.disk_and_membership
    interval: 15s
    rules:
      - alert: HourwingDiskHighWatermark
        expr: max by (node) (hourwing_self_disk_watermark_state) >= 1
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Storage node {{ $labels.node }} crossed high disk watermark"
          description: "New tablet placements are refused on this node. Expand storage, shorten retention, or add a node before reaching the critical watermark."

      - alert: HourwingDiskCriticalWatermark
        expr: max by (node) (hourwing_self_disk_watermark_state) >= 2
        for: 0m
        labels:
          severity: critical
        annotations:
          summary: "Storage node {{ $labels.node }} crossed critical disk watermark"
          description: "Writes are rejected fail-closed (HTTP 503) to prevent ENOSPC pool poisoning and automatic bounded evacuation is active."

      - alert: HourwingNodeDrainingLong
        expr: max by (node) (hourwing_self_node_draining) > 0
        for: 30m
        labels:
          severity: warning
        annotations:
          summary: "Storage node {{ $labels.node }} has remained in draining state for >30m"
          description: "Inspect `hourwing status` and complete removal (`hourwing remove --node ID`) or resume placement (`hourwing undrain --node ID`)."

  - name: hourwing.ingestion_and_queries
    interval: 30s
    rules:
      - alert: HourwingWriteErrorRatioHigh
        expr: sum by (node) (rate(hourwing_self_write_errors_total[5m])) / clamp_min(sum by (node) (rate(hourwing_self_write_requests_total[5m])), 1) > 0.01
        for: 3m
        labels:
          severity: warning
        annotations:
          summary: "Write error ratio > 1% on {{ $labels.node }}"

      - alert: HourwingQueryErrorRatioHigh
        expr: sum by (node) (rate(hourwing_self_query_errors_total[5m])) / clamp_min(sum by (node) (rate(hourwing_self_query_requests_total[5m])), 1) > 0.05
        for: 3m
        labels:
          severity: warning
        annotations:
          summary: "Query error ratio > 5% on {{ $labels.node }}"

      - alert: HourwingWalBacklogHigh
        expr: max by (node) (hourwing_self_closed_wal_segments) > 32
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Closed WAL segment backlog > 32 on {{ $labels.node }}"
          description: "Check disk sync health and checkpoint throughput via `hourwing status`."
```

```yaml
# --- hourwing-scraped-alerts.yml (evaluate against scraped /metrics datasource) ---
groups:
  - name: hourwing.scraped.queries_and_governance
    interval: 30s
    rules:
      - alert: HourwingQueryMemoryRejections
        expr: sum by (instance) (increase(hourwing_memory_query_rejections_total[5m])) > 0
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Queries rejected for exceeding memory budget on {{ $labels.instance }}"

      - alert: HourwingQueryCancellationSpike
        expr: sum by (instance) (rate(hourwing_promql_cancelled_total[5m])) > 5
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Elevated client-disconnected PromQL cancellations on {{ $labels.instance }}"

      # Each primary counts one rejection per tablet sub-batch that exceeds its
      # active-series or new-series rate quota. One request can count multiple times.
      # Forwarding and other 429s (such as identity recovery) add nothing.
      - alert: HourwingCardinalityQuotaRejected
        expr: sum by (instance) (increase(hourwing_governance_quota_rejections_total[5m])) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Cardinality quota rejected writes (HTTP 429) on {{ $labels.instance }}"
          description: "HTTP 429 bodies report per-node 15m primary-shard contributors for the rejected product; inspect GET /api/v1/status/cardinality (or Console #governance) for cluster-wide rankings."

  - name: hourwing.scraped.security_and_storage
    interval: 30s
    rules:
      - alert: HourwingIdentityPageFailures
        expr: sum by (instance) (increase(hourwing_identity_page_failures_total[10m])) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Temporary identity page build failure on {{ $labels.instance }}"

      - alert: HourwingPeerCertificateRevoked
        expr: max by (instance) (hourwing_peer_certificate_revoked) > 0
        for: 0m
        labels:
          severity: critical
        annotations:
          summary: "Local peer TLS certificate is revoked on {{ $labels.instance }}"

      - alert: HourwingPeerCrlRefused
        expr: sum by (instance) (increase(hourwing_peer_crl_refused_total[10m])) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Node refused an invalid or truncated peer CRL update on {{ $labels.instance }}"
```

---

## 4. Running `vmalert` Against Hourwing

### Built-in self-monitoring (`hourwing-internal`)

```bash
vmalert \
  -rule=/etc/hourwing/hourwing-alerts.yml \
  -datasource.url=http://127.0.0.1:9201/r/hourwing-internal \
  -notifier.url=http://127.0.0.1:9093 \
  -remoteWrite.url=http://127.0.0.1:9201/r/hourwing-internal/api/v1/write \
  -remoteRead.url=http://127.0.0.1:9201/r/hourwing-internal \
  -evaluationInterval=15s
```

### Strict multi-tenant mode (`require_route_key: true`)

Pass a scoped read/write token in the `Authorization` header (never expose tokens in command-line process listings in production; use `-datasource.bearerTokenFile` / `-remoteWrite.bearerTokenFile`):

```bash
vmalert \
  -rule=/etc/hourwing/checkout-alerts.yml \
  -datasource.url=https://hourwing.internal/r/checkout:prod \
  -datasource.bearerTokenFile=/etc/hourwing/checkout-alert.token \
  -remoteWrite.url=https://hourwing.internal/r/checkout:prod/api/v1/write \
  -remoteWrite.bearerTokenFile=/etc/hourwing/checkout-alert.token \
  -notifier.url=http://alertmanager.internal:9093 \
  -evaluationInterval=30s
```

---

## 5. Grafana-Managed Alerting Provisioning

Configure a standard Prometheus datasource in Grafana (`provisioning/datasources/hourwing.yaml`):

```yaml
apiVersion: 1
datasources:
  - name: Hourwing Internal
    type: prometheus
    access: proxy
    url: http://127.0.0.1:9201/r/hourwing-internal
    isDefault: false
    jsonData:
      httpMethod: POST
      timeInterval: 15s

  - name: Hourwing Checkout Prod
    type: prometheus
    access: proxy
    url: http://127.0.0.1:9201/r/checkout:prod
    jsonData:
      httpMethod: POST
      timeInterval: 15s
      httpHeaderName1: Authorization
    secureJsonData:
      httpHeaderValue1: "Bearer ${HOURWING_CHECKOUT_TOKEN}"
```

Point Grafana Alert Rules at the datasource UID using standard PromQL expressions (such as the rules in §2 and §3). Because Hourwing supports `/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/label/<name>/values`, and `/api/v1/series`, both Grafana Explore autocomplete and Grafana Alerting work out of the box.

---

## 6. Automated Rule Verification

Every PromQL `expr:` in this guide is verified in CI by `hourwing-promql`'s unit test suite (`alerting_guide_promql_expressions_parse_cleanly`), ensuring every documented expression parses cleanly with Hourwing's PromQL parser.
