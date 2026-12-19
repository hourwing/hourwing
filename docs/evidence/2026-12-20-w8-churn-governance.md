# W8 User-Visible Churn Governance Evidence (Single-Host RF=2)

- **Date**: 2026-12-20
- **Environment**: Single host (Apple M4 Pro, 14 CPUs, 48 GiB RAM, macOS arm64, APFS loopback TCP, 3 storage processes, 16 tablets, RF=2 dual-replica synchronous WAL `fdatasync` before HTTP 204 ACK).
- **Binaries**:
  - `hourwing` (release, W8): SHA-256 `70b54c5e86b88b5e6e84f275af5249fca825112df40d0a7a07f0f86052300535`
  - `hourwing-loadgen` (release): SHA-256 `3659ffba7ba56ee491ae6c9a6a078e4334f1547589e4e75088c2e7036c630de6`
- **Design**: [high-cardinality.md#w8-user-visible-churn-governance-design-comparison-2026-12-20](../design-proposals/high-cardinality.md#w8-user-visible-churn-governance-design-comparison-2026-12-20)
- **Receipts**: [`2026-12-20-w8-churn-governance.json`](2026-12-20-w8-churn-governance.json)
- **Scope note**: Single-host engineering verification only; formal gate verdicts remain for independent review. Zero disk, WAL, manifest, or `SeriesId` format changes were introduced.

---

## 1. Summary of W8(a)–(d) Results

| Check | Requirement | Observed Result | Verdict |
| --- | --- | --- | --- |
| **W8(a)** | Top-N active series & new-series rate by tenant, product, metric, label (API + Console) | `GET /api/v1/status/cardinality` (cluster-wide via read-only RPC 34 with mixed-version fallback + tenant-isolated `/r/<route_key>/api/v1/status/cardinality`) & Console `#governance` view; `0` diffs against independent `GovernanceLedger` across `2,500` series (incl. `200` warm refreshes) | **PASS** |
| **W8(b)** | Per-product quota HTTP `429` names tripped quota & top contributors | Both `max_active_series` and `new_series_burst`/`max_new_series_per_hour` 429 bodies name the exact quota, product target, observed vs limit, top contributing metric, and changing label (excluding static labels & raw `ScopeId`); unaffected tenant writes continue at HTTP `204` | **PASS** |
| **W8(c)** | Windowed churn attribution to changing labels & product | Isolates all 4 changing labels (`pod` `72.16%`, `shard` `12.00%`, `instance` `11.84%`, `error_code` `4.00%`; `2,500 / 2,500` attributed) while assigning `0%` to all 4 static labels (`cluster`, `env`, `region`, `service`) | **PASS** |
| **W8(d)** | Ground-truth parity & write throughput drop `≤ 3%` when enabled | Exact `0`-error parity on `2,500` truth series and `120,000` churned loadgen series; 3-pair alternating ON vs OFF median throughput drop **`+0.13%`** (steady 20k) and **`-0.45%`** (20% churn, 120k unique series); total sketch memory **`56,016 B`** (`54.7 KiB`) | **PASS** |

---

## 2. Independent Ground-Truth & Quota 429 Verification (`churn-governance.py truth`)

Multi-tenant 3-node RF=2 cluster (`16` tablets) ingested `2,500` unique series across 3 products (`acme:payments` `1,500`, `acme:orders` `700`, `beta:search` `300`) plus `200` warm timestamp refreshes:

- **Exact ledger parity (`truth_errors: []`)**:
  - Totals: `active_series = 2,500`, `new_series_in_window = 2,500`, `attributed_new_series = 2,500` (`overflow_active_series = 0`, `tracked_schemas = 12`, `sketch_bytes = 15,840 B`).
  - Tenants: `acme = 2,200`, `beta = 300` (exact match).
  - Products: `acme:payments = 1,500`, `acme:orders = 700`, `beta:search = 300` (exact match).
  - Metrics & labels: every metric and label active & new count matched `GovernanceLedger` with `0` error.
- **Changing-label attribution (`W8(c)`)**:

| Label | Attributed New Series | Churn Share | Distinct New Values (Sketch) | New Series Carrying Label | Top Products / Metrics |
| --- | ---: | ---: | ---: | ---: | --- |
| `pod` | 1,804 | 72.16% | 2,206 | 2,100 | `acme:payments`, `acme:orders` / `http_requests_total`, `order_latency_seconds` |
| `shard` | 300 | 12.00% | 282 | 300 | `beta:search` / `search_qps` |
| `instance` | 296 | 11.84% | 644 | 600 | `acme:orders` / `order_latency_seconds` |
| `error_code` | 100 | 4.00% | 94 | 100 | `acme:orders` / `order_errors_total` |
| `cluster`, `env`, `region`, `service` *(static)* | **0** | **0.00%** | **1** | 300–1,800 | Not attributed (invariant in window) |

- **Tenant isolation**: `GET /r/beta:search/api/v1/status/cardinality?window=15m` returned `active_series = 300`, changing label `["shard"]`, and zero occurrences of `acme` or `http_requests_total`.
- **Quota HTTP `429` explanations (`W8(b)`)**:
  - `max_active_series=50` on `acme:limited-active`:
    `quota exceeded for active_series (max_active_series=50) on product "acme:limited-active": observed 64 > limit 50; top_metrics=[quota_active_metric(23)]; top_changing_labels=[pod(23 vals, 100.0% churn)]`
  - `new_series_burst=40` on `acme:limited-rate`:
    `quota exceeded for new_series_rate (new_series_burst=40, max_new_series_per_hour=0) on product "acme:limited-rate": observed 45 > limit 40; top_metrics=[quota_rate_metric(20)]; top_changing_labels=[instance(20 vals, 100.0% churn)]`
  - Concurrent writes to unaffected `beta:search` returned HTTP `204`; `/metrics` exposed `hourwing_governance_enabled 1` with zero tenant label leakage.

---

## 3. Write Throughput Overhead (`churn-governance.py overhead`, 3 Alternating Pairs ON vs OFF)

Both conditions ran the **same** release binary (`70b54c5e…`), toggling only `cardinality_quotas.governance_enabled` (`false` vs `true`) in `OFF->ON`, `ON->OFF`, `OFF->ON` order (`hourwing-loadgen`, `15` labels/series, `batch=2000`, `concurrency=16`, `16` tablets, RF=2 sync WAL):

| Workload | OFF sps (3 pairs / median) | ON sps (3 pairs / median) | Paired Drop % (3 pairs / median) | OFF A/A Spread | Max Sketch Bytes (3 nodes) | Bar (`≤ 3.0%`) |
| --- | --- | --- | --- | ---: | ---: | --- |
| **`steady_20k`** (20k active × 40 rounds = 800k samples) | 265.3k, 250.6k, 258.9k / **258.9k** | 244.0k, 254.9k, 258.6k / **254.9k** | +8.05%, −1.72%, +0.13% / **`+0.13%`** | 5.70% | 48,624 B (47.5 KiB) | **PASS** |
| **`churn_20pct_20k`** (20% churn/round, 120k unique series, 480k samples) | 156.8k, 160.7k, 172.9k / **160.7k** | 157.5k, 165.7k, 167.0k / **165.7k** | −0.45%, −3.10%, +3.39% / **`−0.45%`** | 10.01% | 56,016 B (54.7 KiB) | **PASS** |

- On `churn_20pct_20k`, every ON run reported exact `active_series = 120,000` and `new_series_in_window = 120,000` across `30` tracked schemas (`10` metrics × `3` nodes) using only `56,016 B` of sketch memory total.
- Zero per-group memory increase in `ActiveBlocks`: `Stamp` places `schema_id: u32` in the existing 4-byte alignment padding between `ScopeId(u32)` and `expiry(i64)` (`const _: () = assert!(size_of::<Stamp>() == 16 && size_of::<Group>() == 24)`).
