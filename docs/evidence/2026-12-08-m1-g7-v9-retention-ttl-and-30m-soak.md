# M1-G7 Pre-CVM 30-Minute Stability Soak, Retention TTL & Discovery Fix (`266c389` / `5190baa`)

- **Date**: 2026-12-08
- **Commits**:
  - `266c389` — Crash-safe Retention TTL expiration (`--retention-period` / `cluster.json` `retention_period`, manifest-atomic L0/L1 unlink, `retention / 4` L1 merge span cap, restart-independent policy update, `/metrics` counters)
  - `5190baa` — `latest_only` reads + `DISCOVERY_MAX_CANDIDATES` budget for `/api/v1/labels`, `/api/v1/label/<name>/values`, and `/api/v1/series` on 100k+ series clusters
  - `b5e003d` / `93f30e0` — Open-source `README.md` / `README.zh-CN.md`, `CONTRIBUTING.md`, `SECURITY.md`, and 3-node RF=2 Docker Compose quickstart
- **Environment**: Fixed Linux x86_64 host (AMD Zen 2 4 vCPU / 16 GiB RAM / ext4 SSD), real 3-process RF=2 product cluster (`32` tablets, 3 embedded OpenRaft voters, 3 separate on-disk directories, `--threads 2` per node, `--retention-period 15m`).
- **Verdict**: **PASS** (`1,807.24s`, `0` write errors, `0` steady-state query errors, `0` ledger mismatches, `5/5` expired early waves confirmed empty, `39/39` in-retention waves reconciled across all 3 entry nodes, bounded RSS & disk).

## 1. Engineering Changes Verified

1. **Manifest-Atomic Retention TTL (`266c389`)**:
   - Added `TabletPoolConfig.retention_period_ms` (default `None`) and human-readable duration parser (`ms`, `s`, `m`, `h`, `d`, `w`).
   - During `OnlineMaintenance::step`, fully committed L1 parts with `time_window.max_ts < now_unix_ms - retention_ms` and fully committed L0 parts whose sections all fall strictly below cutoff are atomically retired via `MANIFEST` publish before unlinking `.part` files (never touching parts straddling the cutoff or uncommitted data).
   - Capped L1 merge span to `retention / 4` when retention is enabled so short retention windows expire promptly instead of coalescing into multi-day blocks.
   - Exposed `hourwing_tablet_maintenance_expired_parts_total` and `hourwing_storage_retention_period_seconds` on `/metrics`.
   - Verified via 4 integration tests (`hourwing-tablet-store --test retention_ttl`) and restart-identity unit test (`hourwing-cluster --lib product::tests`) in both macOS debug and Linux release builds.
2. **100k+ Series Discovery Fix Caught by Soak (`5190baa`)**:
   - Initial soak startup immediately exposed a real production bug: on a 100,000+ series cluster (`100,001` series), unfiltered `GET /api/v1/labels` and `GET /api/v1/label/<name>/values` hit `422 query selected series budget exceeded` because `pin_product_read_views` applied `PROMQL_MAX_SERIES (100,000)` to discovery reads instead of `DISCOVERY_MAX_CANDIDATES (2,000,000)`, while also transferring all samples across the window.
   - Fixed via `ReadSelection::discovery(...)` (`latest_only: true` + `StreamReadBudget::for_discovery()`), preserving strict `PROMQL_MAX_SERIES` for PromQL and Remote Read while unblocking 100k–2M series Grafana label discovery.

## 2. 30-Minute Mixed-Load Soak & Live Retention TTL Results (`r03-v9-soak30m-full.oBbSAJev`)

- **Workload**: 100,000 active series (`50,000` gauge + `50,000` counter across 20 groups) written every 15s (`120` waves = `12,000,000` RF=2 dual-disk `fdatasync` acknowledged samples across all 3 entry nodes), mixed concurrently with instant dashboard PromQL, wide-window `rate()` range PromQL, unfiltered label/series discovery, recording-rule writebacks (`hw_soak_rec_sum`), and dependent alert-rule readbacks.
- **Retention**: `--retention-period 15m` (`900s`) live on all 3 nodes.

| Phase | Duration | Acked Samples (Write Err) | Write p50 / p95 / p99 | Mixed Queries OK (Steady Err / Fault-Window / 503) | Query p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Warmup** (10 QPS) | 180.0s | 1,200,000 (0) | 37.2 / 83.0 / 99.5 ms | 1,793 (0 / 0 / 0) | 43.5 / 90.6 / 319.6 ms |
| **Normal** (40 QPS target) | 900.2s | 6,000,000 (0) | 170.6 / 282.4 / 342.9 ms | 23,322 (0 / 0 / 84) | 596.5 / 1,811.9 / 2,735.0 ms |
| **Peak Burst** (90 QPS / 48 inf) | 360.2s | 2,400,000 (0) | 296.8 / 482.0 / 567.8 ms | 9,377 (0 / 0 / 135) | 1,348.7 / 3,379.0 / 3,755.7 ms |
| **Recovery + 2 Faults** (40 QPS) | 360.1s | 2,400,000 (0) | 169.4 / 289.8 / 333.9 ms | 9,231 (0 / 33 / 36) | 600.1 / 1,812.1 / 2,118.9 ms |
| **Total** | **1,807.2s** | **12,000,000 (0)** | — | **43,723 / 44,011 OK (99.35%) · 0 steady err / 33 fault-window (0.07%) / 255 non-fault 503 (0.58%)** | — |

> Note on mutually exclusive query accounting (`soak_30m.py:349-356`): every query exception is routed into a single mutually exclusive bucket — `fault_window_err` (`33`, `0.07%`, during Node 2 `SIGTERM` / Node 3 `SIGKILL` injection windows), `throttled_503` (`255`, `0.58%`, fail-closed HTTP `503` overload rejection outside fault windows on saturated 4 vCPU shared host), or `err` (`0` unexpected steady-state errors). Total query attempts = `43,723 + 255 + 33 + 0 = 44,011` (`99.35%` overall success). Query latency percentiles (`p50`/`p95`/`p99`) are computed over succeeded requests (`43,723`) only.

### Fault Injection, Ledger Reconciliation & Resource Convergence

- **Fault 1 — Node 2 graceful `SIGTERM`**: exit code `0`, recovered and rejoined Raft in **`2.623s`**.
- **Fault 2 — Node 3 abrupt `SIGKILL` (`-9`)**: crashed and recovered on disk into Raft in **`0.437s`**.
- **Client 204 Ledger Audit**: `39 / 39` in-retention waves reconciled across all 3 entry nodes with **`0` mismatches, `0` missing, `0` duplicates**; `1,859` recording-rule writebacks and `1,760` dependent alert readbacks succeeded; `631` label/series discovery calls succeeded (`0` errors).
- **Live Retention TTL Proof**: `5 / 5` early waves older than `15m` confirmed empty; `24` post-restart expired part counters observed across all 3 nodes (`16` on Node 1, `4` post-restart on Node 2, `4` post-restart on Node 3).
- **Disk Convergence**: peaked at **`42.22 MiB`** combined across all 3 nodes at minute 18, then dropped via live TTL expiration to **`29.81 MiB`** final (`14.93 + 7.42 + 7.46 MiB`; `1` L0, `35` L1, `3` WAL segments total).
- **Observed 30-Minute Memory Trend**: combined 3-node RSS stayed flat at **`1,101.1 MiB`** (first half max), rose temporarily to **`1,499.5 MiB`** during the 48-concurrent peak burst, and settled back to **`1,020–1,168.2 MiB`** in recovery (bounded trend observed during this 30-minute run).
- **Storage Health**: `0` poisoned flags, `0` maintenance failures (`1,351` compactions, `357` WAL unlinks, `1,099` manifest publications on Node 1 alone).

## 3. Sealed Artifacts (SHA-256)

Run directory on fixed Linux host: `<bench-runs-dir>/r03-v9-soak30m-full.oBbSAJev`

| Artifact | SHA-256 |
| --- | --- |
| `hourwing` Linux release ELF (`5190baa`) | `43fe57812aa7ef9460d1e6aceed00861073721173616eeba2d4780b26a49e494` |
| `out/summary.json` | `cf117ff2e17b5dbe2e91839a19b79080d032052071744f734daf1b27fb23081d` |
| `out/telemetry.jsonl` (60 samples @ 30s) | `de467dca2462e44cd8e68cc4dfb95a3dad179fdcabc438084ee261a1a223cf64` |
| `soak_30m.py` | `fb008d083dbe0ffd2005f8296044b2d3f72058b523dcdae62d56409c289b186e` |
