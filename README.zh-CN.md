# Hourwing

**强一致、高兼容、单二进制的 Rust 分布式时序数据库。**

[English](README.md) | 简体中文

---

## 为什么选择 Hourwing？

Hourwing 在单个 Rust 可执行文件中集成 OpenRaft 控制面、PacificA RF=2 主备复制、PromQL、RouteKey 多租户路由和数据保留期管理。Remote Write 等待主备两个副本的 WAL 同步落盘后才返回成功。

### 同机实测对照

Hourwing v8 与 VictoriaMetrics v1.158.0-cluster 在同一台 Linux 主机、同一块 ext4 SSD 上测试，各进程使用独立数据目录。两套系统的内存上限均为 12 GiB。写入对照使用 4 vCPU，表中取三轮中位数。租户隔离实验的 CPU 配额为 3 核。正式三机、千万序列 G7 门禁仍待验证。[门禁定义与实测记录](docs/gates.json)

| 指标 | Hourwing（RF=2，两副本同步落盘后确认） | VictoriaMetrics v1.158.0-cluster（RF=2，异步确认） | 结果 |
| --- | ---: | ---: | --- |
| 200 万序列写入吞吐，完整 60 秒 | 529,467 点/秒 | 429,733 点/秒 | Hourwing 高 23.2% |
| 同轮写入吞吐，最后 30 秒 | 504,267 点/秒 | 574,667 点/秒 | Hourwing 达到 VM 的 87.7% |
| 写入 p99，完整 60 秒 | 301.9 ms | 3,462.9 ms | Hourwing 低 91.3% |
| 每样本 CPU 开销 | 6.80 µs | 9.06 µs | Hourwing 少用 24.9% CPU |
| 稳态常驻内存（RSS） | 4.28 GiB | 4.90 GiB | Hourwing 少用 12.7% 内存 |
| 5,000 序列查询 p99，租户独占 → 邻居十倍负载 | 12.86 → 13.79 ms（1.072×） | 55.08 → 55.41 ms（1.006×） | Hourwing 查询达到 1.10× 目标 |
| 写入 p99，租户独占 → 邻居十倍负载 | 16.08 → 20.60 ms（1.281×） | 1.30 → 2.81 ms（2.173×） | Hourwing 写入超出 1.10× 目标 |
| Prometheus 3.16.0 PromQL 回放 | 2,434 / 2,434 通过 | — | 共 23,312 项检查 |
| 30 分钟长测，10 万序列、15 分钟保留期 | 确认 1,200 万样本，43,723 / 44,011 次查询成功（99.35%） | — | 255 次非故障窗 HTTP 503（0.58%）、33 次故障窗错误（0.07%，互斥）、0 稳态意外错、账本核对 0 差异 |

完整逐轮明细、条件说明与 SHA-256 证据指纹见 [v8 基准对照报告](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md)、[30 分钟稳态与 Retention TTL 长测报告](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) 与 [docs/gates.json](docs/gates.json)。正式三台 CVM 千万序列门禁（`M1-G7`）尚未执行。

---

## 核心特性

- **RF=2 双盘强一致零丢数**：写入必须在主备双副本完成共享 WAL 组提交与 `fdatasync` 后才返回 HTTP 204；经 [TLA+/TLC 形式化验证](specs/tla/) 与 23,000 种子确定性故障矩阵验证，单节点崩溃已确认样本零丢失。
- **100% Prometheus 3.16.0 PromQL 与原生直方图**：通过上游全部 2,434 条求值测试（23,312 次逐点比对），支持分布式局部 `rate()` 下推以及指数桶、自定义桶原生直方图（RW1 + RW2）。
- **`RouteKey` 多租户物理隔离**：支持 `/r/<tenant>/api/v1/...`、`X-Hourwing-Route-Key` 和 `X-Scope-OrgID`，各租户有独立的 L0 分段，单个 L1 块只含一个租户的数据。实测邻居负载升至十倍时，查询 p99 上升 7.2%，写入 p99 上升 28.1%。
- **原子 Retention TTL**：通过 `--retention-period 30d` 或配置中的 `retention_period`（支持重启热改），由后台维护协程通过原子 manifest 发布自动回收过期 L0/L1 分片，零写放大。
- **单二进制，按需存算分离（`--role`）**：默认 `--role=all` 极简部署；生产扩容时可使用同一二进制拆分为无状态计算/查询网关（`--role=gateway`，零本地盘、零 Raft 投票）与专用存储节点（`--role=storage`），既保留单二进制运维红利，又能独立横向扩缩容查询与写入接入层。
- **引擎自监控与命令行状态巡检**：开启 `--self-monitoring`（或在 `cluster.json` 配置 `"self_monitoring": true`）即可将节点与集群自监控指标写入独立隔离的 `hourwing-internal` 租户（不依赖外部组件）；配合 `GET /api/v1/status/cluster`、`hourwing status` 与外部独立 Prometheus 抓取 `/metrics`，彻底解除循环依赖。
- **开箱即用可观测性**：内置 `/-/healthy`、`/-/ready`、`/health`、Prometheus `/metrics` 与优雅 `SIGTERM` 排空，无外部依赖。

---

## 30 秒快速体验（三节点 RF=2 集群）

```bash
cd deploy/docker-compose
docker compose up -d --build
```

启动后将自动运行 3 个各用独立数据卷的 Hourwing 节点（32 个 Tablet、7 天保留期）、Prometheus（写入 Node 1）与 Grafana（从 Node 2 跨入口查询并预置集群监控看板）：

```bash
# 1. 检查三节点就绪状态
curl -s http://localhost:9201/-/ready
curl -s http://localhost:9202/-/ready
curl -s http://localhost:9203/-/ready

# 2. 写入 Node 1，从 Node 2 跨入口查回
curl -sG 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# 3. 保持 Node 3 离线，等两个幸存节点接管、查回数据，再用原盘重入。
docker compose stop -t 0 hourwing-3
curl -fsSG --retry 10 --retry-delay 2 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'
docker compose start hourwing-3
```

访问 **http://localhost:3000** 查看预置的 **Hourwing RF=2 Cluster Overview** 看板，详细说明见 [deploy/docker-compose/README.md](deploy/docker-compose/README.md)。

---

## 从源码构建

需要 Rust `1.88.0`：

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing
```

```bash
# 1. 启动专用存储节点（默认 --role all；存算分离时使用 --role storage）
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --tablet-node 1 \
  --role storage \
  --self-monitoring \
  --listen 0.0.0.0:9201 \
  --tablet-bootstrap

# 2. 启动无状态计算/查询网关（零本地盘、无需节点号、可水平扩缩容）
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --self-monitoring \
  --listen 0.0.0.0:9200

# 3. 命令行查看集群拓扑、Raft Leader、RF=2 Tablet 水位与自监控状态
hourwing status --url http://127.0.0.1:9200
```

贡献指南见 [CONTRIBUTING.md](CONTRIBUTING.md)，安全漏洞披露流程见 [SECURITY.md](SECURITY.md)，项目采用 [Apache-2.0](LICENSE) 开源协议。
