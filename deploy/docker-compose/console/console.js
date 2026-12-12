"use strict";

const $ = (id) => document.getElementById(id);

const I18N = {
  zh: {
    page_title: "Hourwing Console — 集群拓扑与引擎自监控",
    nav_home: "首页",
    nav_bench: "压测报告",
    nav_grafana: "真实数据 (Grafana)",
    nav_console: "控制台",
    kicker: "HOURWING NATIVE CONSOLE · ENGINE SELF-OBSERVABILITY",
    title: "集群拓扑与引擎自监控控制台",
    subtitle:
      "直接读取 Hourwing 引擎原生 /api/v1/status/cluster 与独立自监控租户 hourwing-internal，无需依赖外部 Prometheus 即可实时巡检 Raft 共识、存算角色、主机硬件规格、百万级活跃序列分布与 RF=2 Tablet 水位。",
    btn_refresh: "立即刷新",
    auto_refresh: "每 10s 自动刷新",
    updated_prefix: "更新时间：",
    nodes_kicker: "TOPOLOGY & ROLES",
    nodes_title: "节点与存算分离角色（Gateway / Storage）",
    col_node: "节点",
    col_role: "角色",
    col_state: "状态",
    col_leader: "Raft Leader",
    col_tablets: "主 / 备 Tablet",
    col_node_series: "主分片活跃序列",
    col_rss: "常驻内存 (RSS)",
    col_compact: "合并 / TTL 过期",
    col_wal: "活跃 WAL / 已封存",
    col_peer: "内部通信地址",
    tablets_kicker: "PACIFICA RF=2 PLACEMENT",
    tablets_title: "RF=2 Tablet 主备分布与强一致提交水位",
    routes_kicker: "ROUTEKEY ISOLATION",
    routes_title: "活跃 RouteKey 租户与自监控策略",
    tsdb_kicker: "CLUSTER CARDINALITY BY ROUTEKEY",
    tsdb_title: "全集群活跃序列分布（按 RouteKey 租户）",
    col_metric: "租户 / 指标",
    col_series: "活跃序列数",
    promql_kicker: "BUILT-IN SELF-MONITORING QUERY",
    promql_title: "自监控与多租户即时查询（PromQL）",
    open_grafana_explore: "在 Grafana Explore 中做曲线与多维探索 →",
    label_scope: "作用域",
    btn_run: "执行查询",
    col_series_labels: "序列标签",
    col_value: "最新值",
    col_ts: "时间戳",
    cli_kicker: "OPERATOR CLI",
    cli_title: "命令行巡检与外部无循环依赖采集",
    cli1_t: "命令行查看集群状态（零依赖）",
    cli2_t: "自监控指标与独立外部 Prometheus 采集",
    kpi_cluster: "集群与存算架构",
    kpi_series: "全集群活跃序列 (RF=2)",
    kpi_raft: "Raft 共识状态",
    kpi_nodes: "存储节点在线",
    kpi_tablets: "RF=2 Tablet 租约",
    kpi_rss: "集群内存 / 主机规格",
    no_data: "暂无数据",
    query_empty: "返回 0 条序列（请确认目标作用域已有数据）",
  },
  en: {
    page_title: "Hourwing Console — Native Cluster & Self-Observability",
    nav_home: "Home",
    nav_bench: "Benchmarks",
    nav_grafana: "Live Data (Grafana)",
    nav_console: "Console",
    kicker: "HOURWING NATIVE CONSOLE · ENGINE SELF-OBSERVABILITY",
    title: "Cluster Topology & Engine Self-Observability Console",
    subtitle:
      "Reads Hourwing's native /api/v1/status/cluster and isolated hourwing-internal self-monitoring scope directly — inspect Raft consensus, gateway/storage roles, host hardware specs, multi-million active series, and RF=2 tablet watermarks with zero external dependencies.",
    btn_refresh: "Refresh",
    auto_refresh: "Auto-refresh every 10s",
    updated_prefix: "Updated: ",
    nodes_kicker: "TOPOLOGY & ROLES",
    nodes_title: "Nodes & Compute/Storage Separation (Gateway / Storage)",
    col_node: "Node",
    col_role: "Role",
    col_state: "State",
    col_leader: "Raft Leader",
    col_tablets: "Primary / Backup",
    col_node_series: "Active Series",
    col_rss: "Resident RAM (RSS)",
    col_compact: "Compactions / TTL Exp",
    col_wal: "Active WAL / Closed",
    col_peer: "Peer RPC Address",
    tablets_kicker: "PACIFICA RF=2 PLACEMENT",
    tablets_title: "RF=2 Tablet Placement & Committed Watermarks",
    routes_kicker: "ROUTEKEY ISOLATION",
    routes_title: "Active RouteKey Scopes & Self-Monitoring Policy",
    tsdb_kicker: "CLUSTER CARDINALITY BY ROUTEKEY",
    tsdb_title: "Live Cluster Active Series by RouteKey",
    col_metric: "RouteKey / Metric",
    col_series: "Active Series",
    promql_kicker: "BUILT-IN SELF-MONITORING QUERY",
    promql_title: "Instant Self-Monitoring & Multi-Tenant PromQL Runner",
    open_grafana_explore: "Open Grafana Explore for full graphs & analysis →",
    label_scope: "Scope",
    btn_run: "Run Query",
    col_series_labels: "Series Labels",
    col_value: "Value",
    col_ts: "Timestamp",
    cli_kicker: "OPERATOR CLI",
    cli_title: "Operator CLI & Zero-Circular-Dependency External Scrape",
    cli1_t: "Inspect cluster status from CLI (zero deps)",
    cli2_t: "Query built-in self-monitoring & external Prometheus scrape",
    kpi_cluster: "Cluster & Separation",
    kpi_series: "Live Active Series (RF=2)",
    kpi_raft: "Raft Consensus",
    kpi_nodes: "Storage Nodes Online",
    kpi_tablets: "RF=2 Active Leases",
    kpi_rss: "Cluster RSS / Host Spec",
    no_data: "No data",
    query_empty: "0 series returned (check scope or wait for next self-monitoring tick)",
  },
};

let activeLang = "zh";
let lastClusterData = null;
let lastTsdbData = null;
let timerId = null;

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function detectLang() {
  try {
    const param = new URLSearchParams(window.location.search).get("lang");
    if (param === "en" || param === "zh") return param;
    const saved = localStorage.getItem("hourwing_lang");
    if (saved === "en" || saved === "zh") return saved;
  } catch {
    // ignore
  }
  return "en";
}

function applyLang(lang) {
  activeLang = lang === "en" ? "en" : "zh";
  const dict = I18N[activeLang];
  document.documentElement.lang = activeLang === "en" ? "en" : "zh-CN";
  document.title = dict.page_title;
  document.querySelectorAll("[data-i18n]").forEach((node) => {
    const key = node.getAttribute("data-i18n");
    if (key && dict[key]) node.textContent = dict[key];
  });
  const btn = $("console-lang-toggle");
  if (btn) btn.textContent = activeLang === "en" ? "中文" : "EN";
  try {
    localStorage.setItem("hourwing_lang", activeLang);
  } catch {
    // ignore
  }
  if (lastClusterData) renderCluster(lastClusterData);
  if (lastTsdbData) renderTsdb(lastTsdbData);
}

function fmtBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes === null || bytes === undefined) return "—";
  if (bytes >= 1073741824) return (bytes / 1073741824).toFixed(2) + " GiB";
  if (bytes >= 1048576) return (bytes / 1048576).toFixed(1) + " MiB";
  if (bytes >= 1024) return (bytes / 1024).toFixed(1) + " KiB";
  return bytes + " B";
}

function fmtDurationMs(ms) {
  if (!Number.isFinite(ms) || ms === null || ms === undefined) return activeLang === "en" ? "infinite" : "永久保留";
  if (ms % 86400000 === 0) return (ms / 86400000) + "d";
  if (ms % 3600000 === 0) return (ms / 3600000) + "h";
  if (ms % 60000 === 0) return (ms / 60000) + "m";
  if (ms % 1000 === 0) return (ms / 1000) + "s";
  return ms + "ms";
}

function fmtInt(n) {
  if (!Number.isFinite(n)) return "—";
  return new Intl.NumberFormat(activeLang === "en" ? "en-US" : "zh-CN", { maximumFractionDigits: 0 }).format(n);
}

function roleBadge(role) {
  const r = String(role || "all").toLowerCase();
  const cls = r === "gateway" ? "role-badge role-gateway" : r === "storage" ? "role-badge role-storage" : "role-badge role-all";
  return el("span", cls, r);
}

function fmtHostSpec(hostObj) {
  if (!hostObj || typeof hostObj !== "object") return "—";
  const vcpus = Number(hostObj.vcpus);
  const mem = Number(hostObj.memory_total_bytes || 0);
  const memGib = mem > 0 ? Math.round(mem / 1073741824) + " GiB" : "—";
  const arch = hostObj.arch || "—";
  const model = hostObj.cpu_model && hostObj.cpu_model !== "General Processors"
    ? hostObj.cpu_model.replace(/\(R\)|CPU @.*$/g, "").trim()
    : (hostObj.cpu_vendor === "AuthenticAMD" ? "AMD EPYC" : arch);
  return `${vcpus > 0 ? vcpus : "—"} vCPU / ${memGib} RAM (${model})`;
}

function secondaryState(tablet) {
  if (tablet.secondary_node == null) return "Missing";
  if (tablet.secondary_healthy === false) return "Down";
  if (tablet.secondary_healthy !== true) return "Unknown";
  if (tablet.secondary_caught_up === false) {
    return tablet.secondary_backfill_started ? "Backfilling" : "Interim";
  }
  if (tablet.secondary_caught_up !== true ||
      !Number.isSafeInteger(tablet.primary_committed_seq) ||
      !Number.isSafeInteger(tablet.secondary_committed_seq)) return "Unknown";
  return tablet.secondary_committed_seq === tablet.primary_committed_seq ? "Synced" : "Catching up";
}

function repairSummary(node) {
  const repair = node.repair;
  if (!repair || (!repair.backfill_slices && !repair.last_backfill_failure)) return "";
  const en = activeLang === "en";
  const when = (ms) => new Date(ms).toLocaleString(en ? "en-US" : "zh-CN");
  const parts = [`node-${node.node_id}`, en ? "Backfill since start" : "启动后回填",
    `${fmtInt(repair.backfill_rows)} ${en ? "rows" : "行"}`, fmtBytes(repair.backfill_bytes)];
  if (repair.last_backfill_success_ms) {
    parts.push(`${en ? "Last success" : "最近成功"} ${when(repair.last_backfill_success_ms)}`);
  }
  const failure = repair.last_backfill_failure;
  if (failure) {
    const sources = Object.entries(failure.sources).map(([id, stage]) => `node-${id} (${stage})`);
    parts.push(`${en ? "Last failure" : "最近失败"} ${when(failure.timestamp_ms)} · Tablet #${failure.tablet}`,
      sources.join(", ") || (en ? "No source" : "无可用来源"));
  }
  return parts.join(" · ");
}

function renderCluster(data) {
  const dict = I18N[activeLang];
  const selfInfo = data.self || {};
  const summary = data.summary || {};
  const raft = data.raft || {};
  const nodes = Array.isArray(data.nodes) ? data.nodes : [];
  const tablets = Array.isArray(data.tablets) ? data.tablets : [];
  const routes = Array.isArray(data.routes) ? data.routes : [];

  const healthyNodes = nodes.filter((n) => n.healthy).length;
  const leasesOk = tablets.filter((t) => t.primary_lease_valid).length;
  const allHealthy = Boolean(selfInfo.healthy) && healthyNodes === nodes.length && nodes.length > 0 &&
    tablets.length > 0 && tablets.every((tablet) => tablet.primary_caught_up === true &&
      tablet.primary_healthy && tablet.primary_lease_valid && secondaryState(tablet) === "Synced");
  const totalActiveSeries = Number(summary.total_active_series || 0);
  const clusterName = data.cluster || "hourwing";
  const isGateway = selfInfo.role === "gateway";
  const storageHost = summary.storage_host || nodes[0]?.host || (!isGateway ? selfInfo.host : null);
  const gatewayHost = summary.gateway_host || (isGateway ? selfInfo.host : null);

  const hostBar = $("host-spec-bar");
  if (hostBar) {
    const en = activeLang === "en";
    const build = data.build ? ` · ${en ? "Build" : "构建"} ${data.build}` : "";
    const pills = [
      el("span", "spec-pill", `${en ? "Cluster" : "集群"} ${clusterName}${build}`),
      el("span", "spec-pill", `RF=2 · ${tablets.length} Tablets`),
    ];
    if (storageHost) {
      pills.push(el("span", "spec-pill spec-pill-storage", `${en ? "Storage" : "存储"} · ${fmtHostSpec(storageHost)}`));
    }
    if (gatewayHost) {
      pills.push(el("span", "spec-pill", `${en ? "Gateway" : "网关"} · ${fmtHostSpec(gatewayHost)}`));
    }
    hostBar.replaceChildren(...pills);
  }

  const pill = $("health-pill");
  if (pill) {
    pill.textContent = allHealthy ? "HEALTHY" : "DEGRADED";
    pill.className = "status-pill " + (allHealthy ? "pill-ok" : "pill-warn");
  }

  let totalRss = Number.isFinite(selfInfo.rss_bytes) && selfInfo.role === "gateway" ? selfInfo.rss_bytes : 0;
  let storageRss = 0;
  for (const n of nodes) {
    if (Number.isFinite(n.rss_bytes)) {
      totalRss += n.rss_bytes;
      storageRss += n.rss_bytes;
    }
  }
  const bytesPerSeries = totalActiveSeries > 0 && storageRss > 0
    ? `${(storageRss / totalActiveSeries / 1024).toFixed(2)} KiB/series (RF=2)`
    : `gateway=${fmtBytes(selfInfo.rss_bytes)}`;

  const kpiGrid = $("kpi-grid");
  kpiGrid.replaceChildren();
  const kpis = [
    {
      label: dict.kpi_series,
      val: totalActiveSeries > 0 ? fmtInt(totalActiveSeries) : "—",
      sub: totalActiveSeries > 0
        ? (activeLang === "en"
            ? `RF=2 target: ${fmtInt(totalActiveSeries * 2)} copies · ${bytesPerSeries}`
            : `双副本目标 ${fmtInt(totalActiveSeries * 2)} 份 · ${bytesPerSeries}`)
        : (activeLang === "en" ? "Warming up series..." : "等待序列加载..."),
    },
    {
      label: dict.kpi_rss,
      val: storageRss > 0 ? fmtBytes(storageRss) : (totalRss > 0 ? fmtBytes(totalRss) : "—"),
      sub: fmtHostSpec(storageHost),
    },
    {
      label: dict.kpi_cluster,
      val: clusterName,
      sub: `role=${selfInfo.role || "all"} · ${data.allocator || "system"} · up ${fmtInt(selfInfo.uptime_seconds || 0)}s`,
    },
    {
      label: dict.kpi_raft,
      val: raft.leader ? `Leader: node-${raft.leader}` : "No Leader",
      sub: `term=${raft.term ?? "—"} · catalog v${raft.catalog_version ?? 0}`,
    },
    {
      label: dict.kpi_nodes,
      val: `${healthyNodes} / ${nodes.length} UP`,
      sub: selfInfo.role === "gateway" ? "+ stateless gateway (--role=gateway)" : `mode=${data.mode || "product"}`,
    },
    {
      label: dict.kpi_tablets,
      val: `${leasesOk} / ${tablets.length}`,
      sub: `retention=${fmtDurationMs(selfInfo.retention_period_ms ?? nodes[0]?.retention_period_ms)}`,
    },
  ];
  for (const k of kpis) {
    const card = el("article", "kpi-card");
    card.append(el("div", "kpi-label", k.label), el("div", "kpi-val", k.val), el("div", "kpi-sub", k.sub));
    kpiGrid.append(card);
  }

  // Raft chips
  const raftSummary = $("raft-summary");
  raftSummary.replaceChildren(
    el("span", "chip", `Leader: node-${raft.leader ?? "—"}`),
    el("span", "chip", `Term: ${raft.term ?? "—"}`),
    el("span", "chip", `Voters: [${(raft.members || []).join(", ")}]`),
  );

  // Nodes table (show gateway entry first if running separated gateway!)
  const tbody = $("nodes-tbody");
  tbody.replaceChildren();
  if (selfInfo.role === "gateway") {
    const tr = el("tr");
    const tdRole = el("td");
    tdRole.append(roleBadge("gateway"));
    const tdState = el("td");
    tdState.append(el("span", "status-pill " + (selfInfo.healthy ? "pill-ok" : "pill-err"), selfInfo.healthy ? "UP" : "DOWN"));
    tr.append(
      el("td", "", "gateway (HTTP entry)"),
      tdRole,
      tdState,
      el("td", "", "—"),
      el("td", "num", "stateless"),
      el("td", "num", "0"),
      el("td", "num", fmtBytes(selfInfo.rss_bytes)),
      el("td", "num", "—"),
      el("td", "num", "0 disk"),
      el("td", "", "HTTP / PeerRPC"),
    );
    tbody.append(tr);
  }
  for (const n of nodes) {
    const tr = el("tr");
    const tdRole = el("td");
    tdRole.append(roleBadge(n.role));
    const stateText = n.poisoned ? "POISONED" : n.healthy ? "UP" : n.reachable ? "DEGRADED" : "DOWN";
    const stateCls = n.poisoned || !n.reachable ? "pill-err" : n.healthy ? "pill-ok" : "pill-warn";
    const tdState = el("td");
    tdState.append(el("span", "status-pill " + stateCls, stateText));
    const tdLeader = el("td");
    if (n.is_raft_leader) {
      tdLeader.append(el("span", "leader-star", "★ Leader"));
    } else {
      tdLeader.textContent = "Follower";
    }
    const maint = n.maintenance || {};
    const compactText = maint.compactions !== undefined ? `${fmtInt(maint.compactions)} / ${fmtInt(maint.expired_parts || 0)}` : "—";
    const walText = n.active_wal_segment !== undefined && n.active_wal_segment !== null
      ? `#${n.active_wal_segment} / ${n.closed_wal_segments ?? 0}`
      : "—";
    tr.append(
      el("td", "", `node-${n.node_id}`),
      tdRole,
      tdState,
      tdLeader,
      el("td", "num", `${n.primary_tablets ?? 0} / ${n.secondary_tablets ?? 0}`),
      el("td", "num", fmtInt(n.active_series ?? 0)),
      el("td", "num", fmtBytes(n.rss_bytes)),
      el("td", "num", compactText),
      el("td", "num", walText),
      el("td", "", n.peer_addr || "—"),
    );
    tbody.append(tr);
  }

  // Tablets RF=2 placement grid
  const maxSeq = tablets.reduce((m, t) => Math.max(m, Number(t.primary_committed_seq || 0)), 0);
  const tSummary = $("tablets-summary");
  tSummary.replaceChildren(
    el("span", "chip", `${tablets.length} Tablets (RF=2)`),
    el("span", "chip", `Leases: ${leasesOk}/${tablets.length}`),
    el("span", "chip", `Max seq: ${fmtInt(maxSeq)}`),
  );
  for (const node of nodes) {
    const progress = repairSummary(node);
    if (progress) tSummary.append(el("span", "chip", progress));
  }

  const tGrid = $("tablets-grid");
  tGrid.replaceChildren();
  for (const t of tablets) {
    const card = el("article", "tablet-card");
    const head = el("div", "tablet-head");
    head.append(
      el("span", "tablet-id", `Tablet #${t.tablet_id}`),
      el("span", "tablet-slots", `slots ${t.slot_start}..${t.slot_end} · e${t.epoch}`),
    );
    const priRow = el("div", "replica-row");
    const priLeft = el("span");
    priLeft.append(el("span", "replica-tag tag-pri", "PRI"), document.createTextNode(` node-${t.primary_node}`));
    priRow.append(
      priLeft,
      el("span", "", `${t.primary_lease_valid ? "Lease OK" : "No Lease"}${t.primary_caught_up === false ? " · Backfilling" : ""} · seq=${fmtInt(t.primary_committed_seq || 0)}`),
    );

    const secRow = el("div", "replica-row");
    if (t.secondary_node !== null && t.secondary_node !== undefined) {
      const secLeft = el("span");
      secLeft.append(el("span", "replica-tag tag-sec", "SEC"), document.createTextNode(` node-${t.secondary_node}`));
      secRow.append(
        secLeft,
        el("span", "", `${secondaryState(t)} · seq=${fmtInt(t.secondary_committed_seq || 0)}`),
      );
    } else {
      secRow.append(el("span", "replica-tag tag-sec", "SEC"), el("span", "", "Missing"));
    }
    card.append(head, priRow, secRow);
    tGrid.append(card);
  }

  // RouteKeys & self-monitoring policy
  const rList = $("routes-list");
  rList.replaceChildren();
  const makeRouteBtn = (key, sid, isInternal) => {
    const btn = el("button", isInternal ? "route-pill route-pill-internal" : "route-pill");
    btn.type = "button";
    btn.append(document.createTextNode(key + " "), el("span", "route-scope", `scope=${sid}`));
    btn.addEventListener("click", () => {
      setQueryScope(key);
      if (isInternal) {
        $("query-input").value = "hourwing_self_up";
      } else if (key === "default") {
        $("query-input").value = 'hourwing_demo_signal{instance="s0000"}';
      }
      runPromql();
    });
    return btn;
  };
  rList.append(makeRouteBtn("default", 0, false));
  for (const r of routes) {
    rList.append(makeRouteBtn(r.route_key, r.scope_id, r.route_key === "hourwing-internal"));
  }

  const sm = selfInfo.self_monitoring || {};
  const pBox = $("policy-box");
  pBox.replaceChildren();
  const smText = sm.enabled
    ? (activeLang === "en"
        ? `Built-in Self-Monitoring: ENABLED (every ${fmtDurationMs(sm.interval_ms)} -> isolated RouteKey "${sm.route_key}").`
        : `内置引擎自监控：已启用（每 ${fmtDurationMs(sm.interval_ms)} 写入独立隔离租户 "${sm.route_key}"，不污染业务租户）。`)
    : (activeLang === "en"
        ? "Built-in Self-Monitoring: DISABLED (start with --self-monitoring to record internal metrics)."
        : "内置引擎自监控：未开启（启动时加 --self-monitoring 可启用）。");
  const retText = activeLang === "en"
    ? `Retention TTL: ${fmtDurationMs(selfInfo.retention_period_ms ?? nodes[0]?.retention_period_ms)} · External Prometheus scrapes /metrics independently (zero circular dependency).`
    : `Retention TTL 保留期：${fmtDurationMs(selfInfo.retention_period_ms ?? nodes[0]?.retention_period_ms)} · 外部独立 Prometheus 从旁路抓取 /metrics，彻底消除循环依赖。`;
  pBox.append(el("div", "", smText), el("div", "", retText));
  // Render per-RouteKey active series breakdown right in the Cardinality panel (O(1) works at 4M+ series!)
  const byRoute = Array.isArray(summary.active_series_by_route) ? summary.active_series_by_route : [];
  if (byRoute.length > 0) {
    renderCardinalityByRoute(totalActiveSeries, byRoute);
  }
}

function renderCardinalityByRoute(totalActive, byRoute) {
  const stats = $("tsdb-stats");
  stats.replaceChildren();
  const pairs = [
    [activeLang === "en" ? "Total Active Series" : "全集群活跃序列", fmtInt(totalActive)],
    [activeLang === "en" ? "RF=2 Replica Series" : "RF=2 物理副本序列", fmtInt(totalActive * 2)],
    [activeLang === "en" ? "Active RouteKeys" : "活跃租户数", fmtInt(byRoute.length)],
  ];
  for (const [label, val] of pairs) {
    const box = el("div", "mini-stat");
    box.append(el("div", "mini-stat-label", label), el("div", "mini-stat-val", val));
    stats.append(box);
  }
  const tbody = $("tsdb-top-tbody");
  tbody.replaceChildren();
  for (const row of byRoute.slice(0, 8)) {
    const tr = el("tr");
    tr.append(el("td", "wrap-cell", `${row.route_key} (scope=${row.scope_id})`), el("td", "num", fmtInt(row.active_series)));
    tbody.append(tr);
  }
}

function renderTsdb(data) {
  if (lastClusterData?.summary?.active_series_by_route?.length > 0) {
    return;
  }
  const head = data.headStats || {};
  const stats = $("tsdb-stats");
  stats.replaceChildren();
  const pairs = [
    [activeLang === "en" ? "Active Series" : "活跃序列", fmtInt(head.numSeries)],
    [activeLang === "en" ? "Label Pairs" : "标签对", fmtInt(head.numLabelPairs)],
    [activeLang === "en" ? "Chunks" : "数据块数", fmtInt(head.chunkCount)],
  ];
  for (const [label, val] of pairs) {
    const box = el("div", "mini-stat");
    box.append(el("div", "mini-stat-label", label), el("div", "mini-stat-val", val));
    stats.append(box);
  }
  const tbody = $("tsdb-top-tbody");
  tbody.replaceChildren();
  const top = (data.seriesCountByMetricName || []).slice(0, 6);
  if (top.length === 0) {
    const tr = el("tr");
    const td = el("td", "", I18N[activeLang].no_data);
    td.colSpan = 2;
    tr.append(td);
    tbody.append(tr);
    return;
  }
  for (const row of top) {
    const tr = el("tr");
    tr.append(el("td", "wrap-cell", row.name), el("td", "num", fmtInt(row.value)));
    tbody.append(tr);
  }
}

async function fetchStatus() {
  const errEl = $("console-error");
  try {
    const cResp = await fetch("/api/v1/status/cluster", { cache: "no-store", signal: AbortSignal.timeout(12000) });
    if (!cResp.ok) throw new Error(`HTTP ${cResp.status} from /api/v1/status/cluster`);
    const cJson = await cResp.json();
    if (cJson.status !== "success" || !cJson.data) throw new Error("Invalid cluster status payload");
    lastClusterData = cJson.data;
    renderCluster(lastClusterData);

    // Only fall back to legacy /api/v1/status/tsdb when the engine does not expose O(1) active_series_by_route.
    if (!(lastClusterData.summary?.active_series_by_route?.length > 0)) {
      try {
        const tResp = await fetch("/api/v1/status/tsdb?limit=6", { cache: "no-store", signal: AbortSignal.timeout(8000) });
        if (tResp.ok) {
          const tJson = await tResp.json();
          if (tJson.status === "success" && tJson.data) {
            lastTsdbData = tJson.data;
            renderTsdb(lastTsdbData);
          }
        }
      } catch (_) {
        // Optional legacy fallback; ignore when O(1) cluster status already succeeded.
      }
    }
    errEl.hidden = true;
    const nowStr = new Date().toLocaleTimeString(activeLang === "en" ? "en-US" : "zh-CN", { hour12: false });
    $("last-updated").textContent = I18N[activeLang].updated_prefix + nowStr;
  } catch (err) {
    errEl.hidden = false;
    errEl.textContent = (activeLang === "en" ? "Failed to load cluster status: " : "获取集群状态失败：") + err.message;
    const pill = $("health-pill");
    if (pill) {
      pill.textContent = lastClusterData ? "STALE" : "ERROR";
      pill.className = "status-pill " + (lastClusterData ? "pill-warn" : "pill-err");
    }
  }
}

function formatMetricLabels(metricObj) {
  if (!metricObj || typeof metricObj !== "object") return "{}";
  const name = metricObj.__name__ || "";
  const rest = Object.entries(metricObj)
    .filter(([k]) => k !== "__name__")
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => `${k}="${v}"`);
  return rest.length > 0 ? `${name}{${rest.join(", ")}}` : (name || "{}");
}

async function runPromql() {
  const scope = $("query-scope").value || "hourwing-internal";
  const expr = ($("query-input").value || "").trim();
  const errEl = $("query-error");
  const metaEl = $("query-meta");
  const tbody = $("query-tbody");
  if (!expr) return;

  const base = scope === "default" ? "/api/v1/query" : `/r/${encodeURIComponent(scope)}/api/v1/query`;
  const url = `${base}?query=${encodeURIComponent(expr)}`;
  const t0 = performance.now();
  try {
    const resp = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    if (resp.status === 404 && scope !== "default" && scope !== "hourwing-internal") {
      throw new Error(activeLang === "en" ? `The query route for ${scope} is unavailable on this endpoint.`
        : `此入口未提供 ${scope} 的查询路由。`);
    }
    const payload = await resp.json();
    const dt = (performance.now() - t0).toFixed(1);
    if (!resp.ok || payload.status !== "success") {
      throw new Error(payload.error || `HTTP ${resp.status}`);
    }
    errEl.hidden = true;
    const result = payload.data?.result || [];
    const rType = payload.data?.resultType || "vector";
    metaEl.textContent = `scope=${scope} · type=${rType} · ${result.length} series · ${dt} ms`;

    tbody.replaceChildren();
    if (result.length === 0) {
      const tr = el("tr");
      const td = el("td", "", I18N[activeLang].query_empty);
      td.colSpan = 3;
      tr.append(td);
      tbody.append(tr);
      return;
    }
    for (const item of result.slice(0, 50)) {
      const tr = el("tr");
      const valPair = item.value || (Array.isArray(item.values) ? item.values[item.values.length - 1] : null);
      const tsSec = valPair ? Number(valPair[0]) : NaN;
      const valStr = valPair ? String(valPair[1]) : "—";
      const tsText = Number.isFinite(tsSec)
        ? new Date(tsSec * 1000).toLocaleTimeString(activeLang === "en" ? "en-US" : "zh-CN", { hour12: false })
        : "—";
      tr.append(
        el("td", "wrap-cell", formatMetricLabels(item.metric)),
        el("td", "num", valStr),
        el("td", "num", tsText),
      );
      tbody.append(tr);
    }
  } catch (err) {
    errEl.hidden = false;
    errEl.textContent = (activeLang === "en" ? "Query error: " : "查询失败：") + err.message;
    metaEl.textContent = "";
    tbody.replaceChildren();
  }
}

function resetAutoRefresh() {
  if (timerId !== null) {
    clearInterval(timerId);
    timerId = null;
  }
  if ($("auto-refresh")?.checked) {
    timerId = setInterval(fetchStatus, 10000);
  }
}

function setQueryScope(scopeVal) {
  const input = $("query-scope");
  const textEl = $("query-scope-text");
  const menu = $("query-scope-menu");
  if (!input || !menu) return;
  let matched = null;
  for (const opt of menu.querySelectorAll(".hw-select-option")) {
    const isMatch = opt.dataset.value === scopeVal;
    opt.setAttribute("aria-selected", isMatch ? "true" : "false");
    if (isMatch) matched = opt;
  }
  if (!matched) {
    const opt = el("button", "hw-select-option", scopeVal);
    opt.type = "button";
    opt.setAttribute("role", "option");
    opt.dataset.value = scopeVal;
    opt.setAttribute("aria-selected", "true");
    opt.addEventListener("click", () => {
      setQueryScope(scopeVal);
      closeScopeMenu();
    });
    menu.append(opt);
    matched = opt;
  }
  input.value = scopeVal;
  if (textEl) textEl.textContent = matched.textContent;
}

function closeScopeMenu() {
  const btn = $("query-scope-btn");
  const menu = $("query-scope-menu");
  if (menu) menu.hidden = true;
  if (btn) btn.setAttribute("aria-expanded", "false");
}

function initScopeDropdown() {
  const wrap = $("query-scope-wrap");
  const btn = $("query-scope-btn");
  const menu = $("query-scope-menu");
  if (!wrap || !btn || !menu) return;
  btn.addEventListener("click", (e) => {
    e.stopPropagation();
    const opening = menu.hidden;
    menu.hidden = !opening;
    btn.setAttribute("aria-expanded", opening ? "true" : "false");
  });
  for (const opt of menu.querySelectorAll(".hw-select-option")) {
    opt.addEventListener("click", () => {
      setQueryScope(opt.dataset.value || "hourwing-internal");
      closeScopeMenu();
    });
  }
  document.addEventListener("click", (e) => {
    if (!wrap.contains(e.target)) closeScopeMenu();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeScopeMenu();
  });
}

document.addEventListener("DOMContentLoaded", () => {
  applyLang(detectLang());
  initScopeDropdown();
  fetchStatus();
  runPromql();
  resetAutoRefresh();

  $("console-lang-toggle")?.addEventListener("click", () => {
    applyLang(activeLang === "en" ? "zh" : "en");
  });
  $("refresh-btn")?.addEventListener("click", () => {
    fetchStatus();
    runPromql();
  });
  $("auto-refresh")?.addEventListener("change", resetAutoRefresh);
  $("promql-form")?.addEventListener("submit", (e) => {
    e.preventDefault();
    runPromql();
  });
  document.querySelectorAll(".preset-chip").forEach((btn) => {
    btn.addEventListener("click", () => {
      const scope = btn.getAttribute("data-scope") || "hourwing-internal";
      const expr = btn.getAttribute("data-expr") || "hourwing_self_up";
      setQueryScope(scope);
      $("query-input").value = expr;
      runPromql();
    });
  });
});
