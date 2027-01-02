"use strict";

const $ = (id) => document.getElementById(id);

const I18N = {
  "zh": {
    "page_title": "Hourwing Console — 集群拓扑与引擎自监控",
    "nav_home": "首页",
    "nav_bench": "压测报告",
    "nav_grafana": "Grafana",
    "nav_console": "控制台",
    "kicker": "集群控制台",
    "btn_refresh": "立即刷新",
    "auto_refresh": "每 10 秒刷新",
    "updated_prefix": "更新时间：",
    "nodes_title": "节点",
    "col_node": "节点",
    "col_role": "角色",
    "col_state": "状态",
    "col_leader": "Raft Leader",
    "col_tablets": "主 / 备 Tablet",
    "col_node_series": "主分片活跃序列",
    "col_rss": "常驻内存 (RSS)",
    "col_compact": "合并 / TTL 过期",
    "col_wal": "活跃 WAL / 已封存",
    "col_peer": "内部通信地址",
    "tablets_title": "分片与副本",
    "routes_title": "选择查询租户",
    "tsdb_title": "各租户序列数",
    "col_metric": "租户 / 指标",
    "col_series": "活跃序列数",
    "promql_title": "即时查询",
    "open_grafana_explore": "在 Grafana 中查询",
    "label_scope": "作用域",
    "btn_run": "执行查询",
    "col_series_labels": "序列标签",
    "col_value": "最新值",
    "col_ts": "时间戳",
    "cli_title": "命令行与采集配置",
    "cli1_t": "命令行查看集群状态（零依赖）",
    "cli2_t": "自监控指标与独立外部 Prometheus 采集",
    "kpi_series": "活跃序列",
    "kpi_nodes": "存储节点",
    "kpi_tablets": "有效主租约",
    "kpi_rss": "存储进程内存",
    "no_data": "暂无数据",
    "query_empty": "返回 0 条序列（请确认目标作用域已有数据）",
    "overview": "概览",
    "replicas": "副本",
    "tenants": "租户",
    "governance": "Churn 治理",
    "query": "查询",
    "gov_churn_title": "Churn 变化标签归因",
    "gov_by_label": "按标签",
    "gov_by_product_label": "按产品 × 标签",
    "gov_window": "窗口",
    "gov_churn_note": "将窗口内的新增序列归因到发生变化的标签键；未变化的静态标签归因占比为 0%。",
    "gov_distinct_note": "窗口按整分钟桶对齐（含当前进行中分钟，如 15m 为 15 个整分钟桶、最多覆盖 899 秒）；新增速率/秒（New / s）以请求窗口时长（window_seconds）为分母。不同标签值数可能为估算值（含变化标签摘要、归因与来源标签榜）。",
    "gov_col_driver": "变化标签",
    "gov_col_distinct": "新增唯一值",
    "gov_col_attributed": "归因新序列",
    "gov_col_share": "占比",
    "gov_col_context": "主要指标",
    "gov_sources_title": "基数来源 Top-N",
    "gov_rank_active": "按活跃",
    "gov_rank_rate": "按新增速率",
    "gov_dim_tenants": "租户",
    "gov_dim_products": "产品",
    "gov_dim_metrics": "指标",
    "gov_dim_labels": "标签",
    "gov_col_source": "来源",
    "gov_col_new": "窗口新增",
    "gov_col_rate": "新增速率/秒",
    "gov_col_quota": "配额使用",
    "gov_col_distinct_short": "新增唯一值",
    "gov_col_products_cnt": "产品数",
    "gov_col_product": "所属产品",
    "gov_kpi_new": "窗口新序列",
    "gov_kpi_rate": "新序列速率",
    "gov_kpi_driver": "首要变化标签",
    "gov_unavailable": "当前后端未开启或不支持 /api/v1/status/cardinality。",
    "gov_disabled": "已通过配置关闭 Churn 治理统计（governance_enabled=false），仅展示各租户活跃总数。",
    "gov_no_churn": "当前窗口内无新增序列变化。",
    "gov_unverified_churn": "数据不完整，无法确认是否存在换代。",
    "gov_partial_prefix": "结果不完整（部分存储节点未返回完整治理数据）",
    "gov_incomplete_badge": "不完整",
    "gov_rate_unsupported": "当前后端版本未提供独立新增速率 Top-N 字段。",
    "docs": "文档",
    "load_title": "各节点活跃序列",
    "memory_title": "各节点内存",
    "show_ram": "查看内存",
    "show_series": "查看序列",
    "coverage_title": "副本健康度",
    "synced": "已同步",
    "partial_status": "状态不完整",
    "not_reported": "同步状态未上报",
    "matching": "主备提交位置一致",
    "different": "提交位置不同",
    "inspect": "查看分片",
    "alerts": "需关注",
    "tablet_id": "分片 ID",
    "previous": "上一页",
    "next": "下一页",
    "examples": "示例",
    "help": "每个值为 1 的进程都在线。可以点选示例，或输入自己的查询后按回车。",
    "unavailable": "不可用",
    "no_lease": "无租约",
    "lease_ok": "租约有效",
    "incomplete": "未确认",
    "Synced": "已同步",
    "Down": "离线",
    "Missing": "缺少副本",
    "Interim": "临时副本",
    "Backfilling": "回填中",
    "Unknown": "未知",
    "Catching up": "追赶中"
  },
  "en": {
    "page_title": "Hourwing Console — Native Cluster & Self-Observability",
    "nav_home": "Home",
    "nav_bench": "Benchmarks",
    "nav_grafana": "Grafana",
    "nav_console": "Console",
    "kicker": "Cluster console",
    "btn_refresh": "Refresh",
    "auto_refresh": "Auto · 10s",
    "updated_prefix": "Updated: ",
    "nodes_title": "Nodes",
    "col_node": "Node",
    "col_role": "Role",
    "col_state": "State",
    "col_leader": "Raft Leader",
    "col_tablets": "Primary / Backup",
    "col_node_series": "Active Series",
    "col_rss": "Resident RAM (RSS)",
    "col_compact": "Compactions / TTL Exp",
    "col_wal": "Active WAL / Closed",
    "col_peer": "Peer RPC Address",
    "tablets_title": "Replica placement",
    "routes_title": "Query by tenant",
    "tsdb_title": "Series by tenant",
    "col_metric": "RouteKey / Metric",
    "col_series": "Active Series",
    "promql_title": "Instant query",
    "open_grafana_explore": "Grafana Explore",
    "label_scope": "Scope",
    "btn_run": "Run Query",
    "col_series_labels": "Series Labels",
    "col_value": "Value",
    "col_ts": "Timestamp",
    "cli_title": "CLI and scrape configuration",
    "cli1_t": "Inspect cluster status from CLI (zero deps)",
    "cli2_t": "Query built-in self-monitoring & external Prometheus scrape",
    "kpi_series": "Active series",
    "kpi_nodes": "Storage nodes",
    "kpi_tablets": "Valid leases",
    "kpi_rss": "Storage RSS",
    "no_data": "No data",
    "query_empty": "0 series returned (check scope or wait for next self-monitoring tick)",
    "overview": "Overview",
    "replicas": "Replicas",
    "tenants": "Tenants",
    "governance": "Governance",
    "query": "PromQL",
    "gov_churn_title": "Churn attribution",
    "gov_by_label": "By label",
    "gov_by_product_label": "Product × label",
    "gov_window": "Window",
    "gov_churn_note": "Attributes new series in the selected window to changing label keys. Invariant labels receive 0%.",
    "gov_distinct_note": "Windows align to whole-minute buckets including the current in-progress minute (e.g., 15m uses 15 buckets covering at most 899s); New / s rates divide by the requested window_seconds. Distinct label value counts (summary, attribution, and label sources) may be estimated.",
    "gov_col_driver": "Changing label",
    "gov_col_distinct": "Distinct values",
    "gov_col_attributed": "Attributed new",
    "gov_col_share": "Share",
    "gov_col_context": "Top metrics",
    "gov_sources_title": "Cardinality sources",
    "gov_rank_active": "By active",
    "gov_rank_rate": "By new / s",
    "gov_dim_tenants": "Tenants",
    "gov_dim_products": "Products",
    "gov_dim_metrics": "Metrics",
    "gov_dim_labels": "Labels",
    "gov_col_source": "Source",
    "gov_col_new": "New (window)",
    "gov_col_rate": "New / s",
    "gov_col_quota": "Quota",
    "gov_col_distinct_short": "Distinct values",
    "gov_col_products_cnt": "Products",
    "gov_col_product": "Product",
    "gov_kpi_new": "New in window",
    "gov_kpi_rate": "New series rate",
    "gov_kpi_driver": "Top changing label",
    "gov_unavailable": "Cardinality governance endpoint (/api/v1/status/cardinality) is unavailable on this backend.",
    "gov_disabled": "Churn governance tracking is disabled (governance_enabled=false); showing active totals only.",
    "gov_no_churn": "No churning labels detected in the selected window.",
    "gov_unverified_churn": "Incomplete data; churn cannot be verified.",
    "gov_partial_prefix": "Partial result (some storage nodes did not return complete governance data)",
    "gov_incomplete_badge": "Incomplete",
    "gov_rate_unsupported": "This backend does not expose independent new-series-rate Top-N fields.",
    "docs": "Docs",
    "load_title": "Active series by node",
    "memory_title": "Memory by node",
    "show_ram": "Show memory",
    "show_series": "Show series",
    "coverage_title": "Replica health",
    "synced": "in sync",
    "partial_status": "Partial data",
    "not_reported": "sync status unknown",
    "matching": "matching commit positions",
    "different": "Commit positions differ",
    "inspect": "Inspect",
    "alerts": "need attention",
    "tablet_id": "Tablet ID",
    "previous": "Previous",
    "next": "Next",
    "examples": "Examples",
    "help": "Each process reporting 1 is up. Choose a sample or press Enter to run your own query.",
    "unavailable": "Unavailable",
    "no_lease": "No lease",
    "lease_ok": "Lease OK",
    "incomplete": "Unverified",
    "Synced": "Synced",
    "Down": "Down",
    "Missing": "Missing",
    "Interim": "Interim",
    "Backfilling": "Backfilling",
    "Unknown": "Unknown",
    "Catching up": "Catching up"
  }
};

let activeLang = "zh";
let lastClusterData = null;
let lastTsdbData = null;
let lastGovData = null;
let govUnavailable = false;
let govWindow = "15m";
let govDim = "top_products";
let govRankMode = "active";
let govAttrMode = "by_label";
let timerId = null;

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

const LANG_STORAGE_KEY = "hourwing_lang_pref";

function detectLang() {
  try {
    localStorage.removeItem("hourwing_lang");
    const param = new URLSearchParams(window.location.search).get("lang");
    if (param === "en" || param === "zh") return param;
    const saved = localStorage.getItem(LANG_STORAGE_KEY);
    if (saved === "en" || saved === "zh") return saved;
  } catch {
    // ignore
  }
  return navigator.language.startsWith("zh") ? "zh" : "en";
}

function applyLang(lang, persist = false) {
  activeLang = lang === "en" ? "en" : "zh";
  const dict = I18N[activeLang];
  document.documentElement.lang = activeLang === "en" ? "en" : "zh-CN";
  document.title = dict.page_title;
  document.querySelectorAll("[data-i18n]").forEach((node) => {
    const key = node.getAttribute("data-i18n");
    if (key && dict[key]) node.textContent = dict[key];
  });
  const btn = $("console-lang-toggle");
  if (btn) {
    btn.textContent = activeLang === "en" ? "中文" : "EN";
    btn.setAttribute("aria-label", activeLang === "en" ? "切换到中文" : "Switch to English");
  }
  if (persist) {
    try {
      localStorage.setItem(LANG_STORAGE_KEY, activeLang);
      const url = new URL(location.href);
      if (url.searchParams.has("lang")) {
        url.searchParams.set("lang", activeLang);
        history.replaceState(null, "", url);
      }
    } catch {
      // ignore
    }
  }
  if (lastClusterData) renderCluster(lastClusterData);
  if (lastTsdbData) renderTsdb(lastTsdbData);
  if (lastGovData || govUnavailable) renderGovernance(lastGovData);
  if (lastQuerySummary) renderQuerySummary();
  if (lastQueryError) renderQueryError();
  updateRefreshState();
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

let selectedPage = 0;
let showMemory = false;
let loading = false;
let lastRefreshError = null;
let lastUpdated;
let queryId = 0;
let lastQuerySummary = null;
let lastQueryError = null;
const pageSize = 24;

// Older cluster reports omit the factor. A missing secondary alone never implies RF=1.
function replicationFactor(data) {
  return data?.replication_factor === 1 ? 1 : 2;
}

function pairState(tablet, rf = 2) {
  if (rf === 1) {
    const primary = [tablet.primary_healthy, tablet.primary_lease_valid, tablet.primary_caught_up];
    if (tablet.primary_node == null || tablet.secondary_node != null || primary.includes(false)) return "issue";
    return primary.every(value => value === true) && Number.isSafeInteger(tablet.primary_committed_seq)
      ? "ok" : "unknown";
  }
  const reported = [tablet.primary_healthy, tablet.primary_lease_valid, tablet.primary_caught_up,
    tablet.secondary_healthy, tablet.secondary_caught_up];
  const positionsKnown = Number.isSafeInteger(tablet.primary_committed_seq) &&
    Number.isSafeInteger(tablet.secondary_committed_seq);
  if (tablet.primary_node == null || tablet.secondary_node == null ||
      tablet.primary_node === tablet.secondary_node || reported.includes(false)) return "issue";
  if (positionsKnown && tablet.primary_committed_seq !== tablet.secondary_committed_seq) return "different";
  return positionsKnown && reported.every(value => value === true) ? "ok" : "unknown";
}

function needsAttention(tablet, rf) {
  const state = pairState(tablet, rf);
  return state === "issue" || state === "different";
}

function selectTablets(tablets, filter, alertsOnly, requestedPage, rf = 2) {
  const visible = tablets.filter(tablet => (!alertsOnly || needsAttention(tablet, rf)) &&
    (!filter || String(tablet.tablet_id) === filter));
  const last = Math.max(Math.ceil(visible.length / pageSize) - 1, 0);
  const current = Math.max(0, Math.min(requestedPage, last));
  return {total: visible.length, last, current, items: visible.slice(current * pageSize, (current + 1) * pageSize)};
}

function renderOverview(nodes, tablets, rf) {
  const dict = I18N[activeLang];
  const okLabel = rf === 1 ? (activeLang === "en" ? "ready" : "就绪") : dict.synced;
  const states = tablets.map(tablet => pairState(tablet, rf));
  const errors = states.filter(state => state === "issue").length;
  const different = states.filter(state => state === "different").length;
  const ready = states.filter(state => state === "ok").length;
  const unknown = tablets.length - ready - errors - different;
  const tally = $("coverage-tally");
  const positionsOnly = rf === 2 && tablets.length > 0 && tablets.every(tablet =>
    tablet.primary_caught_up == null && tablet.secondary_caught_up == null);
  if (positionsOnly) {
    const matching = tablets.filter(tablet => Number.isSafeInteger(tablet.primary_committed_seq) &&
      tablet.primary_committed_seq === tablet.secondary_committed_seq).length;
    tally.replaceChildren(el("strong", "", fmtInt(matching)), " / " + fmtInt(tablets.length) + " " + dict.matching);
  } else {
    tally.replaceChildren(el("strong", "", fmtInt(ready)), " / " + fmtInt(tablets.length) + " " + okLabel);
  }
  $("alerts").hidden = !(errors + different);
  $("alerts").textContent = fmtInt(errors + different);
  const map = $("coverage-map");
  map.replaceChildren();
  const groupSize = Math.max(1, Math.ceil(tablets.length / 64));
  for (let offset = 0; offset < tablets.length; offset += groupSize) {
    const group = tablets.slice(offset, offset + groupSize);
    const groupStates = states.slice(offset, offset + groupSize);
    const state = ["issue", "different", "unknown", "ok"].find(key => groupStates.includes(key));
    const label = groupSize === 1 ? "#" + group[0].tablet_id :
      "#" + group[0].tablet_id + " – #" + group[group.length - 1].tablet_id;
    const block = el("button", state);
    block.type = "button";
    const titles = {issue: dict.alerts, different: dict.different, unknown: dict.not_reported, ok: okLabel};
    block.title = label + " · " + titles[state];
    block.setAttribute("aria-label", block.title);
    block.addEventListener("click", () => {
      $("tablet-filter").value = group[groupStates.indexOf(state)].tablet_id;
      $("needs-attention").checked = false;
      location.hash = "replicas";
    });
    map.append(block);
  }
  const legend = $("coverage-legend");
  legend.replaceChildren();
  if (ready) legend.append(el("span", "ok-key", fmtInt(ready) + " " + okLabel));
  if (positionsOnly) legend.append(el("span", "unknown-key", dict.not_reported));
  else if (unknown) legend.append(el("span", "unknown-key", fmtInt(unknown) + " " + dict.not_reported));
  if (different) legend.append(el("span", "different-key", fmtInt(different) + " " + dict.different));
  if (errors) legend.append(el("span", "warn-key", fmtInt(errors) + " " + dict.alerts));
  const field = showMemory ? "rss_bytes" : "active_series";
  const max = Math.max(1, ...nodes.map(node => Number(node[field]) || 0));
  const chart = $("load-chart");
  chart.replaceChildren();
  $("plot-type").textContent = showMemory ? dict.show_series : dict.show_ram;
  $("load-title").textContent = showMemory ? dict.memory_title : dict.load_title;
  for (const node of nodes) {
    const name = "node-" + node.node_id;
    const row = el("div", "plot-row");
    const bar = el("meter");
    bar.setAttribute("aria-label", name + " " + $("load-title").textContent);
    bar.max = max;
    bar.value = node.reachable ? (node[field] || 0) : 0;
    const value = !node.reachable || node[field] == null || (showMemory && !node[field]) ? "—" :
      showMemory ? fmtBytes(node[field]) : fmtInt(node[field]);
    row.append(el("span", "", name), bar, el("strong", "", value));
    chart.append(row);
  }
  return {errors, partial: positionsOnly || unknown > 0, different};
}

function setQueryScope(value) {
  const select = $("query-scope");
  if (!Array.from(select.options).some(option => option.value === value)) select.add(new Option(value, value));
  select.value = value;
}

function showView() {
  const view = ["query", "replicas", "tenants", "governance"].includes(location.hash.slice(1)) ? location.hash.slice(1) : "overview";
  document.querySelectorAll("[data-view]").forEach(block => { block.hidden = block.dataset.view !== view; });
  document.querySelectorAll(".views a").forEach(link => {
    if (link.hash === "#" + view) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  });
  if (view === "query" && queryId === 0) runPromql();
  if (view === "replicas" && lastClusterData) renderTablets(lastClusterData);
  if (view === "governance") {
    if (lastGovData || govUnavailable) renderGovernance(lastGovData);
    else fetchGovernance();
  }
}

function hasRateRanking(data, dim) {
  return Boolean(data && typeof data === "object" && Array.isArray(data[`${dim}_by_rate`]));
}

function governanceCoverageStatus(data) {
  if (!data || typeof data !== "object") return null;
  const coverage = data.coverage || null;
  const partialNodes = data.partial === true || Number(data.active_only_fallback_nodes || 0) > 0;
  if (!coverage || typeof coverage !== "object") {
    return partialNodes ? "partial_nodes" : null;
  }
  if (typeof coverage.coverage_status === "string" && coverage.coverage_status) {
    return coverage.coverage_status;
  }
  if (partialNodes) return "partial_nodes";

  const hasWindowComplete = typeof coverage.window_complete === "boolean";
  const hasBaselineComplete = typeof coverage.baseline_complete === "boolean";
  const hasBucketStart = typeof coverage.bucket_start_ms === "number" && Number.isFinite(coverage.bucket_start_ms);
  const hasEffectiveStart = typeof coverage.effective_start_ms === "number" && Number.isFinite(coverage.effective_start_ms);
  const hasAsOf = typeof coverage.as_of_ms === "number" && Number.isFinite(coverage.as_of_ms);
  const hasContinuousSince = typeof coverage.continuous_since_ms === "number" && Number.isFinite(coverage.continuous_since_ms);
  const hasReqSecs = typeof coverage.requested_window_seconds === "number"
    && Number.isFinite(coverage.requested_window_seconds)
    && coverage.requested_window_seconds > 0;
  const hasCovSecs = typeof coverage.covered_seconds === "number"
    && Number.isFinite(coverage.covered_seconds)
    && coverage.covered_seconds >= 0;

  if (coverage.history_complete === false) return "history_gap";
  if (hasContinuousSince && hasBucketStart && coverage.continuous_since_ms > coverage.bucket_start_ms) {
    return "history_gap";
  }
  if (hasContinuousSince && hasEffectiveStart && hasBucketStart && coverage.effective_start_ms > coverage.bucket_start_ms) {
    return "history_gap";
  }

  const historyContinuous = coverage.history_complete === true
    || (hasContinuousSince && hasBucketStart && hasEffectiveStart
      && coverage.continuous_since_ms <= coverage.bucket_start_ms
      && coverage.effective_start_ms <= coverage.bucket_start_ms);

  if (hasWindowComplete && hasBaselineComplete && coverage.window_complete && coverage.baseline_complete) {
    return "complete";
  }

  if ((historyContinuous || coverage.window_complete === true) && hasBaselineComplete && !coverage.baseline_complete) {
    return "baseline_incomplete";
  }

  if (
    historyContinuous
    && hasBaselineComplete && coverage.baseline_complete
    && hasWindowComplete && !coverage.window_complete
    && hasBucketStart && hasAsOf && hasReqSecs && hasCovSecs
  ) {
    const windowEndMs = coverage.bucket_start_ms + coverage.requested_window_seconds * 1000;
    const remainingMs = windowEndMs - coverage.as_of_ms;
    const missingSecs = coverage.requested_window_seconds - coverage.covered_seconds;
    if (
      coverage.as_of_ms >= coverage.bucket_start_ms
      && remainingMs > 0
      && remainingMs <= 60000
      && missingSecs > 0
      && missingSecs <= 60
    ) {
      return "current_minute_in_progress";
    }
  }

  return "unknown";
}

function selectGovernanceRows(data, dim, rankMode = "active") {
  if (!data || typeof data !== "object") return [];
  const field = rankMode === "rate" ? `${dim}_by_rate` : dim;
  const rows = Array.isArray(data[field]) ? data[field] : [];
  return rows.map((row) => {
    if (dim === "top_tenants") {
      return {
        name: row.tenant || "—",
        active: Number(row.active_series || 0),
        created: Number(row.new_series || 0),
        rate: Number(row.new_series_per_sec || 0),
        extra: String(row.products ?? "—"),
      };
    }
    if (dim === "top_products") {
      const q = row.quota || {};
      const util = Number.isFinite(q.active_utilization_pct) ? `${q.active_utilization_pct.toFixed(1)}%` : "—";
      const cap = Number.isFinite(q.max_active_series) ? fmtInt(q.max_active_series) : "—";
      const suffix = data.partial ? ` (${I18N[activeLang].gov_incomplete_badge})` : "";
      return {
        name: row.product || "—",
        active: Number(row.active_series || 0),
        created: Number(row.new_series || 0),
        rate: Number(row.new_series_per_sec || 0),
        extra: `${util} / ${cap}${suffix}`,
      };
    }
    if (dim === "top_metrics") {
      return {
        name: row.metric || "—",
        active: Number(row.active_series || 0),
        created: Number(row.new_series || 0),
        rate: Number(row.new_series_per_sec || 0),
        extra: row.product || "—",
      };
    }
    return {
      name: row.label || "—",
      active: Number(row.active_series || 0),
      created: Number(row.new_series || 0),
      rate: Number(row.new_series_per_sec || 0),
      extra: fmtInt(Number(row.distinct_new_values || 0)),
    };
  });
}

function renderGovernance(data) {
  const dict = I18N[activeLang];
  const en = activeLang === "en";
  const distinctNote = $("gov-distinct-note");
  if (distinctNote) distinctNote.textContent = dict.gov_distinct_note;
  const notice = $("gov-notice");
  if (govUnavailable || !data) {
    notice.hidden = false;
    notice.textContent = dict.gov_unavailable;
    $("gov-kpi-grid").replaceChildren();
    $("gov-churn-tbody").replaceChildren();
    $("gov-sources-tbody").replaceChildren();
    return;
  }

  const totals = data.totals || {};
  const coverage = data.coverage || null;
  const isPartial = data.partial === true || Number(data.active_only_fallback_nodes || 0) > 0;
  const covStatus = governanceCoverageStatus(data);
  const currentMinuteOpen = covStatus === "current_minute_in_progress";
  const realCoverageGap = Boolean(
    coverage && !currentMinuteOpen && covStatus !== "complete" && (
      covStatus === "unknown"
      || covStatus === "history_gap"
      || covStatus === "baseline_incomplete"
      || coverage.history_complete === false
      || coverage.baseline_complete === false
      || coverage.window_complete === false
    )
  );
  const overflowActive = Number(totals.overflow_active_series || 0);
  const incompleteNew = Number(totals.incomplete_new_series || 0);
  const noBaselineNew = Number(totals.no_baseline_new_series || 0);
  const recombinationNew = Number(totals.recombination_new_series || 0);

  const notices = [];
  if (data.enabled === false) {
    notices.push(dict.gov_disabled);
  }
  if (isPartial) {
    let reasonSummary = "";
    if (data.failure_reasons && typeof data.failure_reasons === "object") {
      const parts = Object.entries(data.failure_reasons)
        .filter(([, cnt]) => Number(cnt) > 0)
        .map(([k, cnt]) => `${k}: ${cnt}`);
      if (parts.length > 0) reasonSummary = ` [${parts.join(", ")}]`;
    }
    notices.push(`${dict.gov_partial_prefix}${reasonSummary}`);
  }
  if (overflowActive > 0) {
    notices.push(
      en
        ? `${fmtInt(overflowActive)} active series exceeded schema table capacity (overflow)`
        : `${fmtInt(overflowActive)} 条活跃序列超出结构表容量（已溢出）`
    );
  }
  if (coverage && currentMinuteOpen) {
    const covSecs = Math.max(0, Math.floor(Number(coverage.covered_seconds || 0)));
    const covM = Math.floor(covSecs / 60);
    const covS = covSecs % 60;
    const reqMin = Math.max(1, Math.round(Number(coverage.requested_window_seconds || data.window_seconds || 900) / 60));
    const ratioPct = Math.round(Math.min(1, Math.max(0, Number(coverage.coverage_ratio || 0))) * 100);
    const asOf = Number(coverage.as_of_ms || 0) > 0
      ? new Date(Number(coverage.as_of_ms)).toLocaleTimeString(en ? "en-US" : "zh-CN", { hour12: false })
      : "";
    const spanZh = `${covM}分${String(covS).padStart(2, "0")}秒`;
    const spanEn = `${covM}m ${String(covS).padStart(2, "0")}s`;
    notices.push(
      en
        ? `Live minute window in progress: continuously covered ${spanEn} / ${reqMin}m (${ratioPct}%${asOf ? ` as of ${asOf}` : ""}) — current minute still open, no history gap`
        : `实时分钟窗口进行中：已连续覆盖 ${spanZh} / ${reqMin}分钟（${ratioPct}%${asOf ? `，截止 ${asOf}` : ""}），当前分钟尚未结束，无历史缺失`
    );
  } else if (coverage && covStatus === "baseline_incomplete") {
    notices.push(
      en
        ? "Baseline incomplete (memory budget or backfill gap); pure churn cannot be fully verified"
        : "基线不完整（内存预算或回填缺口），无法完整确认纯换代"
    );
  } else if (coverage && covStatus === "history_gap") {
    const covMin = Math.floor(Number(coverage.covered_seconds || 0) / 60);
    const reqMin = Math.max(1, Math.round(Number(coverage.requested_window_seconds || data.window_seconds || 900) / 60));
    const ratioPct = Math.round(Math.min(1, Math.max(0, Number(coverage.coverage_ratio || 0))) * 100);
    const asOf = Number(coverage.as_of_ms || 0) > 0
      ? new Date(Number(coverage.as_of_ms)).toLocaleTimeString(en ? "en-US" : "zh-CN", { hour12: false })
      : "";
    notices.push(
      en
        ? `Covered ${covMin}/${reqMin} min (${ratioPct}%${asOf ? ` as of ${asOf}` : ""}) — pre-restart, handoff, or startup history missing`
        : `已覆盖 ${covMin}/${reqMin} 分钟（${ratioPct}%${asOf ? `，截止 ${asOf}` : ""}），重启、接管或启动前历史缺失`
    );
  } else if (coverage && covStatus === "unknown") {
    const hasRatio = typeof coverage.coverage_ratio === "number" && Number.isFinite(coverage.coverage_ratio);
    const ratioPct = hasRatio ? Math.round(Math.min(1, Math.max(0, coverage.coverage_ratio)) * 100) : null;
    const asOf = Number(coverage.as_of_ms || 0) > 0
      ? new Date(Number(coverage.as_of_ms)).toLocaleTimeString(en ? "en-US" : "zh-CN", { hour12: false })
      : "";
    const detailEn = ratioPct !== null ? ` (${ratioPct}%${asOf ? ` as of ${asOf}` : ""})` : "";
    const detailZh = ratioPct !== null ? `（${ratioPct}%${asOf ? `，截止 ${asOf}` : ""}）` : "";
    notices.push(
      en
        ? `Coverage status unknown${detailEn} — legacy backend did not report full continuity metadata`
        : `覆盖状态未知${detailZh}：旧版后端未提供完整连续性字段，无法确认窗口覆盖完整性`
    );
  }
  if (incompleteNew > 0 || noBaselineNew > 0) {
    notices.push(
      en
        ? `Attribution gap: ${fmtInt(incompleteNew)} incomplete, ${fmtInt(noBaselineNew)} without baseline`
        : `归因缺口：${fmtInt(incompleteNew)} 条不完整，${fmtInt(noBaselineNew)} 条无基线`
    );
  }
  notice.hidden = notices.length === 0;
  notice.textContent = notices.join(" · ");

  const attr = data.churn_attribution || {};
  const pureByLabel = Array.isArray(attr.pure_churn_by_label) ? attr.pure_churn_by_label : [];
  const initByLabel = Array.isArray(attr.initial_distribution) ? attr.initial_distribution : [];
  const byLabel = Array.isArray(attr.by_label) ? attr.by_label : [];
  const topPureDriver = pureByLabel[0] || null;
  const topInitDriver = !topPureDriver && initByLabel.length > 0 ? initByLabel[0] : null;
  const topDriver = topPureDriver || (!initByLabel.length ? byLabel[0] : null);
  const kpiGrid = $("gov-kpi-grid");
  kpiGrid.replaceChildren();
  const winLabel = `${Math.round((data.window_seconds || 900) / 60)}m`;
  const incompleteView = isPartial || realCoverageGap || incompleteNew > 0;
  const hasTrackedSchemas = totals.tracked_schemas !== undefined && totals.tracked_schemas !== null;
  const hasSketchBytes = totals.sketch_bytes !== undefined && totals.sketch_bytes !== null;
  const activeSubParts = [];
  if (hasTrackedSchemas) {
    activeSubParts.push(
      en
        ? `${fmtInt(Number(totals.tracked_schemas || 0))} tracked schemas`
        : `${fmtInt(Number(totals.tracked_schemas || 0))} 个已追踪结构`
    );
  }
  if (overflowActive > 0) {
    activeSubParts.push(
      en ? `${fmtInt(overflowActive)} overflow` : `溢出 ${fmtInt(overflowActive)}`
    );
  }
  if (isPartial) {
    activeSubParts.push(dict.gov_incomplete_badge);
  }
  const newSubParts = [en ? `Window ${winLabel}` : `窗口 ${winLabel}`];
  if (hasSketchBytes) {
    newSubParts.push(
      en
        ? `${fmtBytes(Number(totals.sketch_bytes || 0))} sketches`
        : `摘要内存 ${fmtBytes(Number(totals.sketch_bytes || 0))}`
    );
  }
  const rateSubParts = [
    en
      ? `${fmtInt(Number(totals.attributed_new_series || 0))} attributed`
      : `已归因 ${fmtInt(Number(totals.attributed_new_series || 0))} 条`,
  ];
  if (recombinationNew > 0) {
    rateSubParts.push(
      en ? `${fmtInt(recombinationNew)} recomb` : `重组 ${fmtInt(recombinationNew)}`
    );
  }
  const kpis = [
    {
      label: dict.kpi_series,
      val: fmtInt(Number(totals.active_series || 0)),
      sub: activeSubParts.join(" · ") || (en ? "Scoped view" : "租户视图"),
    },
    {
      label: dict.gov_kpi_new,
      val: fmtInt(Number(totals.new_series_in_window || 0)),
      sub: newSubParts.join(" · "),
    },
    {
      label: dict.gov_kpi_rate,
      val: `${Number(totals.new_series_per_sec || 0).toFixed(2)}/s`,
      sub: rateSubParts.join(" · "),
    },
    {
      label: dict.gov_kpi_driver,
      val: topDriver ? topDriver.label : (topInitDriver ? topInitDriver.label : "—"),
      sub: topDriver
        ? `${Number(topDriver.churn_share_pct || 0).toFixed(1)}% · ${fmtInt(Number(topDriver.distinct_new_values || 0))} ${en ? "vals" : "个值"}${incompleteView ? ` · ${dict.gov_incomplete_badge}` : ""}`
        : topInitDriver
          ? `${Number(topInitDriver.share_pct || 0).toFixed(1)}% · ${en ? "Initial load (no baseline)" : "初始写入（无基线）"}`
          : (incompleteView ? dict.gov_unverified_churn : (en ? "No active churn" : "暂无显著换代")),
    },
  ];
  for (const k of kpis) {
    const card = el("article", "kpi-card");
    card.append(el("div", "kpi-label", k.label), el("div", "kpi-val", k.val), el("div", "kpi-sub", k.sub));
    kpiGrid.append(card);
  }

  document.querySelectorAll("[data-gov-attr]").forEach((btn) => {
    btn.setAttribute("aria-pressed", String(btn.dataset.govAttr === govAttrMode));
  });
  const churnRows = Array.isArray(attr[govAttrMode]) ? attr[govAttrMode] : [];
  const churnBody = $("gov-churn-tbody");
  churnBody.replaceChildren();
  if (churnRows.length === 0) {
    const tr = el("tr");
    const td = el("td", "", incompleteView ? dict.gov_unverified_churn : dict.gov_no_churn);
    td.colSpan = 5;
    tr.append(td);
    churnBody.append(tr);
  } else {
    for (const row of churnRows) {
      const tr = el("tr");
      const driver = govAttrMode === "by_product_label" ? `${row.product} · ${row.label}` : row.label;
      const share = Number(row.churn_share_pct || 0);
      const tdShare = el("td");
      const wrap = el("div", "share-cell");
      const m = el("meter");
      m.min = 0;
      m.max = 100;
      m.value = Math.min(100, Math.max(0, share));
      m.setAttribute("aria-label", `${driver} ${share.toFixed(1)}%`);
      wrap.append(m, el("span", "", `${share.toFixed(1)}%`));
      tdShare.append(wrap);
      const metrics = Array.isArray(row.top_metrics) && row.top_metrics.length ? row.top_metrics.join(", ") : "—";
      tr.append(
        el("td", "wrap-cell", driver),
        el("td", "num", fmtInt(Number(row.distinct_new_values || 0))),
        el("td", "num", fmtInt(Number(row.attributed_new_series || 0))),
        tdShare,
        el("td", "wrap-cell", metrics),
      );
      churnBody.append(tr);
    }
  }

  document.querySelectorAll("[data-gov-rank]").forEach((btn) => {
    btn.setAttribute("aria-pressed", String(btn.dataset.govRank === govRankMode));
  });
  document.querySelectorAll("[data-gov-dim]").forEach((btn) => {
    btn.setAttribute("aria-pressed", String(btn.dataset.govDim === govDim));
  });
  const extraKey = govDim === "top_products" ? "gov_col_quota"
    : govDim === "top_tenants" ? "gov_col_products_cnt"
    : govDim === "top_metrics" ? "gov_col_product" : "gov_col_distinct_short";
  $("gov-src-col-extra").textContent = dict[extraKey];

  const rateSupported = hasRateRanking(data, govDim);
  const srcRows = selectGovernanceRows(data, govDim, govRankMode);
  const srcBody = $("gov-sources-tbody");
  srcBody.replaceChildren();
  if (srcRows.length === 0) {
    const tr = el("tr");
    const emptyMsg = govRankMode === "rate"
      ? (rateSupported ? dict.gov_no_churn : dict.gov_rate_unsupported)
      : dict.no_data;
    const td = el("td", "", emptyMsg);
    td.colSpan = 5;
    tr.append(td);
    srcBody.append(tr);
  } else {
    for (const row of srcRows) {
      const tr = el("tr");
      tr.append(
        el("td", "wrap-cell", row.name),
        el("td", "num", fmtInt(row.active)),
        el("td", "num", fmtInt(row.created)),
        el("td", "num", row.rate.toFixed(2)),
        el("td", "num", row.extra),
      );
      srcBody.append(tr);
    }
  }
}

async function fetchGovernance() {
  try {
    const resp = await fetch(`/api/v1/status/cardinality?window=${encodeURIComponent(govWindow)}&limit=15`, {
      cache: "no-store",
      signal: AbortSignal.timeout(8000),
    });
    if (!resp.ok) {
      govUnavailable = true;
      lastGovData = null;
      if (location.hash === "#governance") renderGovernance(null);
      return;
    }
    const json = await resp.json();
    if (json.status === "success" && json.data) {
      govUnavailable = false;
      lastGovData = json.data;
      if (location.hash === "#governance") renderGovernance(lastGovData);
    }
  } catch {
    govUnavailable = true;
    if (location.hash === "#governance") renderGovernance(lastGovData);
  }
}

function renderTablets(data) {
  const tablets = Array.isArray(data?.tablets) ? data.tablets : [];
  const rf = replicationFactor(data);
  const dict = I18N[activeLang];
  const selected = selectTablets(tablets, $("tablet-filter").value.trim(), $("needs-attention").checked, selectedPage, rf);
  selectedPage = selected.current;
  $("previous").disabled = selectedPage === 0;
  $("next").disabled = selectedPage === selected.last;
  $("page-count").textContent = selected.total ?
    (selectedPage * pageSize + 1) + "–" + (selectedPage * pageSize + selected.items.length) + " / " + selected.total : dict.no_data;
  const grid = $("tablets-grid");
  grid.replaceChildren();
  for (const tablet of selected.items) {
    const card = el("article", "tablet-card" + (needsAttention(tablet, rf) ? " warn" : ""));
    const head = el("div", "tablet-head");
    head.append(el("strong", "", "Tablet #" + tablet.tablet_id),
      el("span", "", tablet.slot_start + "–" + tablet.slot_end + " · e" + tablet.epoch));
    card.append(head);
    const primary = tablet.primary_node == null || tablet.primary_healthy === false ? dict.unavailable :
      tablet.primary_lease_valid === false ? dict.no_lease :
      tablet.primary_healthy === true && tablet.primary_lease_valid === true && tablet.primary_caught_up === true
        ? dict.lease_ok : dict.incomplete;
    const replicas = [["PRI", tablet.primary_node, primary, tablet.primary_committed_seq]];
    if (rf === 2) {
      const state = pairState(tablet) === "different" ? "different" : secondaryState(tablet);
      replicas.push(["SEC", tablet.secondary_node, dict[state] || state, tablet.secondary_committed_seq]);
    }
    for (const [role, id, detail, seq] of replicas) {
      const row = el("div", "replica-row");
      row.append(el("span", "replica-tag", role), el("span", "", id == null ? "—" : "node-" + id),
        el("span", "replica-detail", detail + " · " + (seq == null ? "—" : fmtInt(seq))));
      card.append(row);
    }
    grid.append(card);
  }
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
  const totalActiveSeries = Number(summary.total_active_series || 0);
  const activeKnown = nodes.length > 0 && nodes.every(node => node.reachable) && summary.total_active_series != null;
  const clusterName = data.cluster || "hourwing";
  $("console-title").textContent = clusterName;
  const rf = replicationFactor(data);
  const coverage = renderOverview(nodes, tablets, rf);
  const degraded = coverage.errors > 0 || selfInfo.healthy === false ||
    nodes.some(node => node.healthy === false || node.reachable === false || node.poisoned);
  const partial = coverage.partial || !tablets.length || !nodes.length ||
    selfInfo.healthy !== true || healthyNodes !== nodes.length;
  const moving = $("moving");
  moving.hidden = !raft.expansion;
  if (raft.expansion) {
    moving.textContent = (activeLang === "en" ? "Online expansion · Adding node " : "正在在线扩容 · 加入节点 ") + raft.expansion.node;
  }
  const isGateway = selfInfo.role === "gateway";
  const storageHost = summary.storage_host || nodes[0]?.host || (!isGateway ? selfInfo.host : null);
  const gatewayHost = summary.gateway_host || (isGateway ? selfInfo.host : null);

  const hostBar = $("host-spec-bar");
  if (hostBar) {
    const en = activeLang === "en";
    const build = data.build ? ` · ${en ? "Build" : "构建"} ${data.build}` : "";
    const deployment = rf === 1 ? (en ? "Single node" : "单机版") : (en ? "Cluster" : "集群");
    const pills = [
      el("span", "spec-pill", `${deployment} ${clusterName}${build}`),
      el("span", "spec-pill", `RF=${rf} · ${tablets.length} Tablets`),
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
    pill.textContent = degraded ? (activeLang === "en" ? "Degraded" : "异常") :
      partial ? dict.partial_status : coverage.different ? dict.different : (activeLang === "en" ? "Healthy" : "健康");
    pill.className = "status-pill " + (degraded || coverage.different ? "pill-warn" : partial ? "pill-muted" : "pill-ok");
  }

  const rssKnown = nodes.filter(node => node.reachable && Number(node.rss_bytes) > 0);
  const storageRss = rssKnown.reduce((sum, node) => sum + node.rss_bytes, 0);
  const completeRss = rssKnown.length === nodes.length && storageRss > 0;
  const en = activeLang === "en";
  const rssDetail = completeRss && totalActiveSeries > 0
    ? (storageRss / totalActiveSeries / 1024).toFixed(2) + (en ? " KiB per series" : " KiB / 序列")
    : (en ? "Processes reporting RSS · " : "上报内存的进程 · ") + rssKnown.length + " / " + nodes.length;

  const kpiGrid = $("kpi-grid");
  kpiGrid.replaceChildren();
  const kpis = [
    {
      label: dict.kpi_series,
      val: activeKnown ? fmtInt(totalActiveSeries) : "—",
      sub: !activeKnown ? (en ? "Incomplete data" : "节点数据不完整") : totalActiveSeries > 0
        ? (activeLang === "en"
            ? `RF=${rf} target: ${fmtInt(totalActiveSeries * rf)} copies`
            : `RF=${rf} 目标 ${fmtInt(totalActiveSeries * rf)} 份`)
        : (activeLang === "en" ? "Warming up series..." : "等待序列加载..."),
    },
    {
      label: dict.kpi_rss,
      val: completeRss ? fmtBytes(storageRss) : "—",
      sub: rssDetail,
    },
    {
      label: dict.kpi_nodes,
      val: `${healthyNodes} / ${nodes.length}`,
      sub: selfInfo.role === "gateway" ? "+ gateway" : `mode=${data.mode || "product"}`,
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
    el("span", "chip", "Version " + (raft.cluster_version ?? "—")),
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
      tdLeader.textContent = (raft.learners || []).includes(n.node_id) ? "Learner" : "Follower";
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

  // Tablet placement
  const maxSeq = tablets.reduce((m, t) => Math.max(m, Number(t.primary_committed_seq || 0)), 0);
  const tSummary = $("tablets-summary");
  tSummary.replaceChildren(
    el("span", "chip", `${tablets.length} Tablets (RF=${rf})`),
    el("span", "chip", `Leases: ${leasesOk}/${tablets.length}`),
    el("span", "chip", `Max seq: ${fmtInt(maxSeq)}`),
  );
  for (const node of nodes) {
    const progress = repairSummary(node);
    if (progress) tSummary.append(el("span", "chip", progress));
  }

  if (location.hash === "#replicas") renderTablets(data);
  const selectedScope = $("query-scope").value;
  const scopes = new Set(["hourwing-internal", "default", ...routes.map(route => route.route_key)]);
  const selector = $("query-scope");
  if (Array.from(selector.options, option => option.value).join("\n") !== Array.from(scopes).join("\n")) {
    selector.replaceChildren(...Array.from(scopes, scope => new Option(scope, scope)));
    setQueryScope(selectedScope);
  }
  for (const button of document.querySelectorAll(".preset-chip")) {
    button.hidden = !scopes.has(button.dataset.scope) ||
      (button.dataset.scope === "default" && !routes.some(route => route.route_key === "default"));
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
      const example = Array.from(document.querySelectorAll(".preset-chip")).find(item => item.dataset.scope === key);
      $("query-input").value = example?.dataset.expr || "up";
      location.hash = "query";
      runPromql();
    });
    return btn;
  };
  if (!routes.some(route => route.route_key === "default")) rList.append(makeRouteBtn("default", 0, false));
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
  const byRoute = Array.isArray(summary.active_series_by_route) ? summary.active_series_by_route : [];
  if (Array.isArray(summary.active_series_by_route)) {
    renderCardinalityByRoute(totalActiveSeries, byRoute, rf);
  }
}

function renderCardinalityByRoute(totalActive, byRoute, rf) {
  const stats = $("tsdb-stats");
  stats.replaceChildren();
  const pairs = [
    [activeLang === "en" ? "Total Active Series" : "活跃序列总数", fmtInt(totalActive)],
    [activeLang === "en" ? `Target copies (RF=${rf})` : `目标副本数 (RF=${rf})`, fmtInt(totalActive * rf)],
    [activeLang === "en" ? "Active RouteKeys" : "活跃租户数", fmtInt(byRoute.length)],
  ];
  for (const [label, val] of pairs) {
    const box = el("div", "mini-stat");
    box.append(el("div", "mini-stat-label", label), el("div", "mini-stat-val", val));
    stats.append(box);
  }
  const tbody = $("tsdb-top-tbody");
  tbody.replaceChildren();
  for (const row of byRoute) {
    const tr = el("tr");
    tr.append(el("td", "wrap-cell", `${row.route_key} (scope=${row.scope_id})`), el("td", "num", fmtInt(row.active_series)));
    tbody.append(tr);
  }
}

function renderTsdb(data) {
  if (Array.isArray(lastClusterData?.summary?.active_series_by_route)) {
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

function updateRefreshState() {
  const en = activeLang === "en";
  const errEl = $("console-error");
  errEl.hidden = !lastRefreshError;
  if (lastRefreshError) {
    errEl.textContent = (en ? "Could not refresh cluster status. " : "无法刷新集群状态。") + lastRefreshError[activeLang];
    const pill = $("health-pill");
    pill.textContent = lastClusterData ? (en ? "Stale" : "数据已过期") : (en ? "Error" : "获取失败");
    pill.className = "status-pill " + (lastClusterData ? "pill-warn" : "pill-err");
  }
  if (lastUpdated) $("last-updated").textContent = I18N[activeLang].updated_prefix +
    lastUpdated.toLocaleTimeString(en ? "en-US" : "zh-CN", {hour12: false});
}

async function fetchStatus() {
  if (loading) return;
  loading = true;
  $("refresh-btn").disabled = true;
  try {
    const cResp = await fetch("/api/v1/status/cluster", { cache: "no-store", signal: AbortSignal.timeout(12000) });
    if (!cResp.ok) {
      lastRefreshError = {
        en: `HTTP ${cResp.status} from /api/v1/status/cluster`,
        zh: `HTTP ${cResp.status}（来自 /api/v1/status/cluster）`,
      };
      return;
    }
    const cJson = await cResp.json();
    if (cJson.status !== "success" || !cJson.data) throw new Error("Invalid cluster status payload");
    lastClusterData = cJson.data;
    renderCluster(lastClusterData);

    if (!Array.isArray(lastClusterData.summary?.active_series_by_route)) {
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
        // The cluster view remains available if the optional metric table fails.
      }
    }
    if (location.hash === "#governance") {
      await fetchGovernance();
    }
    lastRefreshError = null;
    lastUpdated = new Date();
  } catch (err) {
    lastRefreshError = err.message ? { en: err.message, zh: err.message } : null;
  } finally {
    loading = false;
    $("refresh-btn").disabled = false;
    updateRefreshState();
  }
}

function formatMetricLabels(metricObj) {
  if (!metricObj || typeof metricObj !== "object") return "{}";
  const name = metricObj.__name__ || "";
  const rest = Object.entries(metricObj)
    .filter(([k]) => k !== "__name__")
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => `${k}=${JSON.stringify(v)}`);
  return rest.length > 0 ? `${name}{${rest.join(", ")}}` : (name || "{}");
}

function encodeRouteKeyPath(scope) {
  const raw = String(scope || "");
  const parts = raw.split(":");
  if (
    parts.length === 2 &&
    raw.length <= 128 &&
    parts.every((seg) => /^[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,62}[A-Za-z0-9_-])?$/.test(seg) && !seg.includes(".."))
  ) {
    return `${parts[0]}:${parts[1]}`;
  }
  return encodeURIComponent(raw);
}

function clearQuerySummary() {
  lastQuerySummary = null;
  $("query-meta").textContent = "";
}

function renderQuerySummary() {
  const { scope, resultType, count, elapsed } = lastQuerySummary;
  const en = activeLang === "en";
  const rows = count.toLocaleString("en-US") + (en ? " results" : " 条结果");
  const limit = count > 50 ? (en ? " · first 50 shown" : " · 仅展示前 50 条") : "";
  $("query-meta").textContent = [scope, resultType, rows, elapsed + " ms"].join(" · ") + limit;
}

function clearQueryError() {
  lastQueryError = null;
  $("query-error").hidden = true;
}

function renderQueryError() {
  const el = $("query-error");
  el.textContent = (activeLang === "en" ? "Query error: " : "查询失败：") + lastQueryError[activeLang];
  el.hidden = false;
}

async function runPromql() {
  const scope = $("query-scope").value || "hourwing-internal";
  const expr = ($("query-input").value || "").trim();
  const tbody = $("query-tbody");
  const request = ++queryId;
  $("query-help").hidden = expr !== "hourwing_self_up" || scope !== "hourwing-internal";
  clearQueryError();
  tbody.replaceChildren();
  clearQuerySummary();
  if (!expr) return;
  $("query-meta").textContent = activeLang === "en" ? "Running…" : "正在查询…";

  function fail(en, zh = en) {
    if (request !== queryId) return;
    lastQueryError = { en, zh };
    renderQueryError();
    clearQuerySummary();
    tbody.replaceChildren();
  }

  const base = scope === "default" ? "/api/v1/query" : `/r/${encodeRouteKeyPath(scope)}/api/v1/query`;
  const url = `${base}?query=${encodeURIComponent(expr)}`;
  const t0 = performance.now();
  try {
    const resp = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    if (resp.status === 404 && scope !== "default" && scope !== "hourwing-internal") {
      return fail(`The query route for ${scope} is unavailable on this endpoint.`, `此入口未提供 ${scope} 的查询路由。`);
    }
    let payload;
    try {
      payload = await resp.json();
    } catch (err) {
      if (err.name !== "SyntaxError") throw err;
      if (resp.status === 502) return fail("HTTP 502 (Bad Gateway)", "HTTP 502（网关错误）");
      return fail(`HTTP ${resp.status}: Invalid server response.`, `HTTP ${resp.status}：服务器响应无效。`);
    }
    if (request !== queryId) return;
    const dt = (performance.now() - t0).toFixed(1);
    if (!resp.ok || payload.status !== "success") {
      throw new Error(payload.error || `HTTP ${resp.status}`);
    }
    const result = queryRows(payload.data);
    lastQuerySummary = { scope, resultType: payload.data?.resultType || "vector", count: result.length, elapsed: dt };
    renderQuerySummary();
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
    fail(err.message);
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

function queryRows(data) {
  if (!Array.isArray(data?.result)) throw new Error("Invalid query response");
  if (["scalar", "string"].includes(data.resultType)) return [{metric: {}, value: data.result}];
  return data.result;
}

document.addEventListener("DOMContentLoaded", () => {
  applyLang(detectLang());
  window.addEventListener("hashchange", showView);
  showView();
  fetchStatus();
  resetAutoRefresh();
  $("plot-type").addEventListener("click", () => {
    showMemory = !showMemory;
    if (lastClusterData) renderOverview(lastClusterData.nodes || [], lastClusterData.tablets || []);
  });
  for (const id of ["tablet-filter", "needs-attention", "previous", "next"]) {
    $(id).addEventListener(id === "tablet-filter" ? "input" : "click", () => {
      selectedPage = id === "previous" ? selectedPage - 1 : id === "next" ? selectedPage + 1 : 0;
      renderTablets(lastClusterData);
    });
  }
  function clearQuery() {
    ++queryId;
    $("query-tbody").replaceChildren();
    clearQueryError();
    $("query-help").hidden = true;
    clearQuerySummary();
  }
  $("query-input").addEventListener("input", clearQuery);
  $("query-scope").addEventListener("change", clearQuery);

  $("console-lang-toggle")?.addEventListener("click", () => {
    applyLang(activeLang === "en" ? "zh" : "en", true);
  });
  $("refresh-btn")?.addEventListener("click", () => {
    fetchStatus();
    if (location.hash === "#query") runPromql();
    if (location.hash === "#governance") fetchGovernance();
  });
  $("gov-window-select")?.addEventListener("change", (e) => {
    govWindow = e.target.value || "15m";
    fetchGovernance();
  });
  document.querySelectorAll("[data-gov-rank]").forEach((btn) => {
    btn.addEventListener("click", () => {
      govRankMode = btn.dataset.govRank || "active";
      if (lastGovData) renderGovernance(lastGovData);
    });
  });
  document.querySelectorAll("[data-gov-dim]").forEach((btn) => {
    btn.addEventListener("click", () => {
      govDim = btn.dataset.govDim || "top_products";
      if (lastGovData) renderGovernance(lastGovData);
    });
  });
  document.querySelectorAll("[data-gov-attr]").forEach((btn) => {
    btn.addEventListener("click", () => {
      govAttrMode = btn.dataset.govAttr || "by_label";
      if (lastGovData) renderGovernance(lastGovData);
    });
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
