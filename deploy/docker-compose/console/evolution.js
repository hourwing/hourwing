"use strict";

const byId = id => document.getElementById(id);
const languageKey = "hourwing_lang_pref";
let lang = new URLSearchParams(location.search).get("lang");
if (lang !== "en" && lang !== "zh") {
  try { lang = localStorage.getItem(languageKey); } catch {}
  if (lang !== "en" && lang !== "zh") lang = navigator.language.startsWith("zh") ? "zh" : "en";
}

const translations = Array.from(document.querySelectorAll("[data-zh]"), node => ({
  node, en: node.textContent, zh: node.dataset.zh
}));

function translate(persist = false) {
  document.documentElement.lang = lang === "zh" ? "zh-CN" : "en";
  for (const item of translations) item.node.textContent = item[lang];
  const toggle = document.querySelector(".lang-btn");
  toggle.textContent = lang === "zh" ? "EN" : "中文";
  toggle.setAttribute("aria-label", lang === "zh" ? "Switch to English" : "切换到中文");
  if (persist) {
    try { localStorage.setItem(languageKey, lang); } catch {}
    const url = new URL(location.href);
    if (url.searchParams.has("lang")) {
      url.searchParams.set("lang", lang);
      history.replaceState(null, "", url);
    }
  }
  render();
}

document.querySelector(".lang-btn").addEventListener("click", () => {
  lang = lang === "en" ? "zh" : "en";
  translate(true);
});

async function copyCommand(button, target, live) {
  const text = target.textContent;
  const zh = lang === "zh";
  let copied = false;
  try {
    await navigator.clipboard.writeText(text);
    copied = true;
  } catch {
    const selection = window.getSelection();
    selection.selectAllChildren(target);
    try { copied = document.execCommand("copy"); } catch {}
    if (copied) selection.removeAllRanges();
  }
  const label = button.querySelector("span");
  const message = copied ? (zh ? "已复制" : "Copied") : (zh ? "请手动复制" : "Select and copy");
  label.textContent = message;
  live.textContent = message;
  clearTimeout(button.resetLabel);
  button.resetLabel = setTimeout(() => {
    label.textContent = lang === "zh" ? "复制" : "Copy";
    live.textContent = "";
  }, 2000);
}

const BENCH_I18N = {
  zh: {
    visitor_receipt: "查看实测回执（JSON）",
    visitor_current_status: "查看当前实测状态（JSON）",
    visitor_sending: "正在提交…",
    visitor_running: "实测进行中…",
    visitor_completed: "实测完成",
    visitor_failed: "实测失败，请查看回执。",
    visitor_busy: "已有实测正在运行，请稍后再试。",
    visitor_readonly: "此入口仅供查看报告和实测状态。可在本机回环预览中启动小样本验收。",
    visitor_unavailable: "实测服务暂不可用，请稍后查看回执。",
    visitor_expired: "此回执已过期。",
  },
  en: {
    visitor_receipt: "View benchmark receipt (JSON)",
    visitor_current_status: "View current test status (JSON)",
    visitor_sending: "Submitting…",
    visitor_running: "Test in progress…",
    visitor_completed: "Test complete",
    visitor_failed: "Test failed. See the receipt for details.",
    visitor_busy: "Another test is running. Try again later.",
    visitor_readonly: "This endpoint provides read-only reports and test status. Start a small-sample test in the local loopback preview.",
    visitor_unavailable: "Benchmark service unavailable. Check the receipt later.",
    visitor_expired: "This receipt has expired.",
  }
};

let visitorState = "";
let visitorSnapshot = null;

function renderVisitorStatus() {
  const receipt = byId("visitor-receipt");
  receipt.textContent = BENCH_I18N[lang][receipt.search ? "visitor_receipt" : "visitor_current_status"];
  const run = visitorSnapshot;
  const counts = run && Number.isFinite(run.acknowledged_samples) && Number.isFinite(run.planned_samples)
    ? ` · ${lang === "en" ? "ACK / planned" : "确认 / 计划"} ${run.acknowledged_samples}/${run.planned_samples}`
    : "";
  byId("visitor-status").textContent = (BENCH_I18N[lang][visitorState] || "") + counts;
}

async function runVisitorSample() {
  const button = byId("visitor-start");
  if (button.disabled) return;
  button.disabled = true;
  const receipt = byId("visitor-receipt");
  receipt.href = "api/run";
  visitorSnapshot = null;
  visitorState = "visitor_sending";
  renderVisitorStatus();
  const options = () => ({ cache: "no-store", signal: AbortSignal.timeout(8000) });
  try {
    const start = await fetch("api/run", {
      ...options(), method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ profile: "service", series: 3, interval_seconds: 1, duration_seconds: 5,
        write_concurrency: 1, query_concurrency: 1 }),
    });
    if (start.status === 409) {
      visitorState = "visitor_busy";
      return;
    }
    if (start.status === 405) {
      visitorState = "visitor_readonly";
      return;
    }
    if (start.status !== 202) throw new Error();
    const id = (await start.json()).run_id;
    if (typeof id !== "string" || !/^[0-9a-f]{32}$/.test(id)) throw new Error();
    receipt.href = "api/run?run_id=" + id;
    visitorState = "visitor_running";
    renderVisitorStatus();
    for (;;) {
      const response = await fetch(receipt.href, options());
      if (response.status === 404) {
        visitorState = "visitor_expired";
        return;
      }
      if (!response.ok) throw new Error();
      const snapshot = await response.json();
      if (snapshot.run_id !== id) throw new Error();
      visitorSnapshot = snapshot;
      if (snapshot.state === "completed" || snapshot.state === "failed") {
        visitorState = "visitor_" + snapshot.state;
        return;
      }
      if (!["starting", "running", "stopping"].includes(snapshot.state)) throw new Error();
      renderVisitorStatus();
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  } catch {
    visitorState = "visitor_unavailable";
  } finally {
    renderVisitorStatus();
    button.disabled = visitorState === "visitor_readonly";
  }
}

let result;
let percentile = "p99_ms";
let selection = 6;

const format = count => count.toLocaleString("en-US");
const ms = value => value.toFixed(2) + " ms";
const label = (en, zh) => lang === "zh" ? zh : en;
const name = stage => stage.join_s == null
  ? stage.nodes + label(" nodes", " 个节点")
  : (stage.nodes - 1) + " → " + stage.nodes;

function cell(tag, text, className = "") {
  const item = document.createElement(tag);
  item.className = className;
  item.textContent = text;
  return item;
}

function renderDetail() {
  const stage = result.stages[selection];
  for (const [index, row] of Array.from(byId("plot").children).entries()) {
    row.setAttribute("aria-pressed", String(index === selection));
  }
  const nodeLabel = name(stage);
  const stats = [
    [label("Requests", "请求数"), label(stage.write_batches + " writes · " + stage.queries + " reads",
      stage.write_batches + " 次写入 · " + stage.queries + " 次读取")],
    [label("Longest cycle overrun", "最长逾期"), ms(stage.max_lag_ms)],
    [label("Peak deviation from mean", "偏离均值最大值"), stage.max_imbalance_pct + "%"],
  ];
  const title = cell("h3", nodeLabel + label(" · Active series", " · 活跃序列"));
  const list = cell("dl", "");
  for (const [key, value] of stats) list.append(cell("dt", key), cell("dd", value));
  byId("detail").replaceChildren(title, list);
  const chart = byId("distribution");
  chart.replaceChildren();
  const max = Math.max(1, ...stage.active_series);
  stage.active_series.forEach((count, index) => {
    const row = cell("div", "", "distribution-row");
    const id = "node-" + (index + 1);
    const meter = document.createElement("meter");
    meter.max = max;
    meter.value = count;
    meter.setAttribute("aria-label", id);
    row.append(cell("span", id), meter, cell("strong", format(count)));
    chart.append(row);
  });
}

function renderPlot() {
  const plot = byId("plot");
  plot.replaceChildren();
  const max = Math.max(1, ...result.stages.flatMap(stage => [stage.read[percentile], stage.write[percentile]]));
  for (const [index, stage] of result.stages.entries()) {
    const row = cell("button", "", "bar-row");
    row.type = "button";
    row.append(cell("span", name(stage), "axis"));
    const desc = [name(stage)];
    for (const kind of ["write", "read"]) {
      const value = stage[kind][percentile];
      const track = document.createElement("progress");
      track.max = max;
      track.value = value;
      track.className = kind;
      track.setAttribute("aria-hidden", "true");
      const tag = kind === "write" ? label("Write", "写入") : label("Read", "读取");
      desc.push(tag + " " + ms(value));
      row.append(track, cell("span", value.toFixed(2), "point " + kind));
    }
    row.setAttribute("aria-label", desc.join(", "));
    row.addEventListener("click", () => {
      selection = index;
      renderDetail();
    });
    plot.append(row);
  }
  renderDetail();
}

function render() {
  document.title = label("Hourwing Benchmarks · Online storage expansion", "Hourwing 压测 · 在线扩容");
  renderVisitorStatus();
  if (!result) return;
  const joins = result.stages.filter(stage => stage.join_s != null);
  const sum = (stages, key) => stages.reduce((total, stage) => total + stage[key], 0);
  const late = sum(result.stages, "late_waves");
  const count = sum(result.stages, "waves");
  const provenance = result.build;
  byId("specs").textContent = [
    provenance.date, provenance.commit.slice(0, 9), provenance.host,
    "RF=2", result.tablets + " tablets", result.qps + " QPS"
  ].join(" · ");
  byId("total-series").textContent = format(result.series);
  byId("period").textContent = format(result.offered_samples_s) + label(" samples/s offered", " 样本/秒目标负载");
  byId("write-latency").textContent = ms(result.during_joins.write.p99_ms);
  byId("read-latency").textContent = ms(result.during_joins.read.p99_ms);
  byId("batches").textContent = sum(joins, "write_batches") + label(" batches of ", " 批 × ") + format(result.batch);
  byId("reads").textContent = sum(joins, "queries") + label(" dashboard queries", " 次看板查询");
  byId("deadlines").textContent = late + " / " + count;
  byId("lag").textContent = result.period_s + label("s collection interval", " 秒采集周期");
  renderPlot();
  const ok = result.verified_points === result.acknowledged_points && !result.write_errors && !result.query_errors &&
    result.stages.every(stage => stage.verified_pairs === result.tablets);
  byId("check").textContent = ok ? label("Verified", "对账通过") : label("Check failed", "对账失败");
  byId("check").classList.toggle("failed", !ok);
  const counts = format(result.verified_points) + " / " + format(result.acknowledged_points);
  byId("verify").textContent = [
    counts + label(" samples matched", " 个样本一致"),
    result.write_errors + label(" write errors", " 次写入错误"),
    result.query_errors + label(" query errors", " 次查询错误")
  ].join(" · ");
  const table = byId("stages");
  table.replaceChildren();
  for (const stage of result.stages) {
    const row = cell("tr", "");
    row.append(cell("td", name(stage)));
    const values = [
      stage.join_s === null ? "—" : stage.join_s.toFixed(2) + " s",
      format(stage.acked_samples_s), stage.queries, stage.late_waves + " / " + stage.waves,
      stage.verified_pairs + " / " + result.tablets
    ];
    for (const value of values) row.append(cell("td", value, "num"));
    table.append(row);
  }
  const commit = provenance.commit;
  byId("source").textContent = provenance.host + " · " + provenance.profile + " · " + commit.slice(0, 12);
  byId("source-code").href = "https://github.com/hourwing/hourwing/tree/" + commit + "/bench/product-path";
  byId("command").textContent = [
    "git clone https://github.com/hourwing/hourwing.git",
    "cd hourwing",
    "git checkout --detach " + commit,
    "(cd engine && cargo build --release --locked -p hourwing --bin hourwing)",
    "python3 -B bench/product-path/online-scale.py engine/target/release/hourwing \\",
    "  --series " + result.series + " --batch " + result.batch + " --waves " + result.stages[0].waves + " \\",
    "  --period " + result.period_s + " --sample-step " + result.step_s + " --qps " + result.qps + " --out run.json"
  ].join("\n");
}

function validRun(run) {
  const positive = value => Number.isSafeInteger(value) && value > 0;
  return run?.schema_version === 2 && /^[0-9a-f]{40}$/.test(run.build?.commit) &&
    run.build.profile === "release" && Array.isArray(run.stages) && run.stages.length === 7 &&
    [run.during_joins?.read, run.during_joins?.write].every(pair => Number.isFinite(pair?.p99_ms) && pair.p99_ms >= 0) &&
    [run.series, run.batch, run.period_s, run.step_s, run.qps, run.tablets, run.acknowledged_points].every(positive) &&
    run.stages.every((stage, index) => stage.nodes === 3 + Math.ceil(index / 2) &&
      (stage.join_s === null) === (index % 2 === 0) && positive(stage.waves) &&
      stage.active_series.length === stage.nodes &&
      [stage.read, stage.write].every(pair => Number.isFinite(pair.p99_ms) && Number.isFinite(pair.p50_ms)));
}

async function load() {
  const local = ["localhost", "127.0.0.1", "[::1]"].includes(location.hostname);
  byId("visitor-panel").hidden = !local || document.body.matches("[data-standalone], [data-readonly]");
  for (const id of ["home-link", "grafana-link", "console-link"]) {
    byId(id).hidden = !location.pathname.startsWith("/bench/");
  }
  translate();
  try {
    const response = await fetch("api/evolution", {cache: "no-store", signal: AbortSignal.timeout(8000)});
    if (!response.ok) throw new Error("No report");
    const data = await response.json();
    if (!validRun(data)) throw new Error("Incomplete run");
    result = data;
    render();
    byId("report").hidden = false;
    if (location.hash === "#reproduce") byId("reproduce").scrollIntoView();
  } catch {
    result = undefined;
    byId("evo-error").hidden = false;
  } finally {
    byId("loading").hidden = true;
  }
}
document.querySelectorAll("[data-percentile]").forEach(button => {
  button.addEventListener("click", () => {
    percentile = button.dataset.percentile;
    document.querySelectorAll("[data-percentile]").forEach(item => {
      item.setAttribute("aria-pressed", String(item === button));
    });
    renderPlot();
  });
});
document.querySelector(".copy-btn").addEventListener("click", event => {
  copyCommand(event.currentTarget, byId("command"), byId("copy-note"));
});
byId("visitor-start").addEventListener("click", runVisitorSample);
load();
