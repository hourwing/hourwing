"use strict";

const byId = id => document.getElementById(id);
if (["hourwing.com", "www.hourwing.com"].includes(location.hostname)) {
  byId("site-filings").hidden = false;
}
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
  renderMemory();
  renderGrowth();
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

const simulation = byId("simulate");
function render() {
  const offline = simulation.getAttribute("aria-pressed") === "true";
  const zh = lang === "zh";
  document.title = zh ? "Hourwing · 开源时序数据库" : "Hourwing · Open source time series database";
  byId("architecture").classList.toggle("offline", offline);
  byId("ack-code").textContent = offline ? "HTTP 503" : "HTTP 204";
  byId("ack-status").textContent = offline
    ? (zh ? "503 · 无法确认双副本写入" : "503 · Write refused")
    : (zh ? "204 · 两份日志已落盘" : "204 · Both logs synced");
}

simulation.addEventListener("click", () => {
  simulation.setAttribute("aria-pressed", String(simulation.getAttribute("aria-pressed") !== "true"));
  render();
});
document.querySelectorAll("[data-step]").forEach(button => {
  button.addEventListener("click", () => {
    const step = button.dataset.step;
    document.querySelectorAll("[data-step]").forEach(item => {
      item.setAttribute("aria-pressed", String(button === item));
    });
    document.querySelectorAll("[data-command], [data-tip]").forEach(item => {
      item.hidden = (item.dataset.command || item.dataset.tip) !== step;
    });
    const copy = document.querySelector(".copy-btn");
    clearTimeout(copy.resetLabel);
    copy.querySelector("span").textContent = lang === "zh" ? "复制" : "Copy";
    byId("copy-note").textContent = "";
  });
});
document.querySelector(".copy-btn").addEventListener("click", event => {
  copyCommand(event.currentTarget, document.querySelector("[data-command]:not([hidden]) code"), byId("copy-note"));
});
// Each row covers one sixth of the backfill. Aggregate each process group at
// a common sampling instant before computing percentiles across observations.
const memoryRuns = {
  single: [
    [526336, 70.7, 89.5],
    [1050624, 76.9, 91.6],
    [1574912, 76.3, 98.9],
    [2099200, 76.3, 94.4],
    [2623488, 79.0, 101.4],
    [3147776, 75.8, 98.2]
  ],
  cluster: [
    [133120, 126.3, 139.7],
    [264192, 145.0, 152.2],
    [395264, 153.8, 162.2],
    [526336, 159.6, 170.2],
    [657408, 163.1, 175.5],
    [788480, 166.3, 177.3]
  ]
};
const memoryComparison = {
  single: {before: "83.86", after: "76.09", rate: "-1.3%", p99: "+1.3%"},
  cluster: {before: "194.61", after: "156.81", rate: "+1.5%", p99: "-2.9%"}
};
const memoryChoices = document.querySelectorAll("[data-memory]");
let memoryMode = "single";
for (const choice of memoryChoices) {
  choice.addEventListener("click", () => {
    memoryMode = choice.dataset.memory;
    renderMemory();
  });
}

function renderMemory() {
  const rows = memoryRuns[memoryMode];
  const {before, after, rate, p99} = memoryComparison[memoryMode];
  byId("memory-change").textContent = lang === "zh"
    ? `调度改造前后，全程 RSS 中位数从 ${before} 变为 ${after} MiB。写入吞吐 ${rate}，写入延迟 P99 ${p99}。`
    : `With the new scheduler, median RSS over the full run went from ${before} to ${after} MiB. Write throughput changed by ${rate} and p99 write latency by ${p99}.`;
  const cluster = memoryMode === "cluster";
  for (const choice of memoryChoices) {
    choice.setAttribute("aria-pressed", String(choice.dataset.memory === memoryMode));
  }
  byId("memory-caption").textContent = lang === "zh"
    ? (cluster ? "集群版 · 同机三个进程的 RSS 之和" : "单机版 · 单个进程的 RSS")
    : (cluster ? "Cluster · Combined RSS of three local processes" : "Single node · One process");
  const scale = Math.ceil(Math.max(...rows.map(row => row[2])) / 25) * 25;
  const ns = "http://www.w3.org/2000/svg";
  const body = byId("memory-rows");
  body.replaceChildren();
  for (const [count, median, p99] of rows) {
    const row = body.insertRow();
    const header = document.createElement("th");
    header.scope = "row";
    header.textContent = count.toLocaleString("en-US");
    row.append(header);
    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("aria-hidden", "true");
    row.insertCell().append(svg);
    for (const [i, value] of [median, p99].entries()) {
      const bar = document.createElementNS(ns, "rect");
      bar.setAttribute("y", String(i * 10));
      bar.setAttribute("height", "6");
      bar.setAttribute("rx", "2");
      bar.setAttribute("width", value / scale * 100 + "%");
      svg.append(bar);
      row.insertCell().textContent = value.toFixed(1);
    }
  }
}
// Median of paired relative increases, not the ratio of two RSS medians.
const growthRuns = {
  day: [[3.61, 15.48, 12.10], [130.02, 165.64, 156.28]],
  days: [[6.28, 14.46, 18.55], [152.65, 146.19, 152.05]]
};
const periods = document.querySelectorAll("[data-period]");
let period = "day";
function renderGrowth() {
  for (const choice of periods) {
    choice.setAttribute("aria-pressed", String(choice.dataset.period === period));
  }
  document.querySelectorAll(".growth-series").forEach((row, i) => {
    const runs = growthRuns[period][i];
    const run = byId("growth-run").value;
    const percent = run === "median" ? [...runs].sort((a, b) => a - b)[1] : runs[run];
    row.querySelector("strong").textContent = "+" + percent.toFixed(2) + "%";
    row.querySelector("rect").setAttribute("width", percent / 200 * 100 + "%");
  });
  byId("period-note").textContent = period === "day"
    ? (lang === "zh" ? "历史序列与活跃序列在同一个 UTC 日内。" : "Retired and active series share one UTC day.")
    : (lang === "zh" ? "历史序列从前一天扩展到此前 10 天。" : "Retired series span one previous day, then ten.");
}
byId("growth-run").addEventListener("change", renderGrowth);
for (const choice of periods) {
  choice.addEventListener("click", () => {
    period = choice.dataset.period;
    renderGrowth();
  });
}

const alertingChoices = document.querySelectorAll("[data-alerting]");
for (const choice of alertingChoices) {
  choice.addEventListener("click", () => {
    for (const item of alertingChoices) {
      const selected = item === choice;
      item.setAttribute("aria-pressed", String(selected));
      byId(item.getAttribute("aria-controls")).hidden = !selected;
    }
  });
}

const comparisonChoices = document.querySelectorAll("[data-comparison]");
for (const choice of comparisonChoices) {
  choice.addEventListener("click", () => {
    for (const item of comparisonChoices) {
      const selected = item === choice;
      item.setAttribute("aria-pressed", String(selected));
      byId(item.getAttribute("aria-controls")).hidden = !selected;
    }
  });
}
translate();

async function loadResults() {
  try {
    const response = await fetch("/bench/api/evolution", {cache: "no-store", signal: AbortSignal.timeout(6000)});
    if (!response.ok) throw new Error("No report");
    const run = await response.json();
    if (run.schema_version !== 2 || run.build?.profile !== "release" || !/^[0-9a-f]{40}$/.test(run.build.commit) ||
        run.verified_points !== run.acknowledged_points || !Number.isSafeInteger(run.verified_points) ||
        run.verified_points <= 0 || !Number.isSafeInteger(run.series) || run.series <= 0 ||
        !Array.isArray(run.stages) || run.stages.length !== 7 ||
        ![run.during_joins.read.p99_ms, run.during_joins.write.p99_ms].every(ms => Number.isFinite(ms) && ms >= 0)) {
      throw new Error("Incomplete measurement");
    }
    byId("series").textContent = run.series.toLocaleString("en-US");
    for (const kind of ["write", "read"]) byId(kind).textContent = run.during_joins[kind].p99_ms.toFixed(2) + " ms";
    byId("verified").textContent = run.verified_points.toLocaleString("en-US");
    byId("results").hidden = false;
  } catch {
    byId("bench-error").hidden = false;
  }
}
loadResults();

// A decorative landscape of stacked signals. Draw once per size, with no
// continuous animation loop or dependency on the benchmark data.
function drawLandscape(canvas) {
  const ctx = canvas.getContext("2d");
  if (!ctx) return;
  const scale = canvas.clientWidth < 1600 ? 2 : 1;
  canvas.width = canvas.clientWidth * scale;
  canvas.height = canvas.clientHeight * scale;
  ctx.scale(canvas.width / 920, canvas.height / 500);

  const { sin, cos, exp } = Math;
  const peak = (x, center, width) => exp(-(((x - center) / width) ** 2));
  function height(x, z) {
    const u = x + 52 * sin(6 * z) - 35 * cos(x / 70 + 4 * z);
    const ripple = sin(u / 24 + z * 7) + .44 * sin(u / 11 - z * 4) + .2 * cos(u / 5 + z * 5);
    const hills = 239 * peak(u, 593, 112) * peak(z, .32, .23)
      + 144 * peak(u, 850, 112) * peak(z, .08, .19)
      + 133 * peak(u, 365, 97) * peak(z, .49, .24)
      + 175 * peak(u, 795, 118) * peak(z, .62, .25)
      + 79 * peak(u, 592, 120) * peak(z, .8, .2);
    return 240 + 306 * z + 32 * sin(u / 105 + z * 7) - hills * (1 + .04 * ripple) + 4 * ripple;
  }
  ctx.fillStyle = "#518f7840";
  for (let x = 0; x < 920; x += 18) {
    for (let y = 12; y < 500; y += 18) ctx.fillRect(x, y, 1.25, 1.25);
  }
  const rows = Math.min(96, Math.round(canvas.clientHeight / 4.8));
  for (let i = 0; i <= rows; i++) {
    const z = i / rows;
    const path = new Path2D();
    for (let x = -2; x <= 922; x += 2) path.lineTo(x, height(x, z));
    const shade = ctx.createLinearGradient(0, 80 + 250 * z, 0, 490);
    shade.addColorStop(0, "#ebfae8");
    shade.addColorStop(1, "#daf1dc");
    ctx.fillStyle = shade;
    const body = new Path2D(path);
    body.lineTo(922, 550);
    body.lineTo(-2, 550);
    ctx.fill(body);
    ctx.lineWidth = (1 + z * .7) * 96 / rows;
    ctx.strokeStyle = 'hsla(' + (157 + z * 9) + ', 88%, ' + (43 - z * 27) + '%, ' + Math.min(.98, .2 + z * 1.4) + ')';
    ctx.stroke(path);
  }
  for (const [x, z] of [[345, .41], [523, .24], [702, .57], [849, .09]]) {
    const y = height(x, z);
    ctx.beginPath();
    ctx.moveTo(x, 40);
    ctx.lineTo(x, y);
    ctx.strokeStyle = "#12624f65";
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 5]);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.save();
    ctx.translate(x, y);
    const size = 5 + 2000 / canvas.clientWidth;
    ctx.scale(size / 6, size / 6 * canvas.clientWidth / canvas.clientHeight * 500 / 920);
    ctx.rotate(Math.PI / 4);
    ctx.fillStyle = "#f6ac22";
    ctx.strokeStyle = "#fffef6";
    ctx.lineWidth = 2;
    ctx.fillRect(-6, -6, 12, 12);
    ctx.strokeRect(-6, -6, 12, 12);
    ctx.restore();
  }
  const fade = ctx.createLinearGradient(0, 0, 920, 0);
  fade.addColorStop(0, "transparent");
  fade.addColorStop(.24, "#0002");
  fade.addColorStop(.47, "#000");
  ctx.globalCompositeOperation = "destination-in";
  ctx.fillStyle = fade;
  ctx.fillRect(0, 0, 920, 500);
}
const landscape = byId("landscape");
new ResizeObserver(() => drawLandscape(landscape)).observe(landscape);
