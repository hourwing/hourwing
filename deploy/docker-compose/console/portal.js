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

const simulation = byId("simulate");
function render() {
  const offline = simulation.getAttribute("aria-pressed") === "true";
  const zh = lang === "zh";
  document.title = zh ? "Hourwing · 分布式时序数据库" : "Hourwing · Distributed time series database";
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
