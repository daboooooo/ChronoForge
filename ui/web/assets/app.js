/* 控制台入口：侧栏树形导航 + hash 参数路由 + 页脚锁状态
 * 路由：#/key?params —— 支持跨视图预填（如 datasets → tasks?task=data_backfill&entities=X） */

import { api } from "./api.js?v=m4r2";
import { fmtTime, h } from "./components.js?v=m4r2";
import { render as renderOverview } from "./views/overview.js?v=m4r2";
import { render as renderReports } from "./views/reports.js?v=m4r2";
import { render as renderTasks } from "./views/tasks.js?v=m4r2";
import { render as renderKline } from "./views/kline.js?v=m4r2";
import { render as renderDatasets } from "./views/datasets.js?v=m4r2";
import { render as renderViz } from "./views/viz.js?v=m4r2";

const NAV = [
  { key: "overview", label: "[1] status 总览", render: renderOverview },
  { key: "tasks", label: "[2] run 任务中心", render: renderTasks },
  { key: "reports", label: "[3] reports 报告中心", render: renderReports },
  { key: "kline", label: "[4] kline K线形态", render: renderKline },
  { key: "datasets", label: "[5] datasets 数据集", render: renderDatasets },
  { key: "viz", label: "[6] viz 可视化站点", render: renderViz },
];

const navEl = document.getElementById("nav");
const mainEl = document.getElementById("main");
const footEl = document.getElementById("foot");

function buildNav() {
  for (const item of NAV) {
    const btn = h("button", { class: "tg", text: item.label, "data-key": item.key });
    btn.addEventListener("click", () => go(item.key));
    navEl.append(btn);
  }
}

function markActive(key) {
  for (const b of navEl.children) b.classList.toggle("on", b.dataset.key === key);
}

function go(key) {
  if (`#/${key}` === location.hash) return;
  location.hash = `#/${key}`; // hashchange → route
}

async function route() {
  const raw = location.hash.slice(2) || "overview";
  const [key, qs] = raw.split("?");
  const params = Object.fromEntries(new URLSearchParams(qs ?? ""));
  const item = NAV.find((n) => n.key === key) ?? NAV[0];
  markActive(item.key);
  if (!location.hash || `#/${key}` !== location.hash) {
    history.replaceState(null, "", `#/${item.key}`);
  }
  mainEl.replaceChildren(h("div", { class: "ph" }, ["loading…"]));
  try {
    await item.render(mainEl, params);
  } catch (e) {
    mainEl.replaceChildren(h("div", { class: "err", text: String(e) }));
  }
}

async function refreshFooter() {
  try {
    const health = await api.get("/api/health");
    footEl.replaceChildren(
      `locks: write=${health.locks.write ? "held" : "free"} loop=${health.locks.loop ? "held" : "free"}`,
      h("br"),
      `version ${health.version} · ${fmtTime(new Date().toISOString())} CST`,
      h("span", { class: "blink" }, ["▊"]),
    );
    document.getElementById("sub-logo").textContent =
      `console · 127.0.0.1:${location.port || "8501"}`;
  } catch (e) {
    footEl.textContent = `health 获取失败: ${e}`;
  }
}

buildNav();
refreshFooter();
setInterval(refreshFooter, 30000);
window.addEventListener("hashchange", route);
route();
