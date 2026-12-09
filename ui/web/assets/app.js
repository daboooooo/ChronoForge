/* 控制台入口：侧栏树形导航 + hash 路由 + 页脚锁状态（M1：P1 总览 / P3 报告中心） */

import { api } from "./api.js";
import { fmtTime, h } from "./components.js";
import { render as renderOverview } from "./views/overview.js";
import { render as renderReports } from "./views/reports.js";
import { render as renderTasks } from "./views/tasks.js";
import { render as renderKline } from "./views/kline.js";

const NAV = [
  { key: "overview", label: "[1] status 总览", render: renderOverview },
  { key: "tasks", label: "[2] run 任务中心", render: renderTasks },
  { key: "reports", label: "[3] reports 报告中心", render: renderReports },
  { key: "kline", label: "[4] kline K线形态", render: renderKline },
  { key: "datasets", label: "[5] datasets 数据集", render: null, note: "M4 实现" },
];

const navEl = document.getElementById("nav");
const mainEl = document.getElementById("main");
const footEl = document.getElementById("foot");

function buildNav() {
  for (const item of NAV) {
    const btn = h("button", { class: "tg", text: item.label, "data-key": item.key });
    if (!item.render) {
      btn.classList.add("disabled");
      btn.title = `${item.note}（M1 骨架未含）`;
      btn.addEventListener("click", () => showPlaceholder(item));
    } else {
      btn.addEventListener("click", () => go(item.key));
    }
    navEl.append(btn);
  }
}

function markActive(key) {
  for (const b of navEl.children) b.classList.toggle("on", b.dataset.key === key);
}

function showPlaceholder(item) {
  markActive("");
  mainEl.replaceChildren(
    h("div", { class: "hd" }, [h("h1", { text: item.label }), h("span", { class: "st" }, [item.note])]),
    h("div", { class: "ph" }, [`该视图在 ${item.note} 阶段交付（ui/DESIGN.md §10）。当前为 M1 只读骨架。`]),
  );
  location.hash = `#/${item.key}`;
}

async function go(key) {
  const item = NAV.find((n) => n.key === key);
  if (!item) return;
  markActive(key);
  location.hash = `#/${key}`;
  mainEl.replaceChildren(h("div", { class: "ph" }, ["loading…"]));
  try {
    await item.render(mainEl);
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
      `version ${health.version} · ${fmtTime(new Date().toISOString())}`,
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

const initial = NAV.find((n) => `#/${n.key}` === location.hash && n.render) ? location.hash.slice(2) : "overview";
go(initial);
