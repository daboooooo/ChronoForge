/* P2 任务中心（M2）：白名单任务目录 + 参数表单 + SSE 运行面板 + 历史表
 * 视觉规格：mockup-c-console.html（命令面板 + 终端日志） */

import { api } from "../api.js?v=m4r2";
import { fmtTime, h, table } from "../components.js?v=m4r2";

const ST_CLS = {
  queued: "run", running: "run", success: "ok",
  failed: "err", timeout: "warn", cancelled: "warn", interrupted: "warn",
};

let es = null; // 当前 EventSource（切视图时关闭）
let histBox = null; // 历史表容器（终态后局部刷新）
let currentInputs = {}; // 当前参数表单输入（跨视图预填用）

function closeStream() {
  if (es) { es.close(); es = null; }
}

export async function render(root, params = {}) {
  closeStream();
  let reg, health, runs;
  try {
    [reg, health, runs] = await Promise.all([
      api.get("/api/tasks/registry"), api.get("/api/health"), api.get("/api/tasks"),
    ]);
  } catch (e) {
    root.append(h("div", { class: "err", text: String(e) }));
    return;
  }
  const tasksByGroup = {};
  for (const t of reg.tasks) (tasksByGroup[t.group] ??= []).push(t);
  const locked = health.locks.write;

  root.append(h("div", { class: "hd" }, [
    h("h1", { text: "run · 任务中心" }),
    h("span", { class: "st" }, [
      "白名单脚本 · 写锁=",
      h("span", { class: locked ? "w" : "ok" }, [locked ? "调度器持有" : "空闲"]),
      " · 来源校验启用",
    ]),
    h("span", { class: "sp" }),
    h("button", { class: "rf", text: "refresh ⟳", onclick: () => rerender(root) }),
  ]));

  // ── 左：任务目录 + 参数表单 ──
  const listEl = h("div");
  const formEl = h("div");
  let selected = null;

  function selectTask(t) {
    selected = t;
    for (const b of listEl.querySelectorAll("button")) {
      b.classList.toggle("on", b.dataset.id === t.id);
    }
    renderForm();
  }

  function renderForm() {
    const inputs = {};
    currentInputs = inputs;
    formEl.replaceChildren();
    formEl.append(h("h3", {}, [`${selected.label} `, h("span", { class: "cmd", text: `${selected.id} · timeout ${selected.timeout_s}s` })]));
    if (selected.chain?.length) {
      formEl.append(h("div", { class: "dim" }, [`链路步骤: ${selected.chain.join(" → ")}`]));
    }
    const form = h("div", { class: "cmdline", style: "display:block" });
    for (const p of selected.params) {
      const input = p.type === "bool"
        ? h("input", { type: "checkbox", style: "width:auto" })
        : h("input", { type: p.type === "int" ? "number" : "text", placeholder: p.hint || p.label });
      inputs[p.key] = input;
      form.append(
        h("label", { class: "dim", style: "display:block;margin:10px 0 3px" }, [p.label]),
        input,
      );
    }
    formEl.append(form);
    const startBtn = h("button", { class: "rf", style: "margin-top:14px;width:100%;padding:8px", text: "exec ▶ 启动任务" });
    startBtn.addEventListener("click", () => startTask(root, selected, inputs, startBtn));
    if (selected.write && locked) {
      startBtn.disabled = true;
      startBtn.textContent = "⛔ 调度器正在写入，禁止启动";
    }
    formEl.append(startBtn);
  }

  for (const [group, list] of Object.entries(tasksByGroup)) {
    listEl.append(h("h3", { text: group }));
    for (const t of list) {
      const b = h("button", { class: "tg", text: t.label, "data-id": t.id });
      b.addEventListener("click", () => selectTask(t));
      listEl.append(b);
    }
  }

  // ── 右：运行面板 ──
  const runHead = h("div", { class: "hd", style: "border:none;padding:0;margin-bottom:6px" }, [h("h3", { text: "运行面板" })]);
  const term = h("div", { class: "term", style: "height:300px" }, [h("div", { class: "dim", text: "（选择左侧任务并启动；此处为 SSE 实时日志）" })]);
  const runBox = h("div", { class: "box" }, [runHead, term, h("div", { class: "dim", id: "artifacts", style: "margin-top:8px" }, ["产物：—"])]);

  // ── 历史表 ──
  histBox = h("div", { class: "box", style: "margin-top:14px" });

  root.append(
    h("div", { class: "grid", style: "grid-template-columns:1.1fr 1.4fr;align-items:start" }, [listEl, formEl]),
    h("div", { style: "margin-top:14px" }, [runBox]),
    histBox,
  );
  renderHistory(histBox, runs.runs);
  if (reg.tasks.length) selectTask(reg.tasks[0]);

  // 跨视图预填（#/tasks?task=data_backfill&entities=X）
  if (params.task) {
    const spec = reg.tasks.find((t) => t.id === params.task);
    if (spec) {
      selectTask(spec);
      for (const [k, v] of Object.entries(params)) {
        if (k === "task") continue;
        const el = currentInputs[k];
        if (!el) continue;
        if (el.type === "checkbox") el.checked = v === "1" || v === "true";
        else el.value = v;
      }
    }
  }
}

async function startTask(root, spec, inputs, btn) {
  const banner = root.querySelector(".hd .st");
  const params = {};
  for (const p of spec.params) {
    const el = inputs[p.key];
    if (p.type === "bool") { params[p.key] = el.checked; continue; }
    const v = el.value.trim();
    if (v) params[p.key] = p.type === "int" ? String(parseInt(v, 10)) : v;
  }
  btn.disabled = true;
  try {
    const res = await api.post("/api/tasks", { task_id: spec.id, params });
    attachStream(root, res.task_run_id, spec);
  } catch (e) {
    if (banner) banner.append(` · `, h("span", { class: "e", text: e.message }));
    btn.disabled = false;
  }
}

function attachStream(root, runId, spec) {
  closeStream();
  const term = root.querySelector(".term");
  const artifactsEl = root.querySelector("#artifacts");
  const runHead = root.querySelector(".box .hd h1") ?? root.querySelector(".box .hd h3");
  term.replaceChildren();
  es = new EventSource(`/api/tasks/${runId}/stream`);
  es.onmessage = (ev) => {
    const d = JSON.parse(ev.data);
    if (d.type === "log") appendLine(term, d.line);
    else if (d.type === "state") {
      if (runHead) runHead.replaceChildren(
        h("h3", {}, [
          `${spec.label} · ${d.id} `,
          h("span", { class: ST_CLS[d.state] ?? "dim", text: d.state }),
          d.exit_code != null ? ` exit ${d.exit_code}` : "",
        ]),
        cancelBtn(runId, d.state),
      );
      const arts = d.artifacts ?? [];
      artifactsEl.replaceChildren("产物：",
        ...(arts.length ? intersperse(arts.map((a) => h("a", { href: `/${a}`, target: "_blank" }, [a])), " · ") : ["—"]),
      );
      if (["success", "failed", "timeout", "cancelled", "interrupted"].includes(d.state)) {
        closeStream();
        void refreshHistory();
      }
    }
  };
  es.onerror = () => { /* 终态关闭或断连：由 state 事件/刷新兜底 */ };
}

/** 取消按钮：仅 queued/running 可见；点击后置灰等待终态事件回写 */
function cancelBtn(runId, state) {
  const live = state === "queued" || state === "running";
  if (!live) return h("span");
  const btn = h("button", {
    class: "rf cancel", text: "■ 取消", style: "float:right;color:var(--red);border-color:var(--line)",
    title: "SIGINT/SIGTERM 分级终止（DESIGN.md §6）",
  });
  btn.addEventListener("click", async () => {
    btn.disabled = true;
    btn.textContent = "取消中…";
    try {
      await api.post(`/api/tasks/${runId}/cancel`);
    } catch (e) {
      btn.textContent = "取消失败";
      btn.title = e.message;
    }
  });
  return btn;
}

function appendLine(term, text) {
  const atBottom = term.scrollTop + term.clientHeight >= term.scrollHeight - 20;
  term.append(h("div", { text: text || " " }));
  while (term.childElementCount > 1000) term.removeChild(term.firstChild);
  if (atBottom) term.scrollTop = term.scrollHeight;
}

function intersperse(arr, sep) {
  return arr.flatMap((x, i) => (i ? [sep, x] : [x]));
}

async function renderHistory(box, runs) {
  const rows = runs.map((r) => {
    const live = r.state === "running" || r.state === "queued";
    const label = live
      ? h("a", { href: "#", title: "点击追看实时日志" }, [r.label])
      : h("span", { text: r.label });
    if (live) label.addEventListener("click", (ev) => {
      ev.preventDefault();
      attachStream(document.getElementById("main"), r.id, { label: r.label });
    });
    const actions = [];
    if (live) {
      const cancel = h("a", { href: "#", class: "err", title: "终止该任务" }, ["取消"]);
      cancel.addEventListener("click", async (ev) => {
        ev.preventDefault();
        cancel.textContent = "取消中…";
        try {
          await api.post(`/api/tasks/${r.id}/cancel`);
          void refreshHistory();
        } catch (e) {
          cancel.textContent = "失败";
          cancel.title = e.message;
        }
      });
      actions.push(cancel);
    }
    return h("tr", {}, [
      h("td", { text: fmtTime(r.started_at) }),
      h("td", {}, [label]),
      h("td", { text: JSON.stringify(r.params) }),
      h("td", {}, [h("span", { class: ST_CLS[r.state] ?? "dim", text: r.state }),
        r.exit_code != null ? ` exit ${r.exit_code}` : ""]),
      h("td", { class: "num", text: duration(r) }),
      h("td", {}, ...(r.artifacts ?? []).map((a) => h("a", { href: `/${a}`, target: "_blank" }, ["产物 "]))),
      h("td", {}, ...actions),
    ]);
  });
  box.replaceChildren(
    h("h3", {}, ["history · 最近 50（var/run/ui_tasks.json）"]),
    rows.length ? table(["ts", "task", "params", "state", "dur", "artifacts", "操作"], rows)
      : h("div", { class: "empty" }, ["暂无任务历史"]),
  );
}

function duration(r) {
  if (!r.started_at) return "—";
  const end = r.ended_at ? new Date(r.ended_at) : new Date();
  const s = Math.max(0, Math.round((end - new Date(r.started_at)) / 1000));
  return s >= 60 ? `${Math.floor(s / 60)}m${s % 60}s` : `${s}s`;
}

async function refreshHistory() {
  // 终态后仅刷新历史表（保留运行面板日志，不整页重渲染）
  if (!histBox || !histBox.isConnected) return;
  try {
    const runs = await api.get("/api/tasks");
    await renderHistory(histBox, runs.runs);
  } catch { /* 刷新失败静默，下次操作兜底 */ }
}

async function rerender(root) {
  closeStream();
  root.replaceChildren();
  try { await render(root); } catch (e) { root.append(h("div", { class: "err", text: String(e) })); }
}
