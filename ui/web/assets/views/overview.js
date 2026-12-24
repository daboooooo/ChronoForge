/* P1 总览 Dashboard（M1）：批次状态 + 最新报告卡片 + 最近 pipeline run */

import { api } from "../api.js?v=m4r2";
import { fmtBytes, fmtTime, h, statusSpan, table } from "../components.js?v=m4r2";

function batchSummaryLine(batch) {
  if (!batch) return "";
  if (Array.isArray(batch.failures) && batch.failures.length) {
    const parts = batch.failures.slice(0, 2).map((f) => {
      const reason = String(f.error_summary || f.detail || f.status || "").trim();
      const short = reason.length > 80 ? `${reason.slice(0, 80)}…` : reason;
      return `${f.dataset_id}（${short}）`;
    });
    const more = batch.failures.length > 2 ? ` 等 ${batch.failures.length} 项` : "";
    return `失败 ${batch.failures.length} 项：${parts.join("；")}${more}`;
  }
  if (Array.isArray(batch.warnings) && batch.warnings.length) {
    return `警告 ${batch.warnings.length} 项（部分成功，不影响后续步骤）`;
  }
  if (batch.report && batch.report.exit_code != null) {
    return `日报生成 exit ${batch.report.exit_code}`;
  }
  return "";
}

function dailyBatchBox(batch) {
  const rows = [];
  if (!batch) {
    rows.push(h("div", { class: "empty" }, ["var/run/daily_update.json 不存在（尚未执行过每日批次）"]));
  } else {
    const stCls = batch.status === "ok" ? "ok"
      : (batch.status === "ok_with_warnings" || batch.status === "timeout") ? "warn" : "err";
    const summary = batchSummaryLine(batch);
    rows.push(table(["key", "value"], [
      h("tr", {}, [h("td", { class: "dim", text: "status" }), h("td", {}, [h("span", { class: stCls }, [`${batch.status} · exit ${batch.exit_code ?? "—"}（batch=${batch.batch ?? "—"}）`])])]),
      summary ? h("tr", {}, [h("td", { class: "dim", text: "摘要" }), h("td", { class: Array.isArray(batch.failures) && batch.failures.length ? "err" : "" }, [summary])]) : null,
      h("tr", {}, [h("td", { class: "dim", text: "started / finished" }), h("td", { text: `${fmtTime(batch.started_at)} → ${fmtTime(batch.finished_at)}` })]),
      h("tr", {}, [h("td", { class: "dim", text: "sources" }), h("td", { text: batch.sources ?? "—" })]),
      h("tr", {}, [h("td", { class: "dim", text: "window / timeout" }), h("td", { text: `${batch.window_seconds ?? "—"}s / ${batch.timeout_seconds ?? "—"}s` })]),
    ]));
  }
  return h("div", { class: "box" }, [h("h3", {}, ["daily_update.json ", h("span", { class: "cmd", text: "var/run/" })]), ...rows]);
}

function shortcutBox() {
  const items = [
    ["▶", "全链路报告 liquidity→kline→fdam→card"],
    ["⟳", "backfill --due-only（到期刷新）"],
    ["⟳", "hourly_update.sh daily（批次+日报）"],
    ["▦", "dataset_stats 快照"],
  ];
  return h("div", { class: "box" }, [
    h("h3", {}, ["快捷任务 ", h("span", { class: "cmd", text: "M2 启用" })]),
    table([], items.map(([k, t]) =>
      h("tr", {}, [h("td", { class: "dim" }, [`${k} ${t}（M2）`])]))),
  ]);
}

function reportCards(o) {
  const liq = o.latest_liquidity;
  const run = o.latest_kline_run;
  const fdam = o.latest_fdam_card;
  const viz = o.viz_meta;
  const card = (t, v, link, sub) => h("div", { class: "card" }, [
    h("div", { class: "t" }, [t]),
    h("div", { class: "v" }, [link ? h("a", { href: link, target: "_blank" }, [v]) : v]),
    h("div", { class: "s" }, [sub ?? ""]),
  ]);
  return h("div", { class: "cards" }, [
    card("今日流动性日报", liq ? liq.title : "—", liq ? `/reports/daily_liquidity/${liq.path}` : null, liq ? fmtTime(liq.mtime) : "reports/daily_liquidity 为空"),
    card("最新 K线 run", run ? run.run_id : "—", run ? `/reports/kline_analysis/${run.run_id}/report.html` : null, run ? `ok ${run.ok} / skipped ${run.skipped}` : "reports/kline_analysis 为空"),
    card("FDAM 计算卡", fdam ? fdam.title : "—", fdam ? `/reports/fdam/${fdam.path}` : null, fdam ? fmtTime(fdam.mtime) : "无计算卡产物"),
    card("可视化站点", viz ? viz.data_cutoff : "—", "/viz/", viz ? `导出于 ${viz.generated_at}` : "visualization/data.json 未生成"),
  ]);
}

function recentRunsBox(runs) {
  const rows = runs.map((r) => h("tr", {}, [
    h("td", { text: r.dataset_id }),
    h("td", {}, [statusSpan(r.status)]),
    h("td", { text: fmtTime(r.started_at) }),
    h("td", { text: fmtTime(r.checkpoint_after) }),
    h("td", { class: "num", text: r.output_count ?? "0" }),
    h("td", { class: "num", text: r.latency_ms != null ? `${r.latency_ms}ms` : "—" }),
  ]));
  return h("div", { class: "box" }, [
    h("h3", {}, ["最近 pipeline run ", h("span", { class: "cmd", text: "meta.run_log · last 10" })]),
    runs.length ? table(["dataset", "status", "started_at", "checkpoint_after", "rows", "latency"], rows)
      : h("div", { class: "empty" }, ["meta/chronoforge.db 不可读或无运行记录"]),
  ]);
}

export async function render(root) {
  const o = await api.get("/api/overview");
  const batch = o.batch ?? {};
  const stCls = batch.status === "ok" ? "ok"
    : (batch.status === "ok_with_warnings" || batch.status === "timeout") ? "warn"
    : batch.status ? "e" : "dim";
  root.append(
    h("div", { class: "hd" }, [
      h("h1", { text: "status · 总览" }),
      h("span", { class: "st" }, [
        "daily=", h("span", { class: stCls }, [batch.status ?? "no data"]),
        batch.finished_at ? ` (${fmtTime(batch.finished_at)}, exit ${batch.exit_code ?? "—"})` : "",
        ` · reports=${o.report_total}`,
      ]),
      h("span", { class: "sp" }),
      h("button", { class: "rf", text: "refresh ⟳", onclick: () => rerender(root) }),
    ]),
    reportCards(o),
    h("div", { class: "grid", style: "grid-template-columns:1fr 1fr" }, [dailyBatchBox(batch), shortcutBox()]),
    h("div", { style: "margin-top:14px" }, [recentRunsBox(o.recent_runs)]),
  );
}

async function rerender(root) {
  root.replaceChildren();
  try { await render(root); } catch (e) { root.append(h("div", { class: "err", text: String(e) })); }
}
