/* P5 数据集浏览（M4）：DuckDB 直扫统计 + 注册表关联 + 快照留档触发
 * 数据：/api/datasets（后端按类型缓存 TTL 600s，refresh=1 强制重扫） */

import { api } from "../api.js?v=m4r2";
import { fmtTime, h, table } from "../components.js?v=m4r2";

export async function render(root) {
  const typeSel = h("select", {}, [h("option", { value: "", text: "全部类型" })]);
  const search = h("input", { placeholder: "搜索实体 / dataset_id…", style: "flex:1;min-width:180px" });
  const statusLine = h("span", { class: "dim", text: "加载中…" });
  const snapBtn = h("button", { class: "rf", text: "▦ 生成快照" });
  const snapInfo = h("span", { class: "dim" });
  const tableBox = h("div", { class: "box" }, [h("h3", { text: "canonical 数据集" }), h("div", { class: "empty" }, ["加载中…（首次全量扫描约 30s，缓存后瞬时）"])]);

  root.append(
    h("div", { class: "hd" }, [
      h("h1", { text: "datasets · 数据集" }),
      statusLine,
      h("span", { class: "sp" }),
      snapInfo, snapBtn,
      h("button", { class: "rf", text: "refresh ⟳", onclick: () => load(true) }),
    ]),
    h("div", { class: "box", style: "display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:14px" }, [
      typeSel, search,
    ]),
    tableBox,
  );

  let data = null;
  let runningSnapTask = null;

  async function load(refresh = false) {
    statusLine.textContent = refresh ? "重新统计中…（约 30s）" : "加载中…";
    const types = typeSel.value ? [typeSel.value] : null;
    const qs = new URLSearchParams();
    if (types) qs.set("types", types.join(","));
    if (refresh) qs.set("refresh", "1");
    try {
      data = await api.get(`/api/datasets?${qs}`);
    } catch (e) {
      statusLine.textContent = `加载失败: ${e.message}`;
      return;
    }
    statusLine.textContent = `${data.total_rows} 行`;
    snapInfo.replaceChildren(
      data.snapshot.exists
        ? `快照留档: ${data.snapshot.generated_at ?? fmtTime(data.snapshot.mtime)}`
        : "无快照留档",
    );
    if (typeSel.options.length <= 1) {
      typeSel.replaceChildren(h("option", { value: "", text: "全部类型" }),
        ...data.types.map((t) => h("option", { value: t, text: t })));
    }
    renderTable();
  }

  function renderTable() {
    const q = search.value.trim().toUpperCase();
    const rows = data.rows.filter((r) =>
      !q || r.entity.toUpperCase().includes(q)
      || r.datasets.some((d) => d.dataset_id.toUpperCase().includes(q)));
    const trs = rows.map((r) => {
      const dsIds = r.datasets.map((d) => d.dataset_id).join(", ");
      const actions = [];
      if (r.type === "OHLCV" && r.datasets.length) {
        actions.push(h("a", { href: "#/kline", title: "在 K线形态浏览器查看（默认最新 run）" }, ["形态"]));
      }
      if (r.entity_ids.length) {
        actions.push(h("a", { href: "#", title: `预填 backfill（entities=${r.entity_ids[0]}）` }, ["补齐"]));
        actions[actions.length - 1].addEventListener("click", (ev) => {
          ev.preventDefault();
          location.hash = `#/tasks?task=data_backfill&entities=${encodeURIComponent(r.entity_ids.join(" "))}`;
        });
      }
      return h("tr", {}, [
        h("td", { text: r.type }),
        h("td", { text: r.entity }),
        h("td", { text: r.interval ?? "—" }),
        h("td", { class: "num", text: String(r.rows) }),
        h("td", { text: fmtTime(r.first) }),
        h("td", { text: fmtTime(r.last) }),
        h("td", { class: "dim", text: dsIds || "—" }),
        h("td", {}, ...actions),
      ]);
    });
    tableBox.replaceChildren(
      h("h3", {}, [
        `canonical 数据集 · ${rows.length}/${data.rows.length} `,
        h("span", { class: "cmd", text: `类型扫描完成于 ${fmtTime(data.computed[Object.keys(data.computed)[0]] ?? null)}` }),
      ]),
      table(["类型", "实体", "interval", "行数", "起始", "结束", "dataset_id", ""], trs),
    );
  }

  // ── 快照留档（只读任务，触发 dataset_stats） ──
  snapBtn.addEventListener("click", async () => {
    if (runningSnapTask) return;
    try {
      const res = await api.post("/api/tasks", { task_id: "dataset_stats" });
      runningSnapTask = res.task_run_id;
      snapBtn.disabled = true;
      snapBtn.textContent = "⠿ 统计中…";
      pollSnap();
    } catch (e) {
      snapInfo.textContent = `触发失败: ${e.message}`;
    }
  });

  async function pollSnap() {
    for (let i = 0; i < 36; i++) {
      await new Promise((r) => setTimeout(r, 5000));
      try {
        const d = await api.get(`/api/tasks/${runningSnapTask}`);
        if (["success", "failed", "timeout", "cancelled", "interrupted"].includes(d.state)) {
          snapBtn.disabled = false;
          snapBtn.textContent = "▦ 生成快照";
          runningSnapTask = null;
          snapInfo.textContent = d.state === "success"
            ? `快照已生成（exit ${d.exit_code}），刷新可见`
            : `快照任务 ${d.state}`;
          await load(false);
          return;
        }
      } catch { /* 轮询失败继续 */ }
    }
    snapBtn.disabled = false;
    snapBtn.textContent = "▦ 生成快照";
    runningSnapTask = null;
  }

  // ── 事件 ──
  search.addEventListener("input", () => data && renderTable());
  typeSel.addEventListener("change", () => load(false));

  await load(false);
}
