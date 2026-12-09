/* P3 报告中心（布局优化版）：分类 Tab + 顶部下拉选报告（默认最新）+
 * 全宽 iframe 预览——不再左右分栏列文件表，大空间留给内容 */

import { api } from "../api.js?v=m4r2";
import { fmtBytes, fmtTime, h } from "../components.js?v=m4r2";

const CAT_ORDER = ["流动性日报", "K线分析", "FDAM", "TGA"];

export async function render(root) {
  const { entries } = await api.get("/api/reports");

  root.append(h("div", { class: "hd" }, [
    h("h1", { text: "reports · 报告中心" }),
    h("span", { class: "st" }, [`${entries.length} files · 口径同 generate_report.py::scan_reports`]),
    h("span", { class: "sp" }),
    h("button", { class: "rf", text: "refresh ⟳", onclick: () => rerender(root) }),
  ]));

  if (!entries.length) {
    root.append(h("div", { class: "ph" }, ["尚无已生成报告。任务中心可用后在此一键生成。"]));
    return;
  }

  const counts = {};
  for (const e of entries) counts[e.category] = (counts[e.category] ?? 0) + 1;
  const cats = CAT_ORDER.filter((c) => counts[c]);

  const tabs = h("div", { class: "tabs" });
  const sel = h("select", { style: "max-width:420px" });
  const meta = h("span", { class: "dim" });
  const frame = h("iframe", { style: "height:calc(100vh - 190px)", title: "report preview" });

  let current = null;

  function load(entry) {
    current = entry;
    frame.src = entry.web_path;
    frame.title = entry.title;
    meta.replaceChildren(
      `${fmtTime(entry.mtime)} · ${fmtBytes(entry.size)} · `,
      h("a", { href: entry.web_path, target: "_blank" }, ["新窗口打开 ↗"]),
    );
  }

  function showCat(cat) {
    for (const t of tabs.children) t.classList.toggle("on", t.dataset.cat === cat);
    const list = entries.filter((e) => e.category === cat); // 已按 mtime 倒序
    sel.replaceChildren(...list.map((e) => h("option", { value: e.web_path, text: e.title })));
    if (list.length) load(list[0]); // 默认选第一份（最新）
  }

  cats.forEach((cat, i) => {
    const b = h("button", { class: "tab", text: `${cat} ${counts[cat]}`, "data-cat": cat });
    b.addEventListener("click", () => showCat(cat));
    tabs.append(b);
    if (i === 0) b.classList.add("on");
  });
  sel.addEventListener("change", () => {
    const hit = entries.find((e) => e.web_path === sel.value);
    if (hit) load(hit);
  });

  root.append(
    h("div", { class: "box", style: "display:flex;gap:12px;flex-wrap:wrap;align-items:center;margin-bottom:12px" }, [
      tabs, sel, meta,
    ]),
    frame,
  );
  if (cats.length) showCat(cats[0]);
}

async function rerender(root) {
  root.replaceChildren();
  try { await render(root); } catch (e) { root.append(h("div", { class: "err", text: String(e) })); }
}
