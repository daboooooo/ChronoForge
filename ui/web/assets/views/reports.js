/* P3 报告中心（M1）：分类 Tab + 产物表 + iframe 内嵌预览 */

import { api } from "../api.js";
import { fmtBytes, fmtTime, h, table } from "../components.js";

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
    root.append(h("div", { class: "ph" }, ["尚无已生成报告。M2 任务中心可用后在此一键生成。"]));
    return;
  }

  const counts = {};
  for (const e of entries) counts[e.category] = (counts[e.category] ?? 0) + 1;
  const cats = CAT_ORDER.filter((c) => counts[c]);

  const tabs = h("div", { class: "tabs" });
  const listBox = h("div", { class: "box" });
  const previewBox = h("div", { class: "box" }, [
    h("h3", {}, ["preview · iframe ", h("span", { class: "cmd", text: "点击左侧产物载入" })]),
    h("div", { class: "ph", text: "（未选择报告）" }),
  ]);

  function showCat(cat) {
    for (const t of tabs.children) t.classList.toggle("on", t.dataset.cat === cat);
    const rows = entries.filter((e) => e.category === cat).map((e) => {
      const link = h("a", { href: e.web_path, target: "_blank" }, [e.title]);
      link.addEventListener("click", (ev) => {
        ev.preventDefault();
        loadPreview(previewBox, e);
      });
      return h("tr", {}, [
        h("td", {}, [link]),
        h("td", { text: fmtTime(e.mtime) }),
        h("td", { class: "num", text: fmtBytes(e.size) }),
      ]);
    });
    listBox.replaceChildren(h("h3", {}, [`${cat} · ${rows.length}`]), table(["title", "mtime", "size"], rows));
  }

  cats.forEach((cat, i) => {
    const b = h("button", { class: "tab", text: `${cat} ${counts[cat]}`, "data-cat": cat });
    b.addEventListener("click", () => showCat(cat));
    tabs.append(b);
    if (i === 0) b.classList.add("on");
  });

  root.append(tabs, h("div", { class: "grid", style: "grid-template-columns:1fr 1fr;align-items:start" }, [listBox, previewBox]));
  if (cats.length) showCat(cats[0]);
}

function loadPreview(previewBox, entry) {
  const iframe = h("iframe", { src: entry.web_path, title: entry.title });
  previewBox.replaceChildren(
    h("h3", {}, [`${entry.category} · ${entry.title} `, h("span", { class: "cmd", text: entry.web_path })]),
    iframe,
  );
}

async function rerender(root) {
  root.replaceChildren();
  try { await render(root); } catch (e) { root.append(h("div", { class: "err", text: String(e) })); }
}
