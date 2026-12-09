/* 渲染组件：元素构造 + 格式化辅助（保持极小，避免过度抽象） */

export function h(tag, attrs = {}, children = []) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") el.className = v;
    else if (k === "text") el.textContent = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2).toLowerCase(), v);
    else el.setAttribute(k, v);
  }
  for (const c of [].concat(children)) {
    if (c == null) continue;
    el.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return el;
}

export function fmtBytes(n) {
  if (n == null) return "—";
  if (n >= 1 << 20) return (n / (1 << 20)).toFixed(1) + "M";
  if (n >= 1 << 10) return (n / (1 << 10)).toFixed(1) + "K";
  return String(n);
}

/** 展示原始时间字符串（口径不统一，M4 统一换算前不做时区转换） */
export function fmtTime(raw) {
  if (!raw) return "—";
  return String(raw).replace("T", " ").slice(0, 19);
}

export function statusSpan(status) {
  const map = { SUCCESS: "ok", PARTIAL_SUCCESS: "warn", FAILED: "err", CANCELLED: "warn" };
  return h("span", { class: map[status] ?? "dim" }, [status ?? "—"]);
}

export function table(head, rows) {
  return h("table", {}, [
    h("tr", {}, head.map((t) => h("th", { text: t }))),
    ...rows,
  ]);
}
