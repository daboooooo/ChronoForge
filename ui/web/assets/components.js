/* 渲染组件：元素构造 + 格式化辅助（保持极小，避免过度抽象） */

export function h(tag, attrs = {}, children = []) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") el.className = v;
    else if (k === "text") el.textContent = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2).toLowerCase(), v);
    else if (v === false) continue; // 布尔属性 false = 不设置（selected/disabled/checked…）
    else el.setAttribute(k, v === true ? "" : v); // 布尔属性 true = 空值属性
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

/* ── 时区统一展示（DESIGN.md §9.8）：
 * 所有时间一律转换为 Asia/Shanghai 显示；解析不了的口径如实显示原文。
 * 已知口径（均按 UTC 语义解析）：
 * - ISO 带 Z / ±hh:mm（manifest、daily_update.json、run_log.started_at）
 * - ISO naive 无时区（run_log.ended_at / checkpoint_after / canonical 观测时间——
 *   chronoforge 全库 naive=UTC，meta.py 用 datetime.now(UTC).replace(tzinfo=None)）
 * - "YYYY-MM-DD HH:MM UTC"（visualization/data.json meta.generated_at） */
const CST = "Asia/Shanghai";
const _fmtFull = new Intl.DateTimeFormat("zh-CN", {
  timeZone: CST, year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", hour12: false,
});
const _fmtDay = new Intl.DateTimeFormat("zh-CN", {
  timeZone: CST, month: "2-digit", day: "2-digit", hour12: false,
});

function _parseRaw(raw) {
  const s = String(raw).trim();
  if (/^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/.test(s)) {
    const iso = s.replace(" ", "T");
    const withTz = /(Z|[+-]\d{2}:?\d{2})$/.test(iso) ? iso : `${iso}Z`; // naive=UTC
    const d = new Date(withTz);
    return Number.isNaN(d.getTime()) ? null : d;
  }
  const m = s.match(/^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}) UTC$/);
  if (m) return new Date(`${m[1].replace(" ", "T")}Z`);
  return null;
}

/** Asia/Shanghai "YYYY-MM-DD HH:mm"；无法解析时返回原文 */
export function fmtTime(raw) {
  if (!raw) return "—";
  const d = _parseRaw(raw);
  return d ? _fmtFull.format(d).replace(/\//g, "-") : String(raw);
}

/** Asia/Shanghai "MM-DD HH:mm"（图表轴/紧凑场景）；无法解析时返回原文 */
export function fmtDay(raw) {
  if (!raw) return "—";
  const d = _parseRaw(raw);
  return d ? _fmtDay.format(d).replace(/\//g, "-") : String(raw);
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
