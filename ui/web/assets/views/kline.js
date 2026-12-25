/* P4 K线形态浏览器（M3）：ECharts 蜡烛 + EMA/Vegas 叠层 + 形态/信号/转折点标注
 * 数据：/api/kline/runs|datasets|patterns|bars|stats（DESIGN.md §7.1，审计 L-4）
 * 口径注意：interval 由后端按 series 间距推断（与形态/指标同口径），前端只做渲染 */

import { api } from "../api.js?v=m4r2";
import { fmtDay, fmtTime, h, table } from "../components.js?v=m4r2";

const DIR_COLOR = { long: "#4ade80", short: "#f87171", neutral: "#67e8f9" };
const DIR_TEXT = { long: "▲ 看多", short: "▼ 看空", neutral: "● 中性" };
let chart = null;

export async function render(root, params = {}) {
  let runs;
  try {
    runs = (await api.get("/api/kline/runs")).runs;
  } catch (e) {
    root.append(h("div", { class: "err", text: String(e) }));
    return;
  }
  if (!runs.length) {
    root.append(h("div", { class: "ph" }, ["暂无 kline_analysis run。先在任务中心运行「K线技术指标与形态分析报告」。"]));
    return;
  }

  const selRun = h("select", {}, runs.map((r) =>
    h("option", { value: r.run_id, text: `${r.run_id}（ok ${r.ok}/${r.ok + r.skipped}）` })));
  const selDataset = h("select", {});
  const selLimit = h("select", {}, [120, 250, 500].map((n) =>
    h("option", { value: String(n), text: `↑ ${n} 根`, selected: n === 500 })));
  const selDir = h("select", {}, ["全部", "long", "short", "neutral"].map((d) =>
    h("option", { value: d, text: d === "全部" ? "全部方向" : DIR_TEXT[d] })));
  const selType = h("select", { style: "max-width:180px" }, [h("option", { value: "", text: "全部形态" })]);
  const info = h("span", { class: "st" });

  // 可选图层开关（默认开启；aria-pressed 同步状态供测试与无障碍使用）
  let showEnvelope = true;
  let showSegment = true;
  const tglEnvelope = h("button", {
    class: "rf", text: "envelope", "aria-pressed": "true", style: "padding:2px 10px",
    onclick: () => {
      showEnvelope = !showEnvelope;
      tglEnvelope.setAttribute("aria-pressed", String(showEnvelope));
      tglEnvelope.style.opacity = showEnvelope ? "1" : ".4";
      if (payload && barsData) renderChart();
    },
  });
  const tglSegment = h("button", {
    class: "rf", text: "segment", "aria-pressed": "true", style: "padding:2px 10px",
    onclick: () => {
      showSegment = !showSegment;
      tglSegment.setAttribute("aria-pressed", String(showSegment));
      tglSegment.style.opacity = showSegment ? "1" : ".4";
      if (payload && barsData) renderChart();
    },
  });

  const chartEl = h("div", { style: "height:440px" });
  const chips = h("div", { style: "margin-top:6px" });
  const sumBox = h("div", { class: "box" }, [h("h3", { text: "summary" })]);
  const sigBox = h("div", { class: "box" }, [h("h3", { text: "signals" })]);
  const structBox = h("div", { class: "box" }, [h("h3", { text: "structure" })]);
  const statsBox = h("div", { class: "box", style: "margin-top:14px" }, [h("h3", { text: "本 run 形态统计（跨 symbol）" })]);

  root.append(
    h("div", { class: "hd" }, [
      h("h1", { text: "kline · 形态浏览器" }), info,
      h("span", { class: "sp" }),
      h("button", { class: "rf", text: "前一个", title: "前一个数据集", onclick: () => stepDataset(-1) }),
      h("button", { class: "rf", text: "后一个", title: "后一个数据集", onclick: () => stepDataset(1) }),
      h("button", { class: "rf", text: "refresh ⟳", onclick: () => rerender(root) }),
    ]),
    h("div", { class: "box", style: "display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:14px" }, [
      selRun, selDataset, selLimit, selDir, selType, tglEnvelope, tglSegment,
    ]),
    h("div", { class: "grid", style: "grid-template-columns:2.6fr 1fr;align-items:start" }, [
      h("div", { class: "box" }, [chartEl, chips]),
      h("div", {}, [sumBox, sigBox, structBox]),
    ]),
    statsBox,
  );

  // ── 数据加载 ──
  async function loadDatasets() {
    if (params.run && [...selRun.options].some((o) => o.value === params.run)) {
      selRun.value = params.run; // 先切 run，再加载该 run 的数据集
    }
    const runId = selRun.value;
    const ds = (await api.get(`/api/kline/datasets?run_id=${runId}`)).datasets;
    selDataset.replaceChildren(...ds.map((d) =>
      h("option", { value: d.key, text: `${d.symbol} · ${d.timeframe} · ${(d.summary.trend ?? "?")}` })));
    info.replaceChildren(`${runId} · ${ds.length} 个数据集`);
    if (params.key && [...selDataset.options].some((o) => o.value === params.key)) selDataset.value = params.key;
    if (selDataset.options.length) await loadAll();
    else resetPane("该 run 无可用数据集（全部 skipped/error）");
  }

  function resetPane(msg) {
    payload = null; // 空态必须连同数据一起清，否则 dir/type 过滤守卫失效（M-2 复活旧图）
    barsData = null;
    if (chart) chart.clear();
    chartEl.replaceChildren(h("div", { class: "ph", text: msg }));
    chips.replaceChildren();
    sigBox.replaceChildren(h("h3", { text: "signals" }), h("div", { class: "empty", text: "—" }));
    sumBox.replaceChildren(h("h3", { text: "summary" }), h("div", { class: "empty", text: "—" }));
    structBox.replaceChildren(h("h3", { text: "structure" }), h("div", { class: "empty", text: "—" }));
    statsBox.replaceChildren(h("h3", { text: "本 run 形态统计（跨 symbol）" }));
  }

  let payload = null; // patterns/signals/structure/summary
  let barsData = null;

  let loadSeq = 0;
  async function loadAll() {
    const seq = ++loadSeq;
    const runId = selRun.value, key = selDataset.value, limit = selLimit.value;
    const pl = await api.get(`/api/kline/patterns?run_id=${runId}&key=${key}`);
    if (seq !== loadSeq) return;
    let bd;
    try {
      bd = await api.get(`/api/kline/bars?run_id=${runId}&key=${key}&limit=${limit}`);
    } catch (e) {
      if (seq === loadSeq) resetPane(`bars 获取失败：${e.message}`);
      return;
    }
    if (seq !== loadSeq) return;
    payload = pl;
    barsData = bd;
    if (payload.dataset?.timeframe && barsData.interval !== payload.dataset.timeframe) {
      info.replaceChildren(`${runId} · ${selDataset.options.length} 个数据集 · ⚠ 标注 ${payload.dataset.timeframe}，实际 ${barsData.interval}`);
    }
    const types = [...new Set(payload.patterns.map((p) => p.type_label || p.type))];
    selType.replaceChildren(h("option", { value: "", text: "全部形态" }),
      ...types.map((t) => h("option", { value: t, text: t })));
    renderChart();
    renderSide();
    loadStats(runId, seq).catch((e) => {
      if (seq === loadSeq) statsBox.replaceChildren(
        h("h3", { text: "本 run 形态统计（跨 symbol）" }),
        h("div", { class: "empty", text: `统计加载失败：${e.message}` }));
    });
  }

  // ── 主图 ──
  function visibleRange() {
    const b = barsData.bars;
    return [b[0]?.t, b[b.length - 1]?.t];
  }

  function filtered() {
    const [t0] = visibleRange();
    const dir = selDir.value, typ = selType.value;
    const pats = payload.patterns.filter((p) =>
      (p.end_time ?? "") >= t0
      && (dir === "全部" || p.direction === dir)
      && (!typ || (p.type_label || p.type) === typ));
    const sigs = payload.signals.filter((s) =>
      (s.time ?? "") >= t0
      && (dir === "全部" || s.direction === dir)
      && (!typ || (s.pattern_label || s.pattern_type) === typ));
    return { pats, sigs };
  }

  function renderChart() {
    const bars = barsData.bars;
    const ind = alignIndicators(barsData.indicators, bars);
    const { pats, sigs } = filtered();
    if (chart) chart.dispose();
    chart = window.echarts.init(chartEl);
    const times = bars.map((b) => b.t);
    const rev = (payload.structure?.reversal_points ?? [])
      .filter((r) => r.time >= times[0] && r.time <= times[times.length - 1]);
    const sigPts = sigs.map((s) => ({
      value: [s.time, s.entry_price ?? 0],
      name: `${s.source_label || ""} · ${s.pattern_label || ""} · score ${Math.round(s.score ?? 0)}`,
      dir: s.direction,
      symbol: s.direction === "long" ? "triangle" : s.direction === "short" ? "arrow" : "circle",
      symbolRotate: s.direction === "short" ? 180 : 0,
      itemStyle: { color: DIR_COLOR[s.direction] ?? "#67e8f9" },
    }));

    function vegasBand(stack, keyU, keyL, color) {
      return [
        { name: `${stack}_base`, type: "line", data: times.map((t) => ind[keyL]?.[t] ?? null),
          stack, lineStyle: { opacity: 0 }, symbol: "none", silent: true, xAxisIndex: 0 },
        { name: `${stack}_band`, type: "line", data: times.map((t) => {
            const u = ind[keyU]?.[t], l = ind[keyL]?.[t];
            return u != null && l != null ? +(u - l).toFixed(2) : null;
          }),
          stack, lineStyle: { opacity: 0 }, areaStyle: { color },
          symbol: "none", silent: true, xAxisIndex: 0 },
      ];
    }

    function linePoints(item, t0, t1) {
      // 端点 clamp 到显示窗口 + 按 k·index+b 线性外推：跨窗口的 envelope/segment
      // 原端点不在类目中，ECharts 会丢点导致整条线不可见；clamp 后的端点
      // （窗口首尾或原端点）均为有效类目，线条必然可渲染。
      const sT = Date.parse(item.start_time), eT = Date.parse(item.end_time);
      const fT = Date.parse(t0), lT = Date.parse(t1);
      if (![sT, eT, fT, lT].every(Number.isFinite) || eT <= sT) return null;
      const from = Math.max(sT, fT), to = Math.min(eT, lT);
      if (from > to) return null;
      const idxAt = (t) => item.start_index
        + (t - sT) / (eT - sT) * (item.end_index - item.start_index);
      const yAt = (t) => +(item.k * idxAt(t) + item.b).toFixed(2);
      return [
        [from === sT ? item.start_time : t0, yAt(from)],
        [to === eT ? item.end_time : t1, yAt(to)],
      ];
    }

    function envelopeSeries(pl, times) {
      const t0 = times[0], t1 = times[times.length - 1];
      return ((pl?.structure?.envelopes) ?? [])
        .map((e) => ({ pts: linePoints(e, t0, t1), e }))
        .filter((x) => x.pts != null)
        .map(({ pts, e }) => ({
          name: "envelope", type: "line", silent: true, z: 3, symbol: "none",
          data: pts,
          lineStyle: { width: Math.min(1 + (e.weight ?? 1) * 0.5, 3), color: "#f8717166" },
        }));
    }

    function segmentSeries(pl, times) {
      const t0 = times[0], t1 = times[times.length - 1];
      return ((pl?.structure?.segments) ?? [])
        .map((s) => ({ pts: linePoints(s, t0, t1), s }))
        .filter((x) => x.pts != null)
        .map(({ pts, s }) => ({
          name: "segment", type: "line", silent: true, z: 3, symbol: "none",
          data: pts,
          lineStyle: { width: 1.5, type: "dashed",
                       color: s.direction === "rising" ? "#4ade80aa" : "#f87171aa" },
        }));
    }

    chart.setOption({
      backgroundColor: "#060a06",
      textStyle: { color: "#5f7a5f", fontFamily: "Menlo, monospace", fontSize: 11 },
      grid: [{ left: 60, right: 60, top: 30, height: 300 }, { left: 60, right: 60, top: 352, height: 56 }],
      tooltip: {
        trigger: "axis", axisPointer: { type: "cross", label: { formatter: (p) =>
          p.axisDimension === "x" ? fmtDay(p.value) : String(p.value) } },
        backgroundColor: "#0d130d", borderColor: "#1b2a1b", textStyle: { color: "#b8ccb8", fontSize: 11 },
        formatter: (params) => {
          if (!params.length) return "";
          const t = fmtTime(params[0].axisValue);
          const lines = [t];
          for (const p of params) {
            if (p.seriesType === "candlestick") {
              const [, o, c, l, hgh] = p.value; // ECharts 内部布局 [xIndex, open, close, low, high]
              lines.push(`O ${o}  C ${c}  L ${l}  H ${hgh}`);
            } else if (p.seriesName === "volume") {
              lines.push(`vol ${Number(p.data.value ?? p.data).toExponential(2)}`);
            } else if (p.value && p.value[1] != null) {
              lines.push(`${p.marker}${p.seriesName} ${p.value[1]}`);
            }
          }
          return lines.join("<br/>");
        },
      },
      axisPointer: { link: [{ xAxisIndex: "all" }] },
      xAxis: [
        { type: "category", data: times, boundaryGap: true, axisLine: { lineStyle: { color: "#1b2a1b" } },
          axisLabel: { formatter: (v) => fmtDay(v) } },
        { type: "category", gridIndex: 1, data: times, axisLabel: { show: false }, axisTick: { show: false } },
      ],
      yAxis: [
        { scale: true, splitLine: { lineStyle: { color: "#14210f" } } },
        { gridIndex: 1, scale: true, axisLabel: { show: false }, splitLine: { show: false } },
      ],
      dataZoom: [
        { type: "inside", xAxisIndex: [0, 1], start: 60, end: 100 },
        { type: "slider", xAxisIndex: [0, 1], bottom: 2, height: 16, borderColor: "#1b2a1b" },
      ],
      series: [
        {
          name: "OHLC", type: "candlestick", data: bars.map((b) => [b.o, b.c, b.l, b.h]),
          itemStyle: { color: "#4ade80", color0: "#f87171", borderColor: "#4ade80", borderColor0: "#f87171" },
          markArea: {
            silent: true,
            data: pats.map((p) => [
              { xAxis: p.start_time, itemStyle: { color: areaColor(p.direction) },
                label: { show: true, position: "insideTop", fontSize: 9,
                  color: DIR_COLOR[p.direction], formatter: `${p.type_label || p.type} ${Math.round(p.score * 100)}` } },
              { xAxis: p.end_time },
            ]),
          },
        },
        line("EMA144", times, ind.ema_144, "#a78bfa"),
        line("EMA169", times, ind.ema_169, "#e879f9"),
        ...vegasBand("vegas", "vegas_upper", "vegas_lower", "#22d3ee18"),
        ...vegasBand("vegas2x", "vegas_2x_upper", "vegas_2x_lower", "#a3e63518"),
        ...vegasBand("vegas4x", "vegas_4x_upper", "vegas_4x_lower", "#fb923c15"),
        line("vegas_mid", times, ind.vegas_middle, "#22d3ee88"),
        ...(showEnvelope ? envelopeSeries(payload, times) : []),
        ...(showSegment ? segmentSeries(payload, times) : []),
        {
          name: "signals", type: "scatter", xAxisIndex: 0, yAxisIndex: 0, data: sigPts, z: 5,
          symbolSize: 9,
          tooltip: { formatter: (p) => `${p.data.name}<br/>${fmtTime(p.data.value[0])} @ ${p.data.value[1]}` },
        },
        {
          name: "reversal", type: "scatter", xAxisIndex: 0, yAxisIndex: 0, z: 4,
          data: rev.map((r) => [r.time, r.pole]),
          symbol: "diamond", symbolSize: 5, itemStyle: { color: "#5f7a5f" },
          tooltip: { formatter: (p) => `转折 ${fmtTime(p.data.value[0])} @ ${p.data.value[1]}` },
        },
        {
          name: "volume", type: "bar", xAxisIndex: 1, yAxisIndex: 1,
          data: bars.map((b) => ({ value: b.v, itemStyle: { color: b.c >= b.o ? "#4ade8044" : "#f8717144" } })),
        },
      ],
    });
    renderChips(pats);
  }

  function renderChips(pats) {
    chips.replaceChildren(
      ...pats.slice(0, 24).map((p) =>
        h("span", { class: `chip ${p.direction}`, text:
          `${DIR_TEXT[p.direction] ?? p.direction} ${p.type_label || p.type} ${fmtDay(p.start_time)}→${fmtDay(p.end_time)}` })),
      pats.length > 24 ? h("span", { class: "dim" }, [`… 共 ${pats.length} 个可见形态`]) : null,
    );
  }

  // ── 侧栏 ──
  function renderSide() {
    const s = payload.summary ?? {};
    const row = (k, v, cls) => h("tr", {}, [h("td", { class: "dim", text: k }), h("td", { class: cls ?? "", text: String(v ?? "—") })]);
    sumBox.replaceChildren(h("h3", {}, ["summary ", h("span", { class: "cmd", text: `as-of run` })]), table([], [
      row("趋势", s.trend), row("最近收盘", s.last_close), row("1d 涨跌", pct(s.change_1d_pct)),
      row("20d 涨跌", pct(s.change_20d_pct)), row("ATR%", s.atr_pct != null ? s.atr_pct + "%" : null),
      row("EMA 价差", s.ema_spread_pct != null ? s.ema_spread_pct + "%" : null),
      row("bar_count", s.bar_count), row("last_bar", fmtTime(s.last_bar)),
    ]));
    const { sigs } = filtered();
    sigBox.replaceChildren(h("h3", {}, [`signals · ${sigs.length}`]),
      ...sigs.slice(-30).reverse().map((g) => h("div", { class: "sig" }, [
        h("span", {}, [`${g.source_label || g.source} · ${g.pattern_label || g.pattern_type}`]),
        h("span", { class: "t", style: `color:${DIR_COLOR[g.direction]}` },
          [`${fmtTime(g.time).slice(0, 10)} · ${Math.round(g.score ?? 0)}`]),
      ])),
      !sigs.length ? h("div", { class: "empty" }, ["无（受筛选条件影响）"]) : null,
    );
    const st = payload.structure ?? {};
    structBox.replaceChildren(h("h3", { text: "structure" }), table([], [
      row("最新极性", st.last_pole_type), row("线段方向", st.last_segment_direction),
      row("转折点（取最近40）", st.reversal_points?.length ?? 0),
    ]));
  }

  async function loadStats(runId, seq) {
    const st = await api.get(`/api/kline/stats?run_id=${runId}`);
    if (seq !== undefined && seq !== loadSeq) return;
    const truncNote = st.truncated_datasets?.length
      ? ` · ⚠ ${st.truncated_datasets.length} 个数据集 json 截断`
      : "";
    statsBox.replaceChildren(h("h3", {}, [
      `本 run 形态统计（跨 symbol · ${st.scanned_datasets} 个数据集 · ${st.rows.length} 类）${truncNote}`,
    ]), table(["形态", "方向", "次数", "最高分", "涉及 symbol"], st.rows.map((r) => h("tr", {}, [
      h("td", { text: r.type_label }),
      h("td", { style: `color:${DIR_COLOR[r.direction_label] ?? ""}`, text: r.direction_label }),
      h("td", { class: "num", text: r.count }),
      h("td", { class: "num", text: r.max_score }),
      h("td", { class: "dim", text: r.symbols.slice(0, 4).join(" ") + (r.symbols.length > 4 ? ` …(${r.symbols.length})` : "") }),
    ]))));
  }

  // ── 事件 ──
  // 顶部 前一个/后一个：按当前下拉顺序循环切换数据集（等效手动选择，触发同一 loadAll）
  function stepDataset(delta) {
    const n = selDataset.options.length;
    if (!n) return; // 空 run 无可切换数据集
    selDataset.selectedIndex = (selDataset.selectedIndex + delta + n) % n;
    loadAll().catch((e) => resetPane(String(e)));
  }

  selRun.addEventListener("change", () => loadDatasets().catch((e) => resetPane(String(e))));
  selDataset.addEventListener("change", () => loadAll().catch((e) => resetPane(String(e))));
  selLimit.addEventListener("change", () => loadAll().catch((e) => resetPane(String(e))));
  selDir.addEventListener("change", () => { if (!payload || !barsData) return; renderChart(); renderSide(); });
  selType.addEventListener("change", () => { if (!payload || !barsData) return; renderChart(); renderSide(); });

  await loadDatasets();
}

// ── 辅助 ──
function alignIndicators(ind, bars) {
  const out = { ema_144: {}, ema_169: {}, vegas_upper: {}, vegas_lower: {}, vegas_middle: {},
    vegas_2x_upper: {}, vegas_2x_lower: {}, vegas_4x_upper: {}, vegas_4x_lower: {} };
  const ts = ind.timestamps ?? [];
  const put = (key, arr) => {
    ts.forEach((t, i) => { if (arr?.[i] != null) out[key][t] = arr[i]; });
  };
  for (const k of Object.keys(out)) put(k, ind[k]);
  return out;
}

function line(name, times, map, color) {
  return {
    name, type: "line", data: times.map((t) => map?.[t] ?? null), symbol: "none",
    lineStyle: { width: 1.2, color }, itemStyle: { color }, xAxisIndex: 0,
    tooltip: { show: false },
  };
}

function areaColor(direction) {
  return direction === "long" ? "#4ade8018" : direction === "short" ? "#f8717118" : "#67e8f912";
}

function pct(v) {
  if (v == null) return null;
  const n = Number(v);
  return `${n > 0 ? "+" : ""}${n.toFixed(2)}%`;
}

async function rerender(root) {
  root.replaceChildren();
  try { await render(root); } catch (e) { root.append(h("div", { class: "err", text: String(e) })); }
}
