# ruff: noqa: E501  （内嵌 HTML/CSS/JS 资源，行宽不受 Python 代码规范约束）
"""日报渲染：自包含 HTML + Markdown 摘要 + 可审计 JSON。

HTML 的可视化沿用 visualization/app.js 的 ECharts 基础配置
（``base`` / ``xTime`` / ``yVal`` 与同一套配色），只承载当日报表所需的 5 张图；
ECharts 运行库从 ``reports/daily_liquidity/assets/echarts.min.js`` 加载。
"""

from __future__ import annotations

import html
import json
import re
from datetime import date
from typing import Any, cast

from chronoforge.report.freshness import GAP_CATEGORY_LABEL
from chronoforge.report.session import weekday_cn
from chronoforge.report.tga_sections import scenario_label

# ── 格式化 ────────────────────────────────────────────────────────


def _fmt(value: Any, digits: int = 2) -> str:
    if value is None:
        return "缺失"
    return f"{float(value):.{digits}f}"


def _chg(value: Any, digits: int = 1) -> str:
    if value is None:
        return "缺失"
    number = float(value)
    if number == 0:
        number = 0.0  # 避免 -0.0 显示成「-0.0」
    return f"{number:+.{digits}f}"


def _pct(value: Any, digits: int = 1) -> str:
    if value is None:
        return "缺失"
    return f"{float(value):.{digits}f}%"


def _esc(value: Any) -> str:
    return html.escape(str(value))


def _zone_tone(zone: str | None) -> str:
    if zone == "紧张区":
        return "danger"
    if zone == "预警区":
        return "warn"
    if zone == "充裕区":
        return "ok"
    return "muted"


def _status_tone(status: str) -> str:
    return {"ok": "ok", "lagged": "warn", "missing": "danger"}.get(status, "muted")


def _json_default(obj: Any) -> Any:
    item = getattr(obj, "item", None)
    if callable(item):
        return item()
    if isinstance(obj, date):
        return obj.isoformat()
    raise TypeError(f"JSON 不支持类型: {type(obj)!r}")


# ── 摘要 / KPI ────────────────────────────────────────────────────


def _kpi_values(facts: dict[str, Any]) -> list[dict[str, str]]:
    m = facts["metrics"]
    r = m["reserve"]
    f = m["funding"]
    s = facts["freshness_summary"]
    return [
        {
            "label": "准备金",
            "value": _fmt(r.get("level_t"), 3),
            "unit": "T",
            "sub": f"{r.get('asof') or '缺失'} · {r.get('zone') or '未知'}",
            "tone": _zone_tone(r.get("zone")),
        },
        {
            "label": "准备金 4 周变化",
            "value": _chg(r.get("chg_4w_b")),
            "unit": "B",
            "sub": f"1 周 {_chg(r.get('chg_1w_b'))} B / 13 周 {_chg(r.get('chg_13w_b'))} B",
            "tone": "danger" if (r.get("chg_4w_b") or 0) <= -50 else "muted",
        },
        {
            "label": "准备金 5 年分位",
            "value": _pct(r.get("pct_5y")),
            "unit": "",
            "sub": f"10 年分位 {_pct(r.get('pct_10y'))}（截至 {r.get('asof') or '缺失'}）",
            "tone": "muted",
        },
        {
            "label": "SOFR-EFFR",
            "value": _fmt(f.get("spread_bp"), 1),
            "unit": "bp",
            "sub": f"{f.get('sofr_asof') or '缺失'} · {f.get('corridor_status')}",
            "tone": "danger" if (f.get("spread_bp") or 0) > 17 else (
                "warn" if (f.get("spread_bp") or 0) >= 12 else "ok"
            ),
        },
        {
            "label": "SRF 用量",
            "value": _fmt(f.get("srf_usage_b"), 2),
            "unit": "B",
            "sub": f"30 日峰值 {_fmt(f.get('srf_peak_30d_b'), 2)} B（{f.get('srf_asof') or '缺失'}）",
            "tone": "muted",
        },
        {
            "label": "核心序列完整度",
            "value": f"{s['core_ok']}/{s['core_total']}",
            "unit": "",
            "sub": f"滞后 {s['lagged']} / 缺失 {s['missing']}（全部 {s['total']} 序列）",
            "tone": "ok" if s["core_ok"] == s["core_total"] else "warn",
        },
    ]


def _summary_lines(facts: dict[str, Any], narrative: dict[str, Any]) -> list[str]:
    return cast(list[str], narrative["summary"][:6])


# ── Regime 结论卡片 ───────────────────────────────────────────────


_PART_LABEL = {
    "R1": "准备金区间", "R2": "准备金4周", "R3": "ON RRP 4周",
    "R4": "TGA 4周", "R5": "spread", "R6": "SRF",
}


def _regime_parts_text(parts: dict[str, int]) -> str:
    return " · ".join(f"{_PART_LABEL[k]} {v:+d}" for k, v in parts.items())


def _regime_directions_text(regime: dict[str, Any]) -> str:
    dirs = regime.get("directions") or []
    if not dirs:
        if regime.get("stress"):
            return "无（压力警报下方向建议清空）"
        if regime.get("regime") == "neutral":
            return "无（中性 regime 无生效方向）"
        return "无（该 regime 下无通过回测门禁的格子）"
    items = []
    for d in dirs:
        ev = d["evidence"]
        items.append(
            f"{d['label']} {d['direction_label']}"
            f"（20 日前瞻 win {_fmt(ev['win_rate_pct'], 1)}%，"
            f"n={ev['n']}，t={_fmt(ev['welch_t'], 2)}）"
        )
    return "；".join(items)


def _regime_components_text(regime: dict[str, Any]) -> str:
    c = regime.get("components", {})
    res = c.get("reserve", {})
    asof = c.get("asof") or {}
    rrp_asof = f"（截至 {asof['rrp']}）" if asof.get("rrp") else ""
    tga_asof = f"（截至 {asof['tga']}）" if asof.get("tga") else ""
    return (
        f"准备金 {_fmt(res.get('level_t'), 3)}T {res.get('zone') or '未知'}"
        f"（4 周 {_chg(res.get('chg4w_b'))}B）"
        f" · ON RRP 4 周 {_chg(c.get('rrp_chg4w_b'))}B{rrp_asof}"
        f" · TGA 4 周 {_chg(c.get('tga_chg4w_b'))}B{tga_asof}"
        f" · SOFR−EFFR {_fmt(c.get('spread_bp'), 1)}bp"
        f" · SRF 30 日峰值 {_fmt(c.get('srf_max30d_b'), 2)}B"
        f" · VIX {_fmt(c.get('vix'), 1)}"
    )


def _regime_md(facts: dict[str, Any]) -> list[str]:
    rg = facts.get("regime") or {}
    if not rg.get("available"):
        return ["## 结论卡片 · Regime", "", f"- Regime 不可用：{rg.get('note', '数据不足')}"]
    lines = [f"## 结论卡片 · Regime（as-of {rg.get('asof')}）", ""]
    stress_txt = "；压力警报：" + "；".join(rg["stress_reasons"]) if rg.get("stress") else ""
    lines.append(
        f"- **状态：{rg.get('regime_label')}**（总分 {rg.get('score'):+d}；"
        f"{_regime_parts_text(rg.get('parts', {}))}）"
        f" · 仓位档位：**{rg.get('position_tier_label')}**{stress_txt}"
    )
    lines.append(f"- 方向建议（仅回测通过门禁的格子）：{_regime_directions_text(rg)}")
    trans = rg.get("transitions") or []
    lines.append(
        "- 近 10 日转换：" + ("；".join(trans) if trans else "无")
    )
    lines.append(f"- 组件（as-of 见新鲜度矩阵）：{_regime_components_text(rg)}")
    lines.append(f"- 口径：{rg.get('definitions', {}).get('score')}；"
                 f"{rg.get('definitions', {}).get('evidence')}")
    return lines


def _regime_regime_tone(regime: dict[str, Any]) -> str:
    if regime.get("stress"):
        return "danger"
    return {"expand": "ok", "contract": "danger"}.get(regime.get("regime", ""), "muted")


def _regime_html(facts: dict[str, Any]) -> str:
    rg = facts.get("regime") or {}
    if not rg.get("available"):
        return ('<div class="card"><b>结论卡片 · Regime</b><div class="muted">'
                f'不可用：{_esc(rg.get("note", "数据不足"))}</div></div>')
    tone = _regime_regime_tone(rg)
    stress_badge = ('<span class="badge danger">压力警报</span>'
                    if rg.get("stress") else "")
    trans = rg.get("transitions") or []
    trans_txt = _esc("；".join(trans)) if trans else "近 10 日无状态转换"
    defs = rg.get("definitions", {})
    return f"""<div class="card">
<b>结论卡片 · Regime（as-of {_esc(rg.get('asof'))}）</b>
<div style="margin-top:6px;font-size:15px">
  <span class="badge {tone}">{_esc(rg.get('regime_label'))} · 总分 {_esc(f"{rg.get('score'):+d}")}</span>
  {stress_badge}
  <span class="badge">仓位档位：{_esc(rg.get('position_tier_label'))}</span>
</div>
<div style="margin-top:6px">{_esc(_regime_parts_text(rg.get('parts', {})))}</div>
<div style="margin-top:6px"><b>方向建议</b>（仅回测通过门禁的格子）：{_esc(_regime_directions_text(rg))}</div>
<div class="muted" style="margin-top:6px">转换：{trans_txt}</div>
<div style="margin-top:6px">{_esc(_regime_components_text(rg))}</div>
<div class="muted" style="margin-top:6px">口径：{_esc(defs.get('score'))} · {_esc(defs.get('evidence'))}</div>
</div>"""


# ── Markdown ──────────────────────────────────────────────────────


def render_markdown(
    facts: dict[str, Any], narrative: dict[str, Any], report_day: date
) -> str:
    lines: list[str] = [
        f"# 每日流动性简报 · {report_day.isoformat()}（{weekday_cn(report_day)}）",
        "",
        f"> {narrative['data_cutoff_line']}",
    ]
    batch = facts.get("batch_status") or {}
    lines.append(
        f"> 最近批次：{batch.get('status', '缺失')}"
        f"（{batch.get('finished_at') or '无状态文件'}）"
    )
    lines.extend(_attention_md_lines(facts))
    lines.append(f"> 生成方式：{narrative['mode']}（确定性规则模板，无 LLM）")
    lines.append(f"> {narrative['calendar_line']}")
    lines.append("")
    lines.extend(_regime_md(facts))
    lines.append("")
    lines.append("## 关键序列 as-of")
    lines.append("")
    lines.append("| 关键序列 | 实际 as-of | 矩阵下限 | 状态 |")
    lines.append("| --- | --- | --- | --- |")
    by_code = {row.get("series"): row for row in facts.get("freshness", [])}
    for code in KEY_ASOF_SERIES:
        row = by_code.get(code)
        if not row:
            continue
        lines.append(
            f"| {row['label']} · {code} | {row['actual_asof'] or '缺失'} | "
            f"{row['expected_asof'] or '—'} | {row['status_label']} |"
        )
    lines.append("")
    lines.append("## 摘要")
    lines.append("")
    lines.extend(f"- {line}" for line in _summary_lines(facts, narrative))
    lines.append("")
    lines.append("## 关键指标")
    lines.append("")
    lines.append("| 指标 | 数值 | 备注 |")
    lines.append("| --- | --- | --- |")
    for item in _kpi_values(facts):
        unit = f" {item['unit']}" if item["unit"] else ""
        lines.append(f"| {item['label']} | {item['value']}{unit} | {item['sub']} |")
    lines.append("")
    for section in narrative["sections"]:
        lines.append(f"## {section['title']}")
        lines.append("")
        lines.extend(f"- {line}" for line in section["bullets"])
        lines.append("")
    lines.extend(_rules_md(facts))
    lines.extend(_tga_md(facts))
    lines.append("## 新鲜度矩阵")
    lines.append("")
    lines.append("| 序列 | 分组 | 矩阵下限 | 实际 as-of | 状态 | 说明 |")
    lines.append("| --- | --- | --- | --- | --- | --- |")
    for row in facts["freshness"]:
        lines.append(
            f"| {row['label']}（{row['series']}） | {row['group']} | "
            f"{row['expected_asof'] or '—'} | {row['actual_asof'] or '—'} | "
            f"{row['status_label']} | {row['note']} |"
        )
    lines.append("")
    lines.append("## 数据缺口")
    lines.append("")
    lines.extend(_gap_md_lines(facts))
    lines.append(f"> {narrative['scope_note']}")
    lines.append("")
    lines.append(f"> {narrative['method_note']}")
    lines.append("")
    return "\n".join(lines)


# ── HTML ──────────────────────────────────────────────────────────


_CSS = """
:root{--bg:#0b0e14;--panel:#0f141d;--panel2:#111824;--line:#1f2733;--line2:#273345;
--text:#c9d4e3;--bright:#eaf2ff;--muted:#7b8ca4;--blue:#3d9bff;--orange:#f7931a;
--green:#3ddc97;--red:#ff5c5c;--purple:#a78bfa;--cyan:#22d3ee;--yellow:#f5c542;
--mono:ui-monospace,SFMono-Regular,"SF Mono",Menlo,Consolas,monospace}
*{box-sizing:border-box}
html,body{margin:0;padding:0;background:var(--bg);color:var(--text);
font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei","Segoe UI",sans-serif;
font-size:13px;-webkit-font-smoothing:antialiased}
body::before{content:"";position:fixed;inset:0;pointer-events:none;z-index:-1;
background:radial-gradient(900px 420px at 12% -10%,rgba(61,155,255,.10),transparent 60%),
radial-gradient(760px 380px at 88% -8%,rgba(34,211,238,.06),transparent 60%)}
.wrap{max-width:1440px;margin:0 auto;padding:22px 22px 56px}
.brand{font-family:var(--mono);font-size:10px;letter-spacing:.18em;text-transform:uppercase;
color:var(--muted);display:flex;align-items:center;gap:9px}
.dot{width:6px;height:6px;border-radius:50%;background:var(--green);box-shadow:0 0 10px var(--green)}
h1{font-size:23px;margin:8px 0 4px;color:var(--bright);font-weight:600;letter-spacing:.01em}
.sub{color:var(--muted);font-size:12px}
.cutoff{margin-top:9px;padding:9px 12px;border:1px solid var(--line2);border-left:3px solid var(--blue);
background:var(--panel);border-radius:4px;color:#a9bad1;font-size:12px}
.badge{display:inline-block;margin-left:8px;padding:2px 7px;border-radius:3px;font-family:var(--mono);
font-size:10px;border:1px solid var(--line2);color:var(--muted)}
.badge.warn{color:var(--yellow);border-color:rgba(245,197,66,.35);background:rgba(245,197,66,.08)}
.badge.ok{color:var(--green);border-color:rgba(61,220,151,.35);background:rgba(61,220,151,.08)}
.badge.danger{color:var(--red);border-color:rgba(255,92,92,.35);background:rgba(255,92,92,.08)}
.alert{margin:16px 0;padding:13px 16px;border:1px solid rgba(245,197,66,.32);
background:rgba(245,197,66,.06);border-radius:6px}
.alert.ok{border-color:rgba(61,220,151,.28);background:rgba(61,220,151,.05)}
.alert.danger{border-color:rgba(255,92,92,.42);background:rgba(255,92,92,.07)}
.alert-title{color:var(--yellow);font-weight:600;margin-bottom:6px}
.alert.ok .alert-title{color:var(--green)}
.alert.danger .alert-title{color:var(--red)}
.alert ul{margin:0;padding-left:18px;color:#b8c7db;font-size:12px;line-height:1.7}
details.gap-more{margin:10px 0;padding:9px 12px;border:1px solid var(--line2);
border-radius:5px;background:var(--panel);color:var(--muted);font-size:12px}
details.gap-more summary{cursor:pointer;color:var(--muted)}
details.gap-more ul{margin:8px 0 0;padding-left:18px;color:#b8c7db;line-height:1.7}
.kpis{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin:16px 0}
.kpi{background:var(--panel);border:1px solid var(--line);border-radius:7px;padding:13px 15px}
.kpi .k{color:var(--muted);font-size:11px;letter-spacing:.04em}
.kpi .v{font-size:25px;color:var(--bright);font-family:var(--mono);margin-top:4px}
.kpi .v .u{font-size:12px;color:var(--muted);margin-left:4px}
.kpi .s{color:var(--muted);font-size:11px;margin-top:5px}
.kpi.danger{border-color:rgba(255,92,92,.3)}.kpi.danger .v{color:var(--red)}
.kpi.warn{border-color:rgba(245,197,66,.26)}.kpi.warn .v{color:var(--yellow)}
.kpi.ok{border-color:rgba(61,220,151,.24)}.kpi.ok .v{color:var(--green)}
h2{font-size:14px;color:var(--bright);margin:26px 0 10px;padding-bottom:7px;
border-bottom:1px solid var(--line);font-weight:600}
.grid{display:grid;grid-template-columns:1fr;gap:13px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:7px;padding:12px 14px}
.card.wide{grid-column:1 / -1}
.card h3{font-size:12px;margin:0 0 8px;color:#b9cbe2;font-weight:500}
.chart{height:264px;width:100%}
.chart.empty{display:flex;align-items:center;justify-content:center;color:var(--muted);font-size:12px;
border:1px dashed var(--line2);border-radius:5px;padding:0 12px;text-align:center;line-height:1.6}
.chart-note{margin:7px 2px 0;color:#8fa3bd;font-size:11.5px;line-height:1.65}
.sect{--accent:var(--blue);background:var(--panel);border:1px solid var(--line);
border-left:3px solid var(--accent);border-radius:7px;padding:13px 16px;margin-bottom:11px}
.sect.tone-blue{--accent:var(--blue)}.sect.tone-green{--accent:var(--green)}
.sect.tone-orange{--accent:var(--orange)}.sect.tone-purple{--accent:var(--purple)}
.sect.tone-cyan{--accent:var(--cyan)}.sect.tone-yellow{--accent:var(--yellow)}
.sect.tone-red{--accent:var(--red)}.sect.tone-grey{--accent:var(--muted)}
.sect h3{display:flex;align-items:center;gap:8px;font-size:12.5px;margin:0 0 7px;
color:var(--accent);font-weight:600}
.sect h3::before{content:"";width:6px;height:6px;border-radius:50%;flex:0 0 auto;
background:var(--accent);box-shadow:0 0 8px var(--accent)}
.sect-lead{margin:2px 0 0;padding:8px 11px;border-left:2px solid var(--accent);
border-radius:4px;background:rgba(255,255,255,.025);color:var(--bright);
font-size:12.5px;line-height:1.75}
.sect ul{list-style:none;margin:8px 0 0;padding:0;line-height:1.75;color:#b8c7db}
.sect li{position:relative;margin:7px 0;padding-left:14px}
.sect li::before{content:"";position:absolute;left:0;top:.7em;width:5px;height:5px;
border-radius:50%;background:var(--accent);opacity:.65}
.sect .lead-k{color:var(--bright);font-weight:600}
.sect .num{font-family:var(--mono);font-size:11px;color:var(--bright);
background:rgba(255,255,255,.035);padding:0 3px;border-radius:2px}
.sect-more{margin-top:8px}
.sect-more summary{cursor:pointer;color:var(--muted);font-size:11px;padding:3px 0;
list-style:none}
.sect-more summary::-webkit-details-marker{display:none}
.sect-more summary::before{content:"▸ ";color:var(--accent)}
.sect-more[open] summary::before{content:"▾ "}
table{width:100%;border-collapse:collapse;font-size:11.5px}
th,td{text-align:left;padding:7px 9px;border-bottom:1px solid var(--line)}
th{color:var(--muted);font-weight:500;font-size:10.5px;letter-spacing:.04em}
tr.lagged td{background:rgba(245,197,66,.05)}
tr.missing td{background:rgba(255,92,92,.055)}
.st{font-family:var(--mono);font-size:10px}
.st.ok{color:var(--green)}.st.warn{color:var(--yellow)}.st.danger{color:var(--red)}
.muted{color:var(--muted)}
.rule-badge{display:inline-block;margin-right:5px;padding:1px 6px;border-radius:3px;
font-family:var(--mono);font-size:10px;line-height:1.5;white-space:nowrap;
border:1px solid var(--line2);color:var(--muted)}
.rule-badge.event{color:var(--blue);border-color:rgba(61,155,255,.35);background:rgba(61,155,255,.08)}
.rule-badge.background{color:var(--muted);background:rgba(123,140,164,.06)}
.rule-badge.ok{color:var(--green);border-color:rgba(61,220,151,.35);background:rgba(61,220,151,.07)}
.rule-badge.warn{color:var(--yellow);border-color:rgba(245,197,66,.35);background:rgba(245,197,66,.08)}
.rule-badge.danger{color:var(--red);border-color:rgba(255,92,92,.4);background:rgba(255,92,92,.09)}
tr.rule-warn td{background:rgba(245,197,66,.055)}
tr.rule-danger td{background:rgba(255,92,92,.065)}
tr.rule-warn td:first-child,tr.rule-danger td:first-child{color:var(--bright);font-weight:600}
.rule-detail{margin-top:2px;font-size:10.5px;line-height:1.45}
.rule-legend{margin-top:8px;font-size:10.5px;line-height:1.9}
footer{margin-top:34px;padding-top:14px;border-top:1px solid var(--line);color:var(--muted);font-size:11px;line-height:1.8}
@media(max-width:900px){.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}
.grid{grid-template-columns:1fr}.card.wide{grid-column:auto}table{display:block;overflow-x:auto}}
@media(max-width:640px){.wrap{padding:16px 12px 44px}h1{font-size:20px}
.kpis{grid-template-columns:1fr 1fr}.kpi .v{font-size:21px}.chart{height:216px}}
"""

_JS_CHARTS = r"""
(function(){
  const D = window.CF_REPORT_DATA;
  if (!D) return;
  if (!window.echarts){
    document.querySelectorAll(".chart").forEach(function(el){
      el.classList.add("empty");
      el.textContent = "图表库未加载（assets/echarts.min.js 缺失）；请看卡片下方文字摘要。";
    });
    return;
  }
  const C = {blue:"#3d9bff",orange:"#f7931a",green:"#3ddc97",red:"#ff5c5c",
             purple:"#a78bfa",cyan:"#22d3ee",yellow:"#f5c542",grey:"#6b7a90",
             text:"#c9d4e3",line:"#273345",grid:"#182130"};
  const MONO='ui-monospace,SFMono-Regular,Menlo,Consolas,monospace';
  function xTime(extra){return Object.assign({type:"time",axisLine:{lineStyle:{color:C.line}},
    axisTick:{show:false},axisLabel:{color:"#6f8098",fontSize:10,hideOverlap:true},
    splitLine:{show:false},axisPointer:{label:{backgroundColor:"#1a2431",color:C.text}},},extra||{});}
  function xCat(data){return {type:"category",data:data,boundaryGap:true,
    axisLine:{lineStyle:{color:C.line}},axisTick:{show:false},
    axisLabel:{color:"#6f8098",fontSize:9,interval:1,hideOverlap:true},splitLine:{show:false}};}
  function yVal(extra){return Object.assign({type:"value",axisLine:{show:false},
    axisTick:{show:false},axisLabel:{color:"#6f8098",fontSize:10},
    splitLine:{lineStyle:{color:C.grid,type:"dashed"}},
    nameTextStyle:{color:"#6f8098",fontSize:10}},extra||{});}
  function base(extra){return Object.assign({backgroundColor:"transparent",
    animationDuration:500,textStyle:{color:C.text,fontSize:11},
    grid:{left:56,right:20,top:34,bottom:34},legend:{top:0,right:4,
      textStyle:{color:"#8fa3bd",fontSize:10},itemWidth:12,itemHeight:8,icon:"roundRect"},
    tooltip:{trigger:"axis",backgroundColor:"rgba(13,18,26,.96)",borderColor:C.line,
      borderWidth:1,textStyle:{color:"#dbe6f5",fontSize:11},
      axisPointer:{lineStyle:{color:"#31435c"}}},
    xAxis:xTime(),yAxis:yVal()},extra||{});}
  function pairs(t,v){return t.map((x,i)=>[x,v[i]]);}
  function init(id,opt){
    const dom=document.getElementById(id);if(!dom||!opt)return;
    const inst=echarts.init(dom,null,{renderer:"canvas"});inst.setOption(opt);
    window.addEventListener("resize",()=>inst.resize());
  }
  const c=D.charts;
  // 1) 准备金水位：滚动 5 年分位带 + 阈值线 + 转折点
  if(c.reserve&&c.reserve.t.length){
    const p=c.reserve;
    const series=[];
    if(p.bands&&p.bands.p20&&p.bands.p20.length){
      const bw=p.bands.p80.map((x,i)=>Math.round((x-p.bands.p20[i])*1000)/1000);
      series.push({name:"P20",type:"line",stack:"band",showSymbol:false,silent:true,
        lineStyle:{opacity:0},itemStyle:{color:C.blue},
        areaStyle:{color:"rgba(61,155,255,.06)"},
        data:pairs(p.bands.t,p.bands.p20)});
      series.push({name:"P80-P20",type:"line",stack:"band",showSymbol:false,silent:true,
        lineStyle:{opacity:0},itemStyle:{color:C.blue},
        areaStyle:{color:"rgba(61,155,255,.06)"},
        data:pairs(p.bands.t,bw)});
      series.push({name:"P50（滚动 5 年）",type:"line",showSymbol:false,silent:true,
        lineStyle:{color:C.grey,width:1,type:"dashed"},itemStyle:{color:C.grey},
        data:pairs(p.bands.t,p.bands.p50)});
    }
    const line={name:"准备金",type:"line",showSymbol:false,
      lineStyle:{color:C.blue,width:1.4},itemStyle:{color:C.blue},
      areaStyle:{color:"rgba(61,155,255,.13)"},data:pairs(p.t,p.v),
      markLine:{silent:true,symbol:"none",
        label:{fontSize:10,formatter:a=>a.value+" T",position:"insideEndTop"},
        data:[{yAxis:p.thresholds[0],lineStyle:{color:C.red,type:"dashed"},
               label:{color:C.red,position:"insideStartTop"}},
              {yAxis:p.thresholds[1],lineStyle:{color:C.yellow,type:"dashed"},
               label:{color:C.yellow,position:"insideEndTop"}}]}};
    if(p.turning){
      line.markPoint={symbol:"circle",symbolSize:7,itemStyle:{color:C.yellow},
        label:{show:true,position:"left",distance:7,color:C.yellow,fontSize:10,
               backgroundColor:"rgba(11,14,20,.85)",padding:[2,4],borderRadius:3,
               formatter:p.turning.label},
        data:[{coord:[p.turning.t,p.turning.v]}]};
    }
    series.push(line);
    init("chart-reserve",base({legend:{show:false},
      yAxis:yVal({name:"T",axisLabel:{color:C.blue,fontSize:10},
                  nameTextStyle:{color:C.blue,fontSize:10}}),
      series:series}));
  }
  // 2) 两池/三池结构：ON RRP 归零标注
  if(c.three_pool&&c.three_pool.t.length){
    const p=c.three_pool;
    const marks=[];
    if(p.zero_since) marks.push({xAxis:p.zero_since,lineStyle:{color:C.cyan,type:"dashed"},
      label:{show:true,formatter:"ON RRP 低于 1 B",color:C.cyan,fontSize:10}});
    if(p.onrrp_zero) marks.push({yAxis:0,lineStyle:{color:C.cyan,type:"dotted"},
      label:{show:true,formatter:"ON RRP = 0",color:C.cyan,fontSize:10,position:"insideEndTop"}});
    const series=[
      {name:"准备金",type:"line",showSymbol:false,
       lineStyle:{color:C.green,width:1.4},itemStyle:{color:C.green},
       areaStyle:{color:"rgba(61,220,151,.10)"},data:pairs(p.t,p.reserve),
       markLine:marks.length?{silent:true,symbol:"none",data:marks}:undefined},
      {name:"TGA",type:"line",showSymbol:false,
       lineStyle:{color:C.orange,width:1.4},itemStyle:{color:C.orange},
       data:pairs(p.t,p.tga)}
    ];
    if(!p.onrrp_zero) series.push({name:"ON RRP",type:"line",showSymbol:false,
      lineStyle:{color:C.cyan,width:1.2},itemStyle:{color:C.cyan},
      data:pairs(p.t,p.onrrp)});
    init("chart-pool",base({yAxis:yVal({name:"T",min:0}),series:series}));
  }
  // 3) 周度分解：正负堆叠柱（分项代数和恰为 ΔR，柱顶圆点为 ΔR 核记）
  if(c.decomp&&c.decomp.t.length){
    const p=c.decomp;
    const keys=[["dA","ΔA",C.grey],["tga","TGA",C.orange],
                ["onrrp","ON RRP",C.cyan],["cash","现金",C.purple],["other","其他",C.yellow]];
    init("chart-decomp",base({
      xAxis:xCat(p.t),
      yAxis:yVal({name:"B"}),
      series:keys.map(([k,label,color])=>({name:label,type:"bar",stack:"decomp",
        barMaxWidth:18,itemStyle:{color:color},data:p.series[k]})).concat([
        {name:"ΔR",type:"scatter",symbolSize:6,itemStyle:{color:C.blue},
         data:pairs(p.t,p.series.dR)}
      ])
    }));
  }
  // 4) 资金面：spread/SRF 阈值线 + 两者同日出现
  if(c.funding&&c.funding.t.length){
    const f=c.funding;
    const th=f.thresholds||{};
    const spreadMarks=[];
    if(th.spread_warn!=null) spreadMarks.push({yAxis:th.spread_warn,
      lineStyle:{color:C.yellow,type:"dashed"},
      label:{formatter:"12 bp",color:C.yellow,position:"insideEndTop"}});
    if(th.spread_danger!=null) spreadMarks.push({yAxis:th.spread_danger,
      lineStyle:{color:C.red,type:"dashed"},
      label:{formatter:"17 bp",color:C.red,position:"insideEndTop"}});
    const srfMarks=[];
    if(th.srf_warn!=null) srfMarks.push({yAxis:th.srf_warn,
      lineStyle:{color:C.orange,type:"dashed"},
      label:{formatter:"SRF 3 B",color:C.orange,position:"insideEndTop"}});
    const spread={name:"SOFR-EFFR (bp)",type:"line",showSymbol:false,
      lineStyle:{color:C.blue,width:1.5},itemStyle:{color:C.blue},
      areaStyle:{color:"rgba(61,155,255,.12)"},
      data:pairs(f.t,f.spread),
      markLine:spreadMarks.length?{silent:true,symbol:"none",
        label:{fontSize:9},data:spreadMarks}:undefined};
    const srf={name:"SRF 用量 (B)",type:"line",yAxisIndex:1,showSymbol:false,
      lineStyle:{color:C.orange,width:1.4},itemStyle:{color:C.orange},
      data:pairs(f.srf_t,f.srf),
      markLine:srfMarks.length?{silent:true,symbol:"none",
        label:{fontSize:9},data:srfMarks}:undefined};
    const series=[spread,srf];
    if(f.coincident&&f.coincident.length){
      const byDay={};
      f.srf_t.forEach((d,i)=>{byDay[d]=f.srf[i];});
      series.push({name:"同日 spread≥12bp & SRF",type:"scatter",yAxisIndex:1,
        symbolSize:7,itemStyle:{color:C.red},
        data:f.coincident.map(d=>[d,byDay[d]||0])});
    }
    init("chart-funding",base({
      legend:{top:0,right:18,itemGap:6,itemWidth:10,itemHeight:7,icon:"roundRect",
        textStyle:{color:"#8fa3bd",fontSize:9}},
      yAxis:[yVal({name:"bp",axisLabel:{color:C.blue,fontSize:10},
                   nameTextStyle:{color:C.blue,fontSize:10}}),
             yVal({position:"right",splitLine:{show:false},
                   axisLabel:{color:C.orange,fontSize:10}})],
      series:series
    }));
  }
  // 5) TGA 日值与预测情景：税期竖线 + 预测起点
  if(c.tga_daily&&c.tga_daily.t.length){
    const g=c.tga_daily;
    const f=c.tga_forecast||{scenarios:{}}, colors={base:C.purple,liquidity_easing:C.green,liquidity_tightening:C.red};
    const scNames={base:"基准",liquidity_easing:"宽松",liquidity_tightening:"收紧"};
    const marks=(g.tax_dates||[]).map(d=>({xAxis:d,
      lineStyle:{color:"rgba(245,197,66,.22)",width:1},label:{show:false}}));
    if(g.next_tax) marks.push({xAxis:g.next_tax,lineStyle:{color:C.yellow,type:"dashed"},
      label:{show:true,formatter:"下一税期",color:C.yellow,fontSize:10}});
    if(g.forecast_origin) marks.push({xAxis:g.forecast_origin,
      lineStyle:{color:C.grey,type:"dotted"},
      label:{show:true,formatter:"预测起点",color:"#8fa3bd",fontSize:9}});
    const series=[{name:"TGA 实际",type:"line",showSymbol:false,
      lineStyle:{color:C.cyan,width:1.4},itemStyle:{color:C.cyan},
      areaStyle:{color:"rgba(34,211,238,.10)"},
      data:pairs(g.t,g.v),
      markLine:marks.length?{silent:true,symbol:"none",data:marks}:undefined}];
    Object.keys(f.scenarios||{}).forEach((name)=>{
      const s=f.scenarios[name];
      series.push({name:"预测:"+(scNames[name]||name),type:"line",showSymbol:false,
        lineStyle:{color:colors[name]||C.grey,width:1.2,type:"dashed"},
        itemStyle:{color:colors[name]||C.grey},
        data:pairs(s.t,s.v)});
    });
    init("chart-tga",base({
      yAxis:yVal({name:"B",axisLabel:{color:C.cyan,fontSize:10},
                  nameTextStyle:{color:C.cyan,fontSize:10}}),
      series:series}));
  }
  // 6) 利率与政策定价：DGS2/EFFR/BTC（上格）+ 利差（下格）
  if(c.rates&&c.rates.t&&c.rates.t.length){
    const r=c.rates;
    // 两格共用同一时间范围，避免上下 x 轴错位
    const span=[].concat(r.t,r.spread_t).filter(Boolean).sort();
    const t0=span[0],t1=span[span.length-1];
    const series=[
      {name:"2Y DGS2（市场定价）",type:"line",showSymbol:false,xAxisIndex:0,yAxisIndex:0,
        lineStyle:{color:"#eaf2ff",width:1.4},itemStyle:{color:"#eaf2ff"},
        data:pairs(r.t,r.dgs2)},
      {name:"EFFR（美联储）",type:"line",showSymbol:false,xAxisIndex:0,yAxisIndex:0,
        lineStyle:{color:C.blue,width:1.4},itemStyle:{color:C.blue},
        data:pairs(r.t,r.effr)},
      {name:"BTC（右轴 USD）",type:"line",showSymbol:false,xAxisIndex:0,yAxisIndex:1,
        lineStyle:{color:C.orange,width:1.2},itemStyle:{color:C.orange},
        data:pairs(r.t,r.btc)},
      {name:"利差 DGS2−EFFR (%)",type:"line",showSymbol:false,xAxisIndex:1,yAxisIndex:2,
        lineStyle:{color:C.purple,width:1.1},itemStyle:{color:C.purple},
        areaStyle:{color:"rgba(167,139,250,.12)"},
        data:pairs(r.spread_t,r.spread)}
    ];
    init("chart-rates",base({
      grid:[{left:52,right:64,top:30,height:"50%"},{left:52,right:64,top:"70%",height:"20%"}],
      xAxis:[xTime({gridIndex:0,min:t0,max:t1}),xTime({gridIndex:1,min:t0,max:t1})],
      axisPointer:{link:[{xAxisIndex:"all"}]},
      yAxis:[yVal({name:"%",gridIndex:0}),
             yVal({gridIndex:0,position:"right",splitLine:{show:false},
                   axisLabel:{color:C.orange,fontSize:10}}),
             yVal({name:"%",gridIndex:1,
                   axisLabel:{color:C.purple,fontSize:10},
                   nameTextStyle:{color:C.purple,fontSize:10}})],
      series:series}));
  }
  // 7) BTC 与 ETF 资金流：BTC 价格（上格）+ 每日净流入柱与累计线（下格）
  if(c.etf_flow&&c.etf_flow.t&&c.etf_flow.t.length){
    const e=c.etf_flow;
    // 两格共用同一时间范围与左右留白，保证上下坐标严格对齐
    const span=[].concat(e.t,e.flow_t,e.cum_t).filter(Boolean).sort();
    const t0=span[0],t1=span[span.length-1];
    // 极端单日流入/流出背景带（阈值与 plot_btc_etf_flow.py 一致：+0.9 B / -0.6 B）
    const IN_TH=0.9, OUT_TH=-0.6, bands=[];
    e.flow_b.forEach(function(v,i){
      if(v>=IN_TH||v<=OUT_TH){
        // 与 ECharts 时间轴一致：按本地时区解析 YYYY-MM-DD，避免背景带偏移
        const p=e.flow_t[i].split("-").map(Number);
        bands.push([
          {xAxis:new Date(p[0],p[1]-1,p[2]).getTime(),
           itemStyle:{color:v>=IN_TH?"rgba(255,215,0,.16)":"rgba(255,107,107,.16)"}},
          {xAxis:new Date(p[0],p[1]-1,p[2]+1).getTime()}
        ]);
      }
    });
    const bandOpt=bands.length?{silent:true,data:bands}:undefined;
    const series=[
      {name:"BTC 收盘价",type:"line",showSymbol:false,xAxisIndex:0,yAxisIndex:0,
        lineStyle:{color:C.orange,width:1.4},itemStyle:{color:C.orange},
        areaStyle:{color:"rgba(247,147,26,.10)"},data:pairs(e.t,e.btc),
        markArea:bandOpt},
      {name:"ETF 日净流入 (B)",type:"bar",xAxisIndex:1,yAxisIndex:1,barMaxWidth:6,
        itemStyle:{color:C.green},
        data:pairs(e.flow_t,e.flow_b).map(function(p){
          return {value:p,itemStyle:{color:(p[1]||0)>=0?"rgba(61,220,151,.8)":"rgba(255,92,92,.8)"}};
        }),
        markArea:bandOpt,
        markLine:(e.flow_t&&e.flow_t.length)?{silent:true,symbol:"none",
          data:[{xAxis:e.flow_t[0],lineStyle:{color:C.grey,type:"dotted"},
                 label:{show:true,formatter:"ETF 数据起点",color:"#8fa3bd",fontSize:9}}]}:undefined},
      {name:"累计净流入 (B)",type:"line",showSymbol:false,xAxisIndex:1,yAxisIndex:2,
        lineStyle:{color:C.purple,width:1.2},itemStyle:{color:C.purple},
        data:pairs(e.cum_t,e.cum_b)}
    ];
    init("chart-etf",base({
      grid:[{left:72,right:56,top:30,height:"46%"},{left:72,right:56,top:"62%",height:"26%"}],
      xAxis:[xTime({gridIndex:0,min:t0,max:t1}),xTime({gridIndex:1,min:t0,max:t1})],
      axisPointer:{link:[{xAxisIndex:"all"}]},
      yAxis:[yVal({name:"USD",gridIndex:0,
                   axisLabel:{color:C.orange,fontSize:10},
                   nameTextStyle:{color:C.orange,fontSize:10}}),
             yVal({name:"B",gridIndex:1}),
             yVal({name:"B",gridIndex:1,position:"right",splitLine:{show:false},
                   axisLabel:{color:C.purple,fontSize:10},
                   nameTextStyle:{color:C.purple,fontSize:10}})],
      series:series}));
  }
})();
"""


def _kpi_html(facts: dict[str, Any]) -> str:
    blocks: list[str] = []
    for item in _kpi_values(facts):
        unit = f'<span class="u">{_esc(item["unit"])}</span>' if item["unit"] else ""
        blocks.append(
            f'<div class="kpi {item["tone"]}"><div class="k">{_esc(item["label"])}</div>'
            f'<div class="v">{_esc(item["value"])}{unit}</div>'
            f'<div class="s">{_esc(item["sub"])}</div></div>'
        )
    return "".join(blocks)


def _failure_gaps(facts: dict[str, Any]) -> list[dict[str, Any]]:
    return [g for g in facts.get("gaps", []) if g.get("kind") == "dataset_failed"]


def _attention_md_lines(facts: dict[str, Any]) -> list[str]:
    """Markdown 首屏关注行：启用中的硬失败优先，停用项标为「无需处理」。"""
    failures = _failure_gaps(facts)
    enabled = [g for g in failures if g.get("enabled") is not False]
    disabled = [g for g in failures if g.get("enabled") is False]
    lines: list[str] = []
    for gap in (enabled + disabled)[:3]:
        if gap.get("enabled") is False:
            lines.append(f"> {_gap_detail_text(gap)}（无需处理）")
        else:
            lines.append(
                f"> **需你处理**：{_gap_detail_text(gap)}。"
                f"下一步：{gap.get('next_step')}"
            )
    return lines


def _gap_detail_text(gap: dict[str, Any]) -> str:
    kind = str(gap.get("kind") or "")
    if kind == "dataset_failed":
        dataset_id = gap.get("dataset_id") or "未知数据集"
        if gap.get("enabled") is False:
            head = f"{dataset_id} 已停用"
        else:
            head = f"{dataset_id} 采集失败（{gap.get('status')}）"
        error = str(gap.get("error_summary") or gap.get("detail") or "").strip()
        return f"{head}：{error}" if error else head
    if kind == "source_anomaly":
        return (f"{gap.get('dataset_id')}，{gap.get('count')} 条质量标记，"
                f"最近 {gap.get('last_at')}：{gap.get('detail')}")
    if kind == "batch_status":
        return (f"批次 {gap.get('status')}（{gap.get('finished_at')}，"
                f"exit {gap.get('exit_code')}）：{gap.get('detail', '')}")
    if kind in {"series_lagged", "series_missing"}:
        head = f"{gap.get('label')}（{gap.get('series')}）"
        return (f"{head}：预期 {gap.get('expected_asof') or '缺失'}，实际 "
                f"{gap.get('actual_asof') or '缺失'}；{gap.get('detail', '')}")
    label = gap.get("label") or gap.get("series") or kind
    return (f"{label}：预期 {gap.get('expected_asof') or '缺失'}，实际 "
            f"{gap.get('actual_asof') or '缺失'}；{gap.get('detail', '')}")


def _gap_md_lines(facts: dict[str, Any]) -> list[str]:
    """Markdown 缺口明细：硬失败置顶；自动处理的非核心噪音折叠计数。"""
    gaps = facts.get("gaps", [])
    if not gaps:
        return ["- 未发现显式缺口。", ""]
    grouped: dict[str, list[dict[str, Any]]] = {
        "await_release": [], "needs_check": [], "info": [],
    }
    for gap in gaps:
        grouped.setdefault(str(gap.get("category") or "needs_check"), []).append(gap)
    lines: list[str] = []
    for key in ("needs_check", "await_release", "info"):
        items = grouped[key]
        if not items:
            continue
        lines.append(f"### {GAP_CATEGORY_LABEL[key]}")
        lines.append("")
        auto = [
            g for g in items
            if g.get("kind") == "source_anomaly" and g.get("collapse", True)
        ]
        for gap in items:
            if gap.get("kind") == "source_anomaly" and gap.get("collapse", True):
                continue
            lines.append(f"- {_gap_detail_text(gap)}。下一步：{gap.get('next_step')}")
        if auto:
            if len(auto) <= 3:
                names = "、".join(str(g.get("dataset_id")) for g in auto)
                extra = f"：{names}"
            else:
                extra = ""
            lines.append(
                f"- {len(auto)} 个非核心数据集已自动跳过坏行"
                f"（本地保留上一有效值；明细见 JSON gaps）{extra}。"
                f"下一步：{auto[0].get('next_step')}"
            )
        lines.append("")
    return lines


def _gap_html(facts: dict[str, Any]) -> str:
    gaps = facts.get("gaps", [])
    if not gaps:
        return ('<div class="alert ok"><div class="alert-title">未发现显式缺口</div>'
                '<ul><li>所有展示序列均达到矩阵下限，且最近批次为成功态。</li></ul></div>')
    failures = _failure_gaps(facts)
    auto = [
        g for g in gaps
        if g.get("kind") == "source_anomaly" and g.get("collapse", True)
    ]
    core_anomalies = [
        g for g in gaps
        if g.get("kind") == "source_anomaly" and not g.get("collapse", True)
    ]
    needs = [
        g for g in gaps
        if g.get("kind") not in {"dataset_failed", "source_anomaly"}
        and g.get("category") != "await_release"
    ] + core_anomalies
    waiting = [g for g in gaps if g.get("category") == "await_release"]

    def _items(rows: list[dict[str, Any]]) -> str:
        return "".join(
            f"<li>{_esc(_gap_detail_text(g))}。下一步：{_esc(g.get('next_step') or '')}</li>"
            for g in rows
        )

    blocks: list[str] = []
    if failures:
        title = (
            f"需要你处理 · {len(failures)} 项采集失败"
            if any(g.get("enabled") is not False for g in failures)
            else f"已停用数据集 {len(failures)} 项"
        )
        blocks.append(
            f'<div class="alert danger"><div class="alert-title">{title}</div>'
            f'<ul>{_items(failures)}</ul></div>'
        )
    if needs:
        blocks.append(
            f'<div class="alert"><div class="alert-title">需核查 {len(needs)} 项'
            f'（报告照常产出，结论以 as-of 为准）</div><ul>{_items(needs)}</ul></div>'
        )
    if waiting:
        blocks.append(
            f'<div class="alert ok"><div class="alert-title">未到发布时点 '
            f'{len(waiting)} 项（正常）</div><ul>{_items(waiting)}</ul></div>'
        )
    if auto:
        blocks.append(
            f'<details class="gap-more"><summary>{len(auto)} 个非核心数据集已自动跳过坏行'
            f'（本地保留上一有效值，点击展开明细）</summary>'
            f'<ul>{_items(auto)}</ul></details>'
        )
    return "".join(blocks)


def _freshness_html(facts: dict[str, Any]) -> str:
    rows: list[str] = []
    for row in facts["freshness"]:
        tone = _status_tone(row["status"])
        rows.append(
            f'<tr class="{row["status"] if row["status"] != "ok" else ""}">'
            f"<td>{_esc(row['label'])}<span class=\"muted\"> · {_esc(row['series'])}</span></td>"
            f"<td>{_esc(row['group'])}</td>"
            f"<td class=\"st\">{_esc(row['expected_asof'] or '—')}</td>"
            f"<td class=\"st\">{_esc(row['actual_asof'] or '—')}</td>"
            f'<td><span class="st {tone}">{_esc(row["status_label"])}</span></td>'
            f"<td class=\"muted\">{_esc(row['note'])}</td></tr>"
        )
    return (
        '<table><thead><tr><th>序列</th><th>分组</th><th>矩阵下限</th>'
        '<th>实际 as-of</th><th>状态</th><th>说明</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody></table>'
    )


KEY_ASOF_SERIES = (
    "WRESBAL", "WTREGEN", "TGA_DAILY", "RRPONTSYD", "EFFR", "SOFR", "SRF",
    "DGS10", "VIXCLS", "DXY",
)


def _key_asof_html(facts: dict[str, Any]) -> str:
    """关键序列 as-of 一览（把散在正文的时点收成一张表）。"""
    by_code = {row.get("series"): row for row in facts.get("freshness", [])}
    rows: list[str] = []
    for code in KEY_ASOF_SERIES:
        row = by_code.get(code)
        if not row:
            continue
        tone = _status_tone(row["status"])
        rows.append(
            f"<tr><td>{_esc(row['label'])}<span class=\"muted\"> · {_esc(code)}</span></td>"
            f"<td class=\"st\">{_esc(row['actual_asof'] or '缺失')}</td>"
            f"<td class=\"st\">{_esc(row['expected_asof'] or '—')}</td>"
            f'<td><span class="st {tone}">{_esc(row["status_label"])}</span></td></tr>'
        )
    return (
        '<table><thead><tr><th>关键序列</th><th>实际 as-of</th>'
        '<th>矩阵下限</th><th>状态</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody></table>'
    )


def _rule_frequency(row: dict[str, Any]) -> str:
    f = row.get("frequency", {})
    return (f"{f.get('triggers', 0)}/{f.get('total', 0)} {f.get('unit', '')}"
            f"（{f.get('pct', 0)}%，{f.get('per_year', 0)}/年）")


def _rule_corroboration(row: dict[str, Any]) -> str:
    c = row.get("corroboration", {})
    if row.get("kind") == "background":
        return str(c.get("note") or "状态型，不作独立警报")
    lift = f"；lift {c.get('lift')}×" if c.get("lift") else ""
    return (f"{c.get('indicator')}：{c.get('hits')}/{c.get('n')}"
            f"（{c.get('pct')}%），基础 {c.get('base_pct')}%{lift}")


def _rule_current(row: dict[str, Any]) -> str:
    cur = row.get("current", {})
    value = cur.get("value") or "缺失"
    detail = cur.get("detail") or ""
    if row.get("kind") == "background":
        head = "状态中" if cur.get("active") else "未处于该状态"
    else:
        head = "触发" if cur.get("active") else "未触发"
    return f"{head} · {value}" + (f"；{detail}" if detail else "")


def _rules_md(facts: dict[str, Any]) -> list[str]:
    rules = facts.get("rules", {})
    rows = rules.get("rows", [])
    lines = [
        "## 风险规则回测",
        "",
        f"回测窗口：近 {rules.get('window_years', 2)} 年；"
        f"数据截至 {rules.get('asof') or '缺失'}。"
        "频率过高的规则只在状态转换时提示，不逐日告警。",
        "",
        "| 规则 | 类型 | 触发条件 | 近两年触发 | 区分度（触发时对应 / 基础） | 当前 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for row in rows:
        kind = "事件" if row.get("kind") == "event" else "背景"
        lines.append(
            f"| {row.get('label')} | {kind} | {row.get('condition')} | "
            f"{_rule_frequency(row)} | {_rule_corroboration(row)} | {_rule_current(row)} |"
        )
    lines.append("")
    return lines


def _rule_status(row: dict[str, Any]) -> tuple[str, str]:
    """当前状态 → (着色 tone, 状态标签)。背景规则只表示结构状态，不当作警报。"""
    cur = row.get("current") or {}
    if cur.get("value") in (None, "", "缺失"):
        return "muted", "缺失"
    if cur.get("active"):
        if row.get("kind") == "event":
            return "danger", "已触发"
        return "warn", "状态成立"
    if row.get("kind") == "event":
        return "ok", "未触发"
    return "muted", "未生效"


def _rules_html(facts: dict[str, Any]) -> str:
    rules = facts.get("rules", {})
    rows = rules.get("rows", [])
    if not rows:
        return '<div class="card muted">规则回测不可用（数据链路缺口）。</div>'
    body: list[str] = []
    for row in rows:
        cur = row.get("current") or {}
        is_event = row.get("kind") == "event"
        tone, status = _rule_status(row)
        row_cls = {"danger": ' class="rule-danger"', "warn": ' class="rule-warn"'}.get(tone, "")
        type_cls = "event" if is_event else "background"
        type_label = "事件" if is_event else "背景"
        value = cur.get("value") or "缺失"
        value_html = (
            "" if value == "缺失"
            else f'<span class="st {tone}">{_esc(value)}</span>'
        )
        detail = cur.get("detail") or ""
        detail_html = (
            f'<div class="rule-detail muted">{_esc(detail)}</div>' if detail else ""
        )
        body.append(
            f"<tr{row_cls}><td>{_esc(row.get('label'))}</td>"
            f'<td><span class="rule-badge {type_cls}">{type_label}</span></td>'
            f'<td class="muted">{_esc(row.get("condition"))}</td>'
            f'<td class="st">{_esc(_rule_frequency(row))}</td>'
            f'<td class="muted">{_esc(_rule_corroboration(row))}</td>'
            f'<td><span class="rule-badge {tone}">{status}</span>{value_html}'
            f"{detail_html}</td></tr>"
        )
    years = rules.get("window_years", 2)
    return (
        f'<div class="card"><div class="sect" style="border:0;padding:0;background:transparent">'
        f"<span class=\"muted\">回测窗口近 {years} 年；"
        f"数据截至 {_esc(rules.get('asof') or '缺失')}。频率过高的规则只在状态转换时提示。</span>"
        f'</div><table><thead><tr><th>规则</th><th>类型</th><th>触发条件</th>'
        f"<th>近 {years} 年触发</th><th>区分度（触发时对应 / 基础）</th><th>当前</th>"
        f'</tr></thead><tbody>{"".join(body)}</tbody></table>'
        '<div class="rule-legend muted">'
        '<span class="rule-badge danger">已触发</span>事件规则当前触发；'
        '<span class="rule-badge warn">状态成立</span>背景状态当前生效；'
        '<span class="rule-badge ok">未触发</span>事件规则当前未触发；'
        '<span class="rule-badge background">背景</span>状态型规则，不单独构成警报。'
        "</div></div>"
    )


_STATUS_TONE = {
    "紧张区": "danger", "预警区": "warn", "充裕区": "ok",
    "正常": "ok", "缺失": "background", "滞后": "warn",
    "已触发": "danger", "未触发": "ok", "状态成立": "warn",
    "已验证": "ok", "已证伪": "danger", "未到期": "background",
}
_SECTION_TONES = (
    ("数据缺口", "red"), ("风险规则", "yellow"), ("资金面", "cyan"),
    ("两池", "green"), ("水位", "blue"), ("因果", "purple"),
    ("利率", "orange"), ("BTC", "orange"), ("市场", "grey"),
    ("前瞻", "purple"), ("计分卡", "blue"), ("判断", "blue"),
    ("对比", "grey"),
)
_SECTION_TAG_RE = re.compile(
    r"［([^］]+)］|(状态成立|已触发|未触发|未到期|已验证|已证伪|"
    r"紧张区|预警区|充裕区|正常|缺失|滞后)"
)
_NUM_UNIT_RE = re.compile(
    r"(?<![\w.])([+\-−]?\d[\d,]*(?:\.\d+)?)(\s*)"
    r"(万亿美元|亿美元|USD|bp|T|B|%|条|个|项|天|周|次|年|日)"
)
_LEAD_RE = re.compile(r"^([^：:；;。]{1,20})[：:]")


def _tag_repl(match: re.Match[str]) -> str:
    label = match.group(1) or match.group(2) or ""
    tone = _STATUS_TONE.get(label, "background")
    return f'<span class="rule-badge {tone}">{label}</span>'


def _num_repl(match: re.Match[str]) -> str:
    return (
        f'<span class="num">{match.group(1)}{match.group(2)}'
        f"{match.group(3)}</span>"
    )


def _inline_rich(text: str) -> str:
    """转义后给状态词加彩色徽标、给带单位的数字加等宽高亮。"""
    escaped = html.escape(str(text))
    escaped = _SECTION_TAG_RE.sub(_tag_repl, escaped)
    return _NUM_UNIT_RE.sub(_num_repl, escaped)


def _rich_text(text: str) -> str:
    raw = str(text)
    match = _LEAD_RE.match(raw)
    # 只对以中文标签开头的短前缀加粗；CCXT/YAHOO 等数据集 ID 不加粗
    if match and re.search(r"[\u4e00-\u9fff]", match.group(1)):
        end = match.end()
        return (
            f'<strong class="lead-k">{_inline_rich(raw[:end])}</strong>'
            f"{_inline_rich(raw[end:])}"
        )
    return _inline_rich(raw)


def _section_tone(title: str) -> str:
    for keyword, tone in _SECTION_TONES:
        if keyword in title:
            return tone
    return "blue"


def _sections_html(narrative: dict[str, Any]) -> str:
    blocks: list[str] = []
    for section in narrative["sections"]:
        bullets = [str(b) for b in section.get("bullets", [])]
        if not bullets:
            continue
        title = str(section["title"])
        lead = f'<div class="sect-lead">{_rich_text(bullets[0])}</div>'
        rest = bullets[1:]
        if len(rest) > 8:
            items = "".join(f"<li>{_rich_text(line)}</li>" for line in rest)
            more = (
                f'<details class="sect-more"><summary>展开 {len(rest)} 条明细</summary>'
                f"<ul>{items}</ul></details>"
            )
        elif rest:
            items = "".join(f"<li>{_rich_text(line)}</li>" for line in rest)
            more = f"<ul>{items}</ul>"
        else:
            more = ""
        blocks.append(
            f'<div class="sect tone-{_section_tone(title)}">'
            f"<h3>{_esc(title)}</h3>{lead}{more}</div>"
        )
    return "".join(blocks)


def _b_str(value: Any) -> str:
    return "缺失" if value is None else f"{float(value):,.2f}"


def _tga_status_line(tga: dict[str, Any]) -> str:
    run = tga["run"]
    st = tga["status"]
    latest = st.get("latest") or {}
    cutoff = st.get("cutoff") or {}
    return (
        f"最新 TGA {_b_str(latest.get('tga_b'))} B（{latest.get('date') or '缺失'}）；"
        f"1 日 {_chg(latest.get('chg_1d_b'))} B / "
        f"7 日 {_chg(latest.get('chg_7d_b'))} B / "
        f"30 日 {_chg(latest.get('chg_30d_b'))} B（自然日口径）。"
        f"预测与余额同截止日 {cutoff.get('date') or run.get('data_cutoff_date')}"
        f"（该日余额 {_b_str(cutoff.get('tga_b'))} B），"
        f"run {run.get('origin_date')}（模型 {_esc(run.get('model_version'))}）"
    )


def _tga_warning(tga: dict[str, Any]) -> str:
    """预测陈旧 / horizon 已到期时的醒目提示（无问题返回空串）。"""
    stale = tga.get("stale") or {}
    items: list[str] = []
    if stale.get("is_stale"):
        cutoff = (tga.get("status") or {}).get("cutoff") or {}
        items.append(
            f"预测数据截止 {cutoff.get('date')}，距报告日 {stale.get('stale_days')} 天；"
            "请运行 scripts/tga_forecast.py 刷新预测后再读情景锚点。"
        )
    expired = stale.get("expired_horizons") or []
    if expired:
        tags = "、".join(f"T+{h}" for h in expired)
        items.append(f"已到期 horizon：{tags}（对应日期早于报告日，仅作历史对照）。")
    if not items:
        return ""
    body = "".join(f"<li>{_esc(item)}</li>" for item in items)
    return (
        '<div class="alert"><div class="alert-title">TGA 预测已过期</div>'
        f"<ul>{body}</ul></div>"
    )


def _tga_horizon_table(tga: dict[str, Any]) -> str:
    rows = tga.get("horizon_rows") or []
    if not rows:
        return '<div class="muted">无预测边界行。</div>'
    scenarios = rows[0].get("scenarios") or []
    head = "".join(f"<th>{_esc(scenario_label(s))}</th>" for s in scenarios)
    body: list[str] = []
    for row in rows:
        values = row.get("values") or {}
        cells = "".join(
            f'<td class="st">{_b_str(values.get(s))}</td>' for s in scenarios
        )
        body.append(
            f"<tr><td>T+{row.get('horizon')}</td>"
            f"<td class=\"st\">{_esc(row.get('target_date'))}</td>{cells}</tr>"
        )
    return (
        '<table><thead><tr><th>周期</th><th>日期</th>'
        f"{head}</tr></thead><tbody>{''.join(body)}</tbody></table>"
    )


def _tga_pressure_items(tga: dict[str, Any]) -> list[str]:
    p = tga.get("pressure")
    if not p:
        return ["暂缺：无 release_time ≤ 数据截止日的 Refunding 现金余额假设。"]
    return [
        f"现金余额假设（财政部公告，期终点 {p.get('period_end')}，"
        f"发布 {p.get('publication_time')}）：{_b_str(p.get('cash_target_b'))} B",
        f"情景锚点（同终点，基准情景）：{_b_str(p.get('predicted_b'))} B",
        f"融资压力 = 假设 − 锚点 = {_b_str(p.get('gap_b'))} B"
        "（正 = 情景路径低于财政部假设，存在融资压力；负 = 情景路径偏高）",
        "融资压力不等于财政部将按同等金额增发国债（可调整 bill/coupon 结构与节奏）",
    ]


def _tga_flows_table(tga: dict[str, Any], cap: int = 30) -> str:
    flows = tga.get("flows_rows") or []
    if not flows:
        return '<div class="muted">无逐日现金流。</div>'
    shown = flows[:cap]
    body: list[str] = []
    for row in shown:
        events = "、".join(row.get("events") or []) or "—"
        body.append(
            f"<tr><td class=\"st\">{_esc(row.get('date'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('income_b'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('outlay_b'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('net_b'))}</td>"
            f"<td class=\"muted\">{_esc(events)}</td></tr>"
        )
    note = ""
    if len(flows) > cap:
        note = (f'<div class="chart-note">仅展示前 {cap} 天'
                f"（全窗口 {len(flows)} 天，完整序列见审计 JSON）。</div>")
    return (
        '<table><thead><tr><th>日期</th><th>流入 (B)</th><th>流出 (B)</th>'
        f'<th>净现金流 (B)</th><th>主要事件</th></tr></thead>'
        f'<tbody>{"".join(body)}</tbody></table>{note}'
    )


def _tga_composition_table(tga: dict[str, Any]) -> str:
    comps = tga.get("composition") or []
    if not comps:
        return '<div class="muted">无构成数据。</div>'
    body: list[str] = []
    for row in comps:
        body.append(
            f"<tr><td>{_esc(row.get('label'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('inflow_b'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('outlay_b'))}</td>"
            f"<td class=\"st\">{_b_str(row.get('net_b'))}</td></tr>"
        )
    return (
        '<table><thead><tr><th>构成</th><th>流入 (B)</th><th>流出 (B)</th>'
        f'<th>净额 (B)</th></tr></thead><tbody>{"".join(body)}</tbody></table>'
    )


def _tga_footnote(tga: dict[str, Any]) -> str:
    share = tga.get("known_share")
    share_text = f"{share:.1f}%" if share is not None else "缺失"
    return (
        f"{_esc(tga.get('disclaimer'))} 驱动结构（基准情景、窗口合计）："
        f"{_esc(tga.get('drivers'))}。已知事件占毛现金流 {share_text}。"
        f"能力边界：{_esc(tga.get('capability_line'))}"
    )


def _tga_html(facts: dict[str, Any]) -> str:
    tga = facts.get("tga_report")
    if not tga:
        return ""
    pressure = "".join(f"<li>{_esc(item)}</li>" for item in _tga_pressure_items(tga))
    return (
        '<div class="card">'
        f'<div class="sect" style="border:0;padding:0 0 8px;background:transparent">'
        f"<span class=\"muted\">{_esc(_tga_status_line(tga))}</span></div>"
        f"{_tga_warning(tga)}"
        "<h3>情景路径（T+7～T+90 条件锚点）</h3>"
        f"{_tga_horizon_table(tga)}"
        "<h3 style=\"margin-top:12px\">融资压力（财政部现金余额假设 vs 情景锚点）</h3>"
        f"<ul style=\"margin:0;padding-left:17px;color:#b8c7db;font-size:12px;"
        f"line-height:1.7\">{pressure}</ul>"
        "<h3 style=\"margin-top:12px\">逐日现金流路径（基准情景）</h3>"
        f"{_tga_flows_table(tga)}"
        "<h3 style=\"margin-top:12px\">驱动因素归因（基准情景，窗口合计）</h3>"
        f"{_tga_composition_table(tga)}"
        f'<div class="chart-note">{_tga_footnote(tga)}</div>'
        "</div>"
    )


def _tga_warning_md(tga: dict[str, Any]) -> list[str]:
    stale = tga.get("stale") or {}
    lines: list[str] = []
    if stale.get("is_stale"):
        cutoff = (tga.get("status") or {}).get("cutoff") or {}
        lines.append(
            f"> **预测已过期**：数据截止 {cutoff.get('date')}，"
            f"距报告日 {stale.get('stale_days')} 天；请运行 scripts/tga_forecast.py 刷新。"
        )
    expired = stale.get("expired_horizons") or []
    if expired:
        tags = "、".join(f"T+{h}" for h in expired)
        lines.append(f"> 已到期 horizon：{tags}（对应日期早于报告日，仅作历史对照）。")
    return lines


def _tga_md(facts: dict[str, Any]) -> list[str]:
    """TGA 精简板块 Markdown（与 HTML 同内容；板块缺失时不输出）。"""
    tga = facts.get("tga_report")
    if not tga:
        return []
    lines = [
        "## TGA 预测（情景锚点）",
        "",
        f"- {_tga_status_line(tga)}",
        "",
        *_tga_warning_md(tga),
        "",
        "**情景路径（T+7～T+90 条件锚点，非点位预测）**",
        "",
    ]
    rows = tga.get("horizon_rows") or []
    if rows:
        scenarios = rows[0].get("scenarios") or []
        lines.append(
            "| 周期 | 日期 | "
            + " | ".join(scenario_label(s) for s in scenarios) + " |"
        )
        lines.append("|---|---|" + "---:|" * len(scenarios))
        for row in rows:
            values = row.get("values") or {}
            cells = " | ".join(_b_str(values.get(s)) for s in scenarios)
            lines.append(
                f"| T+{row.get('horizon')} | {row.get('target_date')} | {cells} |"
            )
    lines.extend(["", "**融资压力（财政部现金余额假设 vs 情景锚点）**", ""])
    lines.extend(f"- {item}" for item in _tga_pressure_items(tga))
    lines.extend(["", "**逐日现金流路径（基准情景）**", ""])
    flows = tga.get("flows_rows") or []
    if flows:
        lines.append("| 日期 | 流入 (B) | 流出 (B) | 净现金流 (B) | 主要事件 |")
        lines.append("|---|---:|---:|---:|---|")
        for row in flows[:30]:
            events = "、".join(row.get("events") or []) or "—"
            lines.append(
                f"| {row.get('date')} | {_b_str(row.get('income_b'))} "
                f"| {_b_str(row.get('outlay_b'))} | {_b_str(row.get('net_b'))} "
                f"| {events} |"
            )
        if len(flows) > 30:
            lines.append("")
            lines.append(f"仅展示前 30 天（全窗口 {len(flows)} 天，完整序列见审计 JSON）。")
    lines.extend([
        "",
        "**驱动因素归因（基准情景，窗口合计）**",
        "",
        "| 构成 | 流入 (B) | 流出 (B) | 净额 (B) |",
        "|---|---:|---:|---:|",
    ])
    for row in tga.get("composition") or []:
        lines.append(
            f"| {row.get('label')} | {_b_str(row.get('inflow_b'))} "
            f"| {_b_str(row.get('outlay_b'))} | {_b_str(row.get('net_b'))} |"
        )
    lines.extend(["", f"> {_tga_footnote(tga)}", ""])
    return lines


def _chart_notes(facts: dict[str, Any]) -> dict[str, str]:
    """每张图下方的文字摘要：随图始终可见，也是无脚本时的读数兜底。"""
    charts = facts["charts"]
    m = facts["metrics"]

    r = m["reserve"]
    band = charts["reserve"].get("bands") or {}
    band_text = ""
    if band.get("p20"):
        band_text = (
            f"；滚动 5 年 P20/P50/P80 = {_fmt(band['p20'][-1])}/"
            f"{_fmt(band['p50'][-1])}/{_fmt(band['p80'][-1])} T"
        )
    turning = charts["reserve"].get("turning") or {}
    turn_text = f"；最近转折 {turning['t']}（{turning['label']}）" if turning else ""
    reserve_note = (
        f"最新 {_fmt(r.get('level_t'), 3)} T（{r.get('asof') or '缺失'}），"
        f"5 年分位 {_pct(r.get('pct_5y'))}，{r.get('zone') or '未知'}"
        f"{band_text}{turn_text}。红色 3.0 T / 黄色 3.2 T 为阈值线；"
        "分位带按最多 5 年滚动窗口计算（2021 年初样本不足 5 年）。"
    )

    t = m["three_pool"]
    lv = t.get("levels") or {}
    pool = charts["three_pool"]
    if pool.get("onrrp_zero"):
        pool_note = (
            f"ON RRP 当前连续低于 1 B 自 {pool.get('zero_since') or '未知'} 起，"
            f"三池实质退化为两池：准备金 {_fmt(lv.get('reserve'), 3)} T、"
            f"TGA {_fmt(lv.get('tga'), 3)} T。"
            "缓冲只剩准备金与 TGA，财政抽水直接落在准备金上。"
        )
    else:
        pool_note = (
            f"准备金 {_fmt(lv.get('reserve'), 3)} T、TGA {_fmt(lv.get('tga'), 3)} T、"
            f"ON RRP {_fmt(lv.get('onrrp'), 3)} T（{t.get('latest_date') or '缺失'}）。"
        )

    latest = (m.get("weekly_decomp") or {}).get("latest") or {}
    labels = {"dA": "ΔA", "tga": "TGA", "onrrp": "ON RRP", "cash": "现金", "other": "其他"}
    comps = {k: float(latest[k]) for k in labels if latest.get(k) is not None}
    dominant = max(comps.items(), key=lambda kv: abs(kv[1])) if comps else None
    dom_text = (
        f"，最大分项 {labels[dominant[0]]} {_chg(dominant[1])} B" if dominant else ""
    )
    decomp_note = (
        f"最近一周 ΔR {_chg(latest.get('dR'))} B{dom_text}；"
        "各分项正负堆叠：0 轴上方为回补、下方为抽水，分项代数和恰为 ΔR"
        "（柱顶圆点即 ΔR）；「其他」为不可拆残差。"
    )

    f = m["funding"]
    st = charts["funding"].get("stats") or {}
    peak = st.get("srf_peak") or {}
    peak_text = (
        f"，峰值 {_fmt(peak.get('v'))} B（{peak.get('t')}）" if peak else ""
    )
    funding_note = (
        f"SOFR-EFFR {_fmt(f.get('spread_bp'), 1)} bp（阈值 12 / 17 bp），"
        f"SRF {_fmt(f.get('srf_usage_b'))} B（阈值 3 B）；图表区间内 spread≥12 bp 的 "
        f"{st.get('days_spread_ge_warn', 0)} 天中有 {st.get('days_both', 0)} 天"
        f"同日出现 SRF 动用{peak_text}。红点即两者同日叠加。"
    )

    g = charts["tga_daily"]
    te = g.get("tax_effect") or {}
    last = g["v"][-1] if g.get("v") else None
    tga_note = (
        f"TGA 日值 {_fmt(last, 1)} B（{m['tga'].get('daily_asof') or '缺失'}）；"
        f"图表区间内税期参考日 {len(g.get('tax_dates') or [])} 个，"
        f"税期后一周 TGA 平均变化 {_chg(te.get('avg_chg_b'))} B"
        f"（{te.get('n', 0)} 次可观测）；下一税期 {g.get('next_tax') or '未配置'}。"
        "浅黄竖线为税期参考日，灰色点线为预测起点。"
    )

    rates = charts.get("rates") or {}
    if rates.get("t"):
        probs = rates.get("probs") or {}
        effr_series = rates.get("effr") or []
        spread_series = rates.get("spread") or []
        effr_last = effr_series[-1] if effr_series else None
        spread_last = spread_series[-1] if spread_series else None
        prob_text = (
            f"下次议息概率（启发式，非利率期货隐含）：按兵不动 {probs['hold']:.0%} / "
            f"加息 {probs['hike']:.0%} / 降息 {probs['cut']:.0%}"
            f"（信号 {probs['signal_bp']:+.0f} bp）"
            if probs else "议息概率不可用（样本不足）"
        )
        rates_note = (
            f"DGS2 {_fmt(rates['dgs2'][-1])}%、EFFR {_fmt(effr_last)}%、"
            f"利差 {_chg(spread_last, 2)}%（{rates['t'][-1]}）；{prob_text}。"
            "上格 BTC 为右轴（USD），下格为 DGS2−EFFR 利差。"
        )
    else:
        rates_note = "DGS2 / EFFR 序列缺失（显式缺口），利率图不可用。"

    etf = charts.get("etf_flow") or {}
    if etf.get("t"):
        st = etf.get("stats") or {}
        btc_series = etf.get("btc") or []
        flow_series = etf.get("flow_b") or []
        btc_last = btc_series[-1] if btc_series else None
        flow_last = flow_series[-1] if flow_series else None
        corr30 = st.get("corr_30d")
        etf_note = (
            f"BTC 最新 {_fmt(btc_last, 0)} USD；当日 ETF 净流入 "
            f"{_chg(flow_last, 2)} B；ETF 自 "
            f"{st.get('since_inception_start') or '缺失'} 起累计 "
            f"{_fmt(st.get('since_inception_b'), 2)} B，"
            f"净流入日占比 {_fmt(st.get('inflow_pct'), 1)}%，"
            f"近 30 日「收益-流入」相关 "
            f"{corr30 if corr30 is not None else '—'}。"
            "下格柱=每日净流入（绿入红出），紫线=累计（右轴）；"
            "ETF 数据起点前下格为空；"
            "金/红背景=单日净流入 ≥ +0.9 B / 净流出 ≤ −0.6 B 的极端日。"
        )
    else:
        etf_note = "BTC / ETF 净流入序列缺失（显式缺口），资金流图不可用。"

    return {
        "chart-reserve": reserve_note,
        "chart-pool": pool_note,
        "chart-decomp": decomp_note,
        "chart-funding": funding_note,
        "chart-tga": tga_note,
        "chart-rates": rates_note,
        "chart-etf": etf_note,
    }


def _chart_card(
    title: str, element_id: str, data_present: bool,
    wide: bool = False, note: str = "",
) -> str:
    cls = "card wide" if wide else "card"
    if data_present:
        body = f'<div class="chart" id="{element_id}"></div>'
    else:
        body = '<div class="chart empty">无可用序列（显式缺口）</div>'
    note_html = f'<div class="chart-note">{_esc(note)}</div>' if note else ""
    return f'<div class="{cls}"><h3>{_esc(title)}</h3>{body}{note_html}</div>'


def render_html(
    facts: dict[str, Any], narrative: dict[str, Any], report_day: date
) -> str:
    charts = facts["charts"]
    js_data = json.dumps(facts, ensure_ascii=False, allow_nan=False, default=_json_default)
    js_data = js_data.replace("<", "\\u003c")

    kpis = _kpi_html(facts)
    summary = "".join(f"<li>{_esc(line)}</li>" for line in _summary_lines(facts, narrative))
    batch = facts.get("batch_status") or {}
    batch_status = str(batch.get("status", "缺失"))
    batch_tone = "ok" if batch_status in {"success", "ok"} else "warn"
    decomp_zero = bool(charts["decomp"].get("onrrp_zero"))
    early_badge = (
        '<span class="badge warn">半日市 13:00 ET 收盘</span>'
        if (facts.get("calendar") or {}).get("early_close") else ""
    )
    status_badge = (
        '<span class="badge danger">数据降级（见缺口与 as-of）</span>'
        if facts.get("status") == "degraded" else ""
    )
    decomp_title = ("周度流动性分解（近 13 周，B；ON RRP 已归零）"
                    if decomp_zero else "周度流动性分解（近 13 周，B）")
    notes = _chart_notes(facts)
    etf_flow_start = ((charts.get("etf_flow") or {}).get("flow_t") or [None])[0]
    etf_title = "BTC 价格与 ETF 资金流（2021 年起"
    if etf_flow_start:
        etf_title += f"，ETF 自 {etf_flow_start}"
    etf_title += "）"
    chart_cards = "".join([
        _chart_card("准备金水位与滚动 5 年分位带（2021 年起，T）", "chart-reserve",
                    bool(charts["reserve"]["t"]), note=notes["chart-reserve"]),
        _chart_card("两池结构（ON RRP 已归零，2021 年起，T）"
                    if charts["three_pool"].get("onrrp_zero") else "三池结构（2021 年起，T）",
                    "chart-pool", bool(charts["three_pool"]["t"]),
                    note=notes["chart-pool"]),
        _chart_card(decomp_title, "chart-decomp",
                    bool(charts["decomp"]["t"]), wide=decomp_zero,
                    note=notes["chart-decomp"]),
        _chart_card("SOFR-EFFR 与 SRF 用量（2021 年起）", "chart-funding",
                    bool(charts["funding"]["t"]), note=notes["chart-funding"]),
        _chart_card("TGA 日值、税期与预测情景（2021 年起，B）", "chart-tga",
                    bool(charts["tga_daily"]["t"]), wide=True,
                    note=notes["chart-tga"]),
        _chart_card("利率与政策定价：DGS2 / EFFR / BTC（2021 年起）", "chart-rates",
                    bool((charts.get("rates") or {}).get("t")), wide=True,
                    note=notes["chart-rates"]),
        _chart_card(etf_title, "chart-etf",
                    bool((charts.get("etf_flow") or {}).get("t")), wide=True,
                    note=notes["chart-etf"]),
    ])

    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>每日流动性简报 · {report_day.isoformat()}</title>
<style>{_CSS}</style>
</head>
<body>
<div class="wrap">
  <div class="brand"><span class="dot"></span>CHRONOFORGE · DAILY LIQUIDITY</div>
  <h1>每日流动性简报</h1>
  <div class="sub">{report_day.isoformat()} · {weekday_cn(report_day)} · 美股盘前（手动运行）
    <span class="badge {batch_tone}">批次 {_esc(batch_status)}</span>
    {status_badge}
    {early_badge}
    <span class="badge">模板模式</span>
  </div>
  <div class="cutoff">{_esc(narrative['data_cutoff_line'])}</div>
  <div class="cutoff muted">{_esc(narrative['calendar_line'])}</div>
  {_gap_html(facts)}
  {_regime_html(facts)}
  <h2>关键序列 as-of</h2>
  <div class="card">{_key_asof_html(facts)}</div>
  <div class="kpis">{kpis}</div>
  <h2>摘要</h2>
  <div class="sect"><ul>{summary}</ul></div>
  <h2>图表</h2>
  <noscript><div class="alert"><div class="alert-title">图表需要 JavaScript</div>
  <ul><li>当前未启用脚本，图表区为空；上方 KPI、每张图下方的文字摘要与全部表格仍可阅读。</li></ul></div></noscript>
  <div class="grid">{chart_cards}</div>
  <h2>TGA 预测（情景锚点）</h2>
  {_tga_html(facts)}
  <h2>新鲜度矩阵</h2>
  <div class="card">{_freshness_html(facts)}</div>
  <h2>风险规则回测</h2>
  {_rules_html(facts)}
  <h2>分项说明</h2>
  {_sections_html(narrative)}
  <footer>
    {_esc(narrative['scope_note'])}<br>
    {_esc(narrative['method_note'])}<br>
    数据源：visualization/export_data.py::build_payload；质量 flag：meta/chronoforge.db；
    批次状态：var/run/daily_update.json。· <a href="index.html">历史报告索引</a>
  </footer>
</div>
<script>window.CF_REPORT_DATA = {js_data};</script>
<script src="assets/echarts.min.js"></script>
<script>{_JS_CHARTS}</script>
</body>
</html>
"""


def render_index(entries: list[dict[str, Any]], report_day: date) -> str:
    """历史报告索引页（静态，无 JS 也能读）。"""
    rows: list[str] = []
    for item in entries:
        day = str(item["date"])
        status = str(item.get("status") or "unknown")
        tone = {"generated": "ok", "degraded": "danger"}.get(status, "muted")
        label = {"generated": "已生成", "degraded": "降级产出"}.get(status, status)
        core = (
            f"{item['core_ok']}/{item['core_total']}"
            if item.get("core_ok") is not None else "—"
        )
        chg = item.get("reserve_chg_4w_b")
        rows.append(
            "<tr>"
            f"<td><a href=\"{_esc(day)}.html\">{_esc(day)}</a></td>"
            f"<td class=\"muted\">{_esc(weekday_cn(date.fromisoformat(day)) if _is_date(day) else '—')}</td>"
            f"<td><span class=\"st {tone}\">{_esc(label)}</span></td>"
            f"<td class=\"num\">{_fmt(item.get('reserve_t'), 3)}</td>"
            f"<td class=\"num\">{_chg(chg)}</td>"
            f"<td class=\"num\">{_esc(core)}</td>"
            f"<td class=\"num\">{_esc(item.get('gaps', 0))}</td>"
            f"<td class=\"muted\"><a href=\"{_esc(day)}.md\">MD</a> · "
            f"<a href=\"{_esc(day)}.json\">JSON</a></td>"
            "</tr>"
        )
    latest = entries[0]["date"] if entries else "—"
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>每日流动性简报 · 历史索引</title>
<style>{_CSS}</style>
</head>
<body>
<div class="wrap">
  <div class="brand"><span class="dot"></span>CHRONOFORGE · DAILY LIQUIDITY</div>
  <h1>日报历史索引</h1>
  <div class="sub">共 {len(entries)} 份 · 最新 {_esc(latest)} · 索引随每次生成刷新</div>
  <div class="cutoff">报告在北京时间 16:10（08:10 UTC）批次完成后生成；非交易日不生成、不写文件。
  保留最近 180 天，更早的三件套自动清理；索引本身始终保留。</div>
  <div class="card" style="margin-top:14px">
    <table>
      <thead><tr><th>日期</th><th>星期</th><th>状态</th><th>准备金（T）</th>
      <th>4 周变化（B）</th><th>核心完整度</th><th>缺口数</th><th>其他格式</th></tr></thead>
      <tbody>{''.join(rows) if rows else '<tr><td colspan="8" class="muted">暂无报告</td></tr>'}</tbody>
    </table>
  </div>
</div>
</body>
</html>
"""


def _is_date(value: str) -> bool:
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def render_json(
    facts: dict[str, Any], narrative: dict[str, Any], report_day: date
) -> dict[str, Any]:
    audit = {k: v for k, v in facts.items() if k != "charts"}
    audit["report_date"] = report_day.isoformat()
    audit["narrative"] = narrative
    audit["chart_data_note"] = (
        "图表序列由同一 build_payload 结果裁剪生成，未写入本审计 JSON；"
        "可按 metrics.definitions 复算。"
    )
    return audit


def dump_json(data: dict[str, Any]) -> str:
    return json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False, default=_json_default)
