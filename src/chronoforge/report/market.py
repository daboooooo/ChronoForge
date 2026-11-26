"""市场交互图表数据：利率（DGS2/EFFR/BTC）与 ETF 资金流。

移植自 scripts/plot_rates_2y_effr.py 与 scripts/plot_btc_etf_flow.py 的纯计算部分，
只产出日报 HTML ECharts 所需的数据块（不画 PNG、不做 CLI）。序列全部来自
``visualization/export_data.py::build_payload`` 的裁剪结果，缺失时不估算、返回空块。
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

from chronoforge.report.metrics import Pair, to_pairs

# ── 与 plot 脚本一致的分析常量 ──────────────────────────────────────
MOVE_MIN_BP = 20.0      # |ΔEFFR| >= 20bp 计为一次政策动作
POLICY_STEP_BP = 25.0   # 一次标准议息动作 = 25bp
MOM_WINDOW = 30         # 短期动量观察窗（交易日）
CHART_START = date(2021, 1, 1)  # 图表统一展示起点；序列更晚时按最早可用数据展示

_EMPTY_RATES: dict[str, Any] = {
    "t": [], "dgs2": [], "effr": [], "btc": [],
    "spread_t": [], "spread": [], "probs": None,
}
_EMPTY_ETF: dict[str, Any] = {
    "t": [], "btc": [], "flow_t": [], "flow_b": [],
    "cum_t": [], "cum_b": [], "stats": {},
}


def _pairs_in_window(block: dict[str, Any] | None, start: date) -> list[Pair]:
    return [(d, v) for d, v in to_pairs(block) if d >= start]


# ── 利率：政策动作识别与议息概率 ────────────────────────────────────


def policy_moves(effr: list[Pair]) -> list[tuple[date, float]]:
    """识别政策动作日（|ΔEFFR| >= MOVE_MIN_BP），返回 (日期, 变动bp)。"""
    out: list[tuple[date, float]] = []
    for i in range(1, len(effr)):
        delta_bp = (effr[i][1] - effr[i - 1][1]) * 100.0
        if abs(delta_bp) >= MOVE_MIN_BP:
            out.append((effr[i][0], delta_bp))
    return out


def meeting_probabilities(
    dgs2: list[Pair], moves: list[tuple[date, float]]
) -> dict[str, Any] | None:
    """启发式三分类概率：下次议息会议 hold / hike / cut（移植 plot 脚本）。

    核心信号 s（bp）= 尚未被 EFFR 兑现的 2Y 定价变动：
    s = 0.5 × 近 30 交易日 DGS2 变动 + 0.5 × 上次动作以来未兑现部分。
    以 s/25 为对数几率做 softmax 三分类；数据不足返回 None。
    """
    if len(dgs2) <= MOM_WINDOW:
        return None
    s_mom = (dgs2[-1][1] - dgs2[-1 - MOM_WINDOW][1]) * 100.0
    if moves:
        last_d, last_bp = moves[-1]
        prev = next((v for d, v in reversed(dgs2) if d <= last_d), None)
        since = [p for p in dgs2 if p[0] > last_d]
        if prev is not None and len(since) >= 2:
            s_gap = (since[-1][1] - prev) * 100.0 - last_bp
        else:
            s_gap = 0.0
    else:
        s_gap = s_mom
    signal = 0.5 * s_mom + 0.5 * s_gap
    up = max(0.0, signal) / POLICY_STEP_BP
    down = max(0.0, -signal) / POLICY_STEP_BP
    logits = [1.0, up - 0.8 * down, down - 0.8 * up]
    peak = max(logits)
    exps = [math.exp(x - peak) for x in logits]
    total = sum(exps)
    return {
        "s_mom_bp": round(s_mom, 1),
        "s_gap_bp": round(s_gap, 1),
        "signal_bp": round(signal, 1),
        "hold": round(exps[0] / total, 4),
        "hike": round(exps[1] / total, 4),
        "cut": round(exps[2] / total, 4),
    }


def build_rates_chart(payload: dict[str, Any], report_day: date) -> dict[str, Any]:
    """DGS2/EFFR/BTC + 利差数据块（2021-01-01 起；以 DGS2 交易日为基准日）。"""
    start = CHART_START
    dgs2 = _pairs_in_window(payload["series"].get("DGS2"), start)
    effr = _pairs_in_window(payload["series"].get("EFFR"), start)
    btc = _pairs_in_window(payload["series"].get("BTC"), start)
    if not dgs2 or not effr:
        return dict(_EMPTY_RATES)

    dgs2_map = dict(dgs2)
    effr_map = dict(effr)
    btc_map = dict(btc)
    base = [d for d, _ in dgs2]
    btc_vals: list[float | None] = []
    last_btc: float | None = None
    for d in base:
        if d in btc_map:
            last_btc = btc_map[d]
        btc_vals.append(last_btc)

    spread = [
        (d, round((dgs2_map[d] - effr_map[d]), 4))
        for d in base
        if d in effr_map
    ]
    probs = meeting_probabilities(dgs2, policy_moves(effr))
    return {
        "t": [d.isoformat() for d in base],
        "dgs2": [round(v, 4) for _, v in dgs2],
        "effr": [round(effr_map[d], 4) if d in effr_map else None for d in base],
        "btc": btc_vals,
        "spread_t": [d.isoformat() for d, _ in spread],
        "spread": [v for _, v in spread],
        "probs": probs,
    }


# ── ETF 资金流：统计与相关性 ────────────────────────────────────────


def flow_stats(flow: list[Pair]) -> dict[str, Any]:
    """ETF 净流入基本统计量（金额 B）。"""
    values = [v for _, v in flow]
    if not values:
        return {}
    total_days = len(values)
    inflow_days = sum(1 for v in values if v > 0)
    outflow_days = sum(1 for v in values if v < 0)

    def _max_run(sign: int) -> int:
        best = run = 0
        for v in values:
            if v * sign > 0:
                run += 1
                best = max(best, run)
            else:
                run = 0
        return best

    return {
        "total_days": total_days,
        "inflow_pct": round(inflow_days / total_days * 100.0, 1),
        "outflow_days": outflow_days,
        "cumulative_b": round(sum(values) / 1e9, 2),
        "avg_inflow_b": (
            round(sum(v for v in values if v > 0) / inflow_days / 1e9, 3)
            if inflow_days else None
        ),
        "avg_outflow_b": (
            round(sum(v for v in values if v < 0) / outflow_days / 1e9, 3)
            if outflow_days else None
        ),
        "max_consecutive_in": _max_run(1),
        "max_consecutive_out": _max_run(-1),
    }


def flow_correlation(btc: list[Pair], flow: list[Pair]) -> dict[str, Any]:
    """BTC 日收益率与 ETF 净流入的相关性（共同交易日）。"""
    flow_map = dict(flow)
    btc_map = dict(btc)
    common = [d for d, _ in flow if d in btc_map]
    if len(common) < 10:
        return {"corr_30d": None, "corr_all": None}
    rets: list[float] = []
    flows: list[float] = []
    prev = btc_map[common[0]]
    for d in common[1:]:
        cur = btc_map[d]
        if prev:
            rets.append(cur / prev - 1.0)
            flows.append(flow_map[d])
        prev = cur
    if len(rets) < 10:
        return {"corr_30d": None, "corr_all": None}
    corr_all = _corr(rets, flows)
    corr_30 = _corr(rets[-MOM_WINDOW:], flows[-MOM_WINDOW:]) if len(rets) >= MOM_WINDOW else None
    return {
        "corr_all": round(corr_all, 3) if corr_all is not None else None,
        "corr_30d": round(corr_30, 3) if corr_30 is not None else None,
    }


def _corr(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 2 or n != len(ys):
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=False))
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return None
    return cov / math.sqrt(vx * vy)


def build_etf_flow_chart(payload: dict[str, Any], report_day: date) -> dict[str, Any]:
    """BTC 价格与 ETF 净流入数据块（2021-01-01 起；ETF 序列自其最早可用日起）。"""
    start = CHART_START
    btc = _pairs_in_window(payload["series"].get("BTC"), start)
    flow = _pairs_in_window(payload["series"].get("ETF_FLOW"), start)
    if not btc or not flow:
        return dict(_EMPTY_ETF)

    btc_map = dict(btc)
    base = [d for d, _ in btc]
    flow_b = [(d, round(v / 1e9, 3)) for d, v in flow]
    cum = 0.0
    cum_points: list[tuple[date, float]] = []
    for d, v in flow_b:
        cum += v
        cum_points.append((d, round(cum, 3)))

    last_btc: float | None = None
    btc_vals: list[float | None] = []
    for d in base:
        if d in btc_map:
            last_btc = btc_map[d]
        btc_vals.append(last_btc)

    stats = flow_stats(flow)
    stats["corr_30d"] = None
    stats["corr_all"] = None
    stats.update(flow_correlation(btc, flow))
    # 图表区间累计与上市以来累计并列；ETF 数据晚于图表起点时两者一致。
    full_flow = to_pairs(payload["series"].get("ETF_FLOW"))
    stats["since_inception_b"] = (
        round(sum(v for _, v in full_flow) / 1e9, 2) if full_flow else None
    )
    stats["since_inception_start"] = (
        full_flow[0][0].isoformat() if full_flow else None
    )
    return {
        "t": [d.isoformat() for d in base],
        "btc": btc_vals,
        "flow_t": [d.isoformat() for d, _ in flow_b],
        "flow_b": [v for _, v in flow_b],
        "cum_t": [d.isoformat() for d, _ in cum_points],
        "cum_b": [v for _, v in cum_points],
        "stats": stats,
    }
