"""Regime 收敛层：把日报指标收敛为确定性 regime 状态与方向建议。

规则与映射规则表 v1 一致，阈值与 ``scripts/backtest_regime_mapping.py`` 的
回测重放完全相同（同一组常量），回测证据见
``var/backtest/regime_mapping_*.json``（2026-11-26 回测，价格窗口
2020-12 → 2026-11，受本地数据起点约束）。

生效格子（通过方向门禁 + 对照分离检验，才允许输出方向建议）：
- 扩张 → SPX/NDX/BTC 偏多
- 收缩 → DXY 偏多
未通过门禁的格子（TLT 全部、IWM 全部、DXY 扩张、BTC 收缩）一律不输出
方向建议；无证据不产出结论。

压力警报（SOFR−EFFR > 17 bp 或 VIX ≥ 30）优先于 regime 本身：仓位档位
强制降为防御，方向建议清空。
"""

from __future__ import annotations

import math
from bisect import bisect_right
from datetime import date, timedelta
from typing import Any

from chronoforge.report.metrics import to_pairs

# ── R1–R6 阈值（与回测常量一致；改这里必须同步改回测并重跑） ──
RESERVE_TIGHT_T = 3.0   # R1 紧张区下限（T）
RESERVE_WARN_T = 3.2    # R1 预警区下限（T）
RESERVE_CHG_B = 50.0    # R2 准备金 4 周变化死区（B）
RRP_CHG_B = 20.0        # R3 ON RRP 4 周变化死区（B）
TGA_CHG_B = 50.0        # R4 TGA 4 周变化死区（B）
SPREAD_WARN_BP = 12.0   # R5 预警（bp）
SPREAD_DANGER_BP = 17.0 # R5 极端 → 压力警报（bp）
SRF_TRIGGER_B = 1.0     # R6 30 日内单日 SRF ≥ 1B 记 −1
VIX_STRESS = 30.0       # 压力警报：VIX ≥ 30
SCORE_EXPAND = 2        # 总分 ≥ +2 → 扩张
SCORE_CONTRACT = -2     # 总分 ≤ −2 → 收缩
WINDOW_DAYS = 28        # 4 周 = 28 自然日（与 metrics.change_over 口径一致）
STALE_DAYS = 7          # 日频组件最大可容忍观测滞后

REGIME_LABEL = {"expand": "扩张", "neutral": "中性", "contract": "收缩"}
TIER_LABEL = {
    "standard": "标准仓",
    "half": "半仓（只做强信号）",
    "light": "轻仓/观望",
    "defense": "空仓/防御",
}

# ── 生效格子（回测通过门禁的映射；其余格子不得加入） ──
# evidence 字段来自 var/backtest/regime_mapping_*_2026-11-26.json
ACTIVE_CELLS: dict[str, list[dict[str, Any]]] = {
    "expand": [
        {
            "asset": "SPX", "label": "S&P 500", "direction": "long",
            "evidence": {"n": 542, "mean_pct": 1.24, "win_rate_pct": 71.6,
                         "welch_t": 4.82, "backtest": "2026-11-26"},
        },
        {
            "asset": "NDX", "label": "NASDAQ-100", "direction": "long",
            "evidence": {"n": 542, "mean_pct": 1.31, "win_rate_pct": 66.4,
                         "welch_t": 3.24, "backtest": "2026-11-26"},
        },
        {
            "asset": "BTC", "label": "BTC", "direction": "long",
            "evidence": {"n": 790, "mean_pct": 2.53, "win_rate_pct": 55.2,
                         "welch_t": 2.90, "backtest": "2026-11-26"},
        },
    ],
    "contract": [
        {
            "asset": "DXY", "label": "美元指数", "direction": "long",
            "evidence": {"n": 267, "mean_pct": 0.33, "win_rate_pct": 58.1,
                         "welch_t": 2.55, "backtest": "2026-11-26"},
        },
    ],
}

ASSET_HINT = {
    "SPX": "美股大盘（SPY/ES 对应标的由决策表给出）",
    "NDX": "美股科技（QQQ/NQ 对应标的由决策表给出）",
    "BTC": "比特币（BTCUSDT）",
    "DXY": "美元（UUP 或美元存款对应载体由决策表给出）",
}


def _at_or_before(pairs: list[tuple[date, float]], target: date) -> tuple[date, float] | None:
    i = bisect_right(pairs, (target, math.inf))
    return pairs[i - 1] if i else None


def _chg_over_days(pairs: list[tuple[date, float]], t: date, days: int) -> float | None:
    last = _at_or_before(pairs, t)
    if last is None:
        return None
    base = _at_or_before(pairs, t - timedelta(days=days))
    if base is None or base[0] == last[0]:
        return None
    return last[1] - base[1]


def _score_parts(
    *,
    reserve_t: float | None,
    reserve_chg4w_b: float | None,
    rrp_chg4w_b: float | None,
    tga_chg4w_b: float | None,
    spread_bp: float | None,
    srf_max30d_b: float | None,
) -> dict[str, int]:
    """R1–R6 分项打分；缺失组件记 0 分（不估算）。"""
    parts: dict[str, int] = {"R1": 0, "R2": 0, "R3": 0, "R4": 0, "R5": 0, "R6": 0}
    if reserve_t is not None:
        parts["R1"] = 1 if reserve_t >= RESERVE_WARN_T else (
            0 if reserve_t >= RESERVE_TIGHT_T else -1)
    if reserve_chg4w_b is not None:
        parts["R2"] = 1 if reserve_chg4w_b >= RESERVE_CHG_B else (
            -1 if reserve_chg4w_b <= -RESERVE_CHG_B else 0)
    if rrp_chg4w_b is not None:
        parts["R3"] = 1 if rrp_chg4w_b <= -RRP_CHG_B else (
            -1 if rrp_chg4w_b >= RRP_CHG_B else 0)  # RRP 下降 = 释放流动性
    if tga_chg4w_b is not None:
        parts["R4"] = 1 if tga_chg4w_b <= -TGA_CHG_B else (
            -1 if tga_chg4w_b >= TGA_CHG_B else 0)  # TGA 下降 = 净投放
    if spread_bp is not None:
        parts["R5"] = -2 if spread_bp > SPREAD_DANGER_BP else (
            -1 if spread_bp >= SPREAD_WARN_BP else 0)
    if srf_max30d_b is not None and srf_max30d_b >= SRF_TRIGGER_B:
        parts["R6"] = -1
    return parts


def _component_values(payload: dict[str, Any], t: date) -> dict[str, Any]:
    """t 时点可得信息下的组件现值（只回看，不前视）。"""
    series = payload.get("series", {})
    reserve_w = [(d, v / 1e6) for d, v in to_pairs(series.get("WRESBAL"))]
    rrp = to_pairs(series.get("RRPONTSYD"))
    tga_raw = to_pairs(payload.get("tga", {}).get("daily"))
    sofr = {d: v for d, v in to_pairs(series.get("SOFR"))}
    effr = {d: v for d, v in to_pairs(series.get("EFFR"))}
    spread = [(d, round((sofr[d] - effr[d]) * 100.0, 1))
              for d in sorted(set(sofr) & set(effr))]
    srf = to_pairs(series.get("SRF_USAGE"))
    vix = to_pairs(series.get("VIXCLS"))

    r = _at_or_before(reserve_w, t)
    r_base = _at_or_before(reserve_w, t - timedelta(days=WINDOW_DAYS)) if r else None
    reserve_chg = (round((r[1] - r_base[1]) * 1000.0, 1)
                   if r and r_base and r_base[0] != r[0] else None)
    rrp_chg = _chg_over_days(rrp, t, WINDOW_DAYS)
    tga_chg = _chg_over_days(tga_raw, t, WINDOW_DAYS)
    tga_chg = round(tga_chg / 1000.0, 1) if tga_chg is not None else None
    sp = _at_or_before(spread, t)
    spread_bp = sp[1] if sp and (t - sp[0]).days <= STALE_DAYS else None
    srf30 = [v for d, v in srf if t - timedelta(days=30) <= d <= t]
    v = _at_or_before(vix, t)
    vix_v = v[1] if v and (t - v[0]).days <= STALE_DAYS else None
    rrp_asof = _at_or_before(rrp, t)
    tga_asof = _at_or_before(tga_raw, t)

    return {
        "reserve": {
            "level_t": round(r[1], 3) if r else None,
            "zone": ("充裕" if r and r[1] >= RESERVE_WARN_T
                     else ("预警" if r and r[1] >= RESERVE_TIGHT_T
                           else ("紧张" if r else None))),
            "chg4w_b": reserve_chg,
            "asof": r[0].isoformat() if r else None,
        },
        "rrp_chg4w_b": round(rrp_chg, 1) if rrp_chg is not None else None,
        "tga_chg4w_b": tga_chg,
        "spread_bp": spread_bp,
        "srf_max30d_b": round(max(srf30), 2) if srf30 else None,
        "vix": vix_v,
        "asof": {
            "rrp": rrp_asof[0].isoformat() if rrp_asof else None,
            "tga": tga_asof[0].isoformat() if tga_asof else None,
            "spread": sp[0].isoformat() if sp else None,
            "vix": v[0].isoformat() if v else None,
        },
    }


def _stressed(components: dict[str, Any]) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    spread_bp = components.get("spread_bp")
    if spread_bp is not None and spread_bp > SPREAD_DANGER_BP:
        reasons.append(f"SOFR−EFFR {spread_bp:.1f} bp > {SPREAD_DANGER_BP:.0f} bp")
    vix = components.get("vix")
    if vix is not None and vix >= VIX_STRESS:
        reasons.append(f"VIX {vix:.1f} ≥ {VIX_STRESS:.0f}")
    return bool(reasons), reasons


def _directions(regime: str, stress: bool) -> list[dict[str, Any]]:
    """生效格子的方向建议：压力警报或中性 regime 下一律为空。"""
    if stress or regime not in ACTIVE_CELLS:
        return []
    out: list[dict[str, Any]] = []
    for cell in ACTIVE_CELLS[regime]:
        out.append({
            "asset": cell["asset"],
            "label": cell["label"],
            "direction": cell["direction"],
            "direction_label": "偏多" if cell["direction"] == "long" else "偏空",
            "hint": ASSET_HINT.get(cell["asset"], ""),
            "evidence": cell["evidence"],
        })
    return out


def _tier(regime: str, stress: bool) -> str:
    if stress:
        return "defense"
    if regime == "expand":
        return "standard"
    if regime == "contract":
        return "light"
    return "half"


def compute_regime(payload: dict[str, Any]) -> dict[str, Any]:
    """当前 regime 状态 + 近 10 个交易日转换历史 + 方向建议。"""
    series = payload.get("series", {})
    sofr = {d: v for d, v in to_pairs(series.get("SOFR"))}
    effr = {d: v for d, v in to_pairs(series.get("EFFR"))}
    grid = sorted(set(sofr) & set(effr))
    if not grid:
        return {"available": False, "note": "SOFR/EFFR 缺失，无法评估 regime"}

    day = grid[-1]
    components = _component_values(payload, day)
    stress, stress_reasons = _stressed(components)
    parts = _score_parts(
        reserve_t=components["reserve"]["level_t"],
        reserve_chg4w_b=components["reserve"]["chg4w_b"],
        rrp_chg4w_b=components["rrp_chg4w_b"],
        tga_chg4w_b=components["tga_chg4w_b"],
        spread_bp=components["spread_bp"],
        srf_max30d_b=components["srf_max30d_b"],
    )
    score = sum(parts.values())
    regime = ("expand" if score >= SCORE_EXPAND
              else ("contract" if score <= SCORE_CONTRACT else "neutral"))

    # 近 10 个交易日的 regime 转换（只提示转换，不重复告警）
    history: list[dict[str, Any]] = []
    for d in grid[-10:]:
        c = _component_values(payload, d)
        s_stress, _ = _stressed(c)
        p = _score_parts(
            reserve_t=c["reserve"]["level_t"],
            reserve_chg4w_b=c["reserve"]["chg4w_b"],
            rrp_chg4w_b=c["rrp_chg4w_b"],
            tga_chg4w_b=c["tga_chg4w_b"],
            spread_bp=c["spread_bp"],
            srf_max30d_b=c["srf_max30d_b"],
        )
        s = sum(p.values())
        history.append({
            "date": d.isoformat(),
            "score": s,
            "regime": ("expand" if s >= SCORE_EXPAND
                       else ("contract" if s <= SCORE_CONTRACT else "neutral")),
            "stress": s_stress,
        })
    transitions: list[str] = []
    for prev, cur in zip(history, history[1:], strict=False):
        if prev["regime"] != cur["regime"] or prev["stress"] != cur["stress"]:
            piece = (f"{REGIME_LABEL[prev['regime']]}→{REGIME_LABEL[cur['regime']]}"
                     if prev["regime"] != cur["regime"] else "")
            if prev["stress"] != cur["stress"]:
                piece += ("；压力警报触发" if cur["stress"] else "；压力警报解除")
            transitions.append(f"{cur['date']} {piece}")

    return {
        "available": True,
        "asof": day.isoformat(),
        "score": score,
        "parts": parts,
        "regime": regime,
        "regime_label": REGIME_LABEL[regime],
        "stress": stress,
        "stress_reasons": stress_reasons,
        "components": components,
        "history": history,
        "transitions": transitions,
        "directions": _directions(regime, stress),
        "position_tier": _tier(regime, stress),
        "position_tier_label": TIER_LABEL[_tier(regime, stress)],
        "definitions": {
            "score": f"R1 准备金区间 ±1 · R2 准备金4周变化 ±{RESERVE_CHG_B:.0f}B · "
                     f"R3 ON RRP 4周变化 ±{RRP_CHG_B:.0f}B · R4 TGA 4周变化 "
                     f"±{TGA_CHG_B:.0f}B · R5 SOFR−EFFR ≥{SPREAD_WARN_BP:.0f}bp −1/"
                     f">{SPREAD_DANGER_BP:.0f}bp −2 · R6 30日内SRF ≥{SRF_TRIGGER_B:.0f}B −1",
            "regime": f"总分 ≥ +{SCORE_EXPAND} 扩张 / ≤ {SCORE_CONTRACT} 收缩 / 其余中性",
            "stress": f"SOFR−EFFR > {SPREAD_DANGER_BP:.0f}bp 或 VIX ≥ {VIX_STRESS:.0f}",
            "evidence": "var/backtest/regime_mapping_*_2026-11-26.json；"
                        "未通过回测门禁的格子不输出方向建议",
        },
    }
