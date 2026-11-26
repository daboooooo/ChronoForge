#!/usr/bin/env python
"""regime→资产方向映射单元回测。

目的：验证主映射规则表中单一格子「regime=X → 资产 Y 偏多/偏空」是否有
历史证据支撑。复用 R1–R6 regime 打分重放（与日报同一数据链路，只读）。

生效门禁（映射规则表 v1）：
- 偏多格：条件样本 mean > 0 且胜率 > 55%
- 偏空格：条件样本 mean < 0 且胜率 > 55%
- 附加检验：条件样本与全网格对照的 Welch 分离 |t| ≥ 2

`--d2y-split` 为 TLT 专用模式（方案 A：收缩期按 Δ2Y 拆避险/紧缩子类型），
该方案已于 2026-11-26 被证伪（var/backtest/tlt_regime_validation_*.json），
保留仅用于复现证伪记录。

用法：
  uv run python scripts/backtest_regime_mapping.py --asset IWM --cell expand --direction long
  uv run python scripts/backtest_regime_mapping.py --asset DXY --cell contract --direction long
  uv run python scripts/backtest_regime_mapping.py --asset TLT --cell contract --direction long \
      --d2y-split --thr 20 --scan 10,15,20,30

输出：stdout 摘要 + var/backtest/regime_mapping_{asset}_{cell}_{date}.json
退出码：0 格子通过门禁 / 1 未通过 / 3 数据或参数错误。
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from bisect import bisect_right
from datetime import date, timedelta
from pathlib import Path

from chronoforge.report.facts import build_payload
from chronoforge.report.metrics import to_pairs

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = PROJECT_ROOT / "var" / "backtest"

# payload series key → 说明
ASSETS = {
    "TLT": "TLT 20Y+ 美债 ETF 收盘价",
    "IWM": "IWM 罗素2000 ETF 收盘价",
    "SPX": "S&P 500 指数收盘价",
    "NDX": "NASDAQ-100 指数收盘价",
    "DXY": "ICE 美元指数收盘价",
    "BTC": "BTCUSDT 日线收盘价（未完成 bar 已被上游丢弃）",
}

# ── regime 打分常量（与 TLT 证伪回测一致，映射规则表 v1） ──
RESERVE_TIGHT_T = 3.0
RESERVE_WARN_T = 3.2
RESERVE_CHG_B = 50.0
RRP_CHG_B = 20.0
TGA_CHG_B = 50.0
SPREAD_WARN_BP = 12.0
SPREAD_DANGER_BP = 17.0
SRF_TRIGGER_B = 1.0
VIX_STRESS = 30.0
SCORE_EXPAND = 2
SCORE_CONTRACT = -2
WINDOW_DAYS = 28

PASS_WIN_RATE = 55.0
PASS_ABS_T = 2.0


def at_or_before(pairs: list[tuple[date, float]], target: date):
    i = bisect_right(pairs, (target, math.inf))
    return pairs[i - 1] if i else None


def chg_over_days(pairs: list[tuple[date, float]], t: date, days: int) -> float | None:
    last = at_or_before(pairs, t)
    if last is None:
        return None
    base = at_or_before(pairs, t - timedelta(days=days))
    if base is None or base[0] == last[0]:
        return None
    return last[1] - base[1]


def regime_score(
    *,
    reserve_t: float | None,
    reserve_chg4w_b: float | None,
    rrp_chg4w_b: float | None,
    tga_chg4w_b: float | None,
    spread_bp: float | None,
    srf_max30d_b: float | None,
) -> tuple[int, dict[str, int]]:
    parts: dict[str, int] = {"R1": 0, "R2": 0, "R3": 0, "R4": 0, "R5": 0, "R6": 0}
    if reserve_t is not None:
        parts["R1"] = 1 if reserve_t >= RESERVE_WARN_T else (
            0 if reserve_t >= RESERVE_TIGHT_T else -1)
    if reserve_chg4w_b is not None:
        parts["R2"] = 1 if reserve_chg4w_b >= RESERVE_CHG_B else (
            -1 if reserve_chg4w_b <= -RESERVE_CHG_B else 0)
    if rrp_chg4w_b is not None:
        parts["R3"] = 1 if rrp_chg4w_b <= -RRP_CHG_B else (
            -1 if rrp_chg4w_b >= RRP_CHG_B else 0)
    if tga_chg4w_b is not None:
        parts["R4"] = 1 if tga_chg4w_b <= -TGA_CHG_B else (
            -1 if tga_chg4w_b >= TGA_CHG_B else 0)
    if spread_bp is not None:
        parts["R5"] = -2 if spread_bp > SPREAD_DANGER_BP else (
            -1 if spread_bp >= SPREAD_WARN_BP else 0)
    if srf_max30d_b is not None and srf_max30d_b >= SRF_TRIGGER_B:
        parts["R6"] = -1
    return sum(parts.values()), parts


def classify_subtype(delta2y_bp: float | None, stressed: bool, thr_bp: float) -> str:
    if stressed:
        return "hazard"
    if delta2y_bp is None:
        return "undetermined"
    if delta2y_bp <= -thr_bp:
        return "hazard"
    if delta2y_bp >= thr_bp:
        return "tighten"
    return "undetermined"


def welch_t(a: list[float], b: list[float]) -> dict[str, float | None]:
    n1, n2 = len(a), len(b)
    if n1 < 2 or n2 < 2:
        return {"t": None, "df": None, "diff": None}
    m1, m2 = statistics.mean(a), statistics.mean(b)
    v1 = statistics.variance(a)
    v2 = statistics.variance(b)
    se1, se2 = v1 / n1, v2 / n2
    denom = math.sqrt(se1 + se2)
    if denom == 0:
        return {"t": None, "df": None, "diff": round(m1 - m2, 4)}
    t_stat = (m1 - m2) / denom
    df = (se1 + se2) ** 2 / (
        se1 ** 2 / (n1 - 1) + se2 ** 2 / (n2 - 1)
    ) if (se1 > 0 or se2 > 0) else None
    return {"t": round(t_stat, 2), "df": round(df, 1) if df else None,
            "diff": round(m1 - m2, 4)}


def group_stats(returns: list[float]) -> dict[str, object]:
    if not returns:
        return {"n": 0}
    return {
        "n": len(returns),
        "mean_pct": round(statistics.mean(returns) * 100, 2),
        "median_pct": round(statistics.median(returns) * 100, 2),
        "win_rate_pct": round(sum(1 for r in returns if r > 0) / len(returns) * 100, 1),
        "std_pct": round(statistics.stdev(returns) * 100, 2) if len(returns) > 1 else None,
    }


def episodes_from(
    samples: list[dict[str, object]],
    key_field: str = "subtype",
) -> tuple[dict[str, list[float]], list[dict[str, object]]]:
    """按连续性切段取段落首日，得到近似不重叠的段落样本。

    同 key 且间隔 ≤ 7 自然日视为同一段落；key 切换即断开。
    """
    out: dict[str, list[float]] = {"condition": [], "rest": []}
    details: list[dict[str, object]] = []
    cur_label: str | None = None
    cur_start: date | None = None
    cur_end: date | None = None
    cur_rets: list[float] = []
    prev_day: date | None = None

    def flush() -> None:
        if cur_label and cur_start and cur_end and cur_rets:
            details.append({
                "group": cur_label,
                "start": cur_start.isoformat(),
                "end": cur_end.isoformat(),
                "days": len(cur_rets),
                "mean_pct": round(statistics.mean(cur_rets) * 100, 2),
            })

    for s in sorted(samples, key=lambda x: str(x["day"])):
        day = date.fromisoformat(str(s["day"]))
        label = str(s[key_field])
        if cur_label != label or (prev_day and (day - prev_day).days > 7):
            flush()
            cur_label, cur_start, cur_rets = label, day, []
        cur_end = day
        cur_rets.append(float(s["fwd_ret"]))
        prev_day = day
    flush()
    for d in details:
        out.setdefault(str(d["group"]), []).append(float(d["mean_pct"]) / 100.0)
    return out, details


def run(payload: dict[str, object], *, asset: str, cell: str, direction: str,
        start: date, horizon: int, min_fwd_days: int, d2y_split: bool,
        thr_bp: float) -> dict[str, object]:
    series = payload.get("series", {})
    if asset not in ASSETS:
        raise RuntimeError(f"未知资产 {asset}，可选：{list(ASSETS)}")

    reserve_w = [(d, v / 1e6) for d, v in to_pairs(series.get("WRESBAL"))]
    rrp = to_pairs(series.get("RRPONTSYD"))
    tga_raw = to_pairs(payload.get("tga", {}).get("daily"))
    sofr = {d: v for d, v in to_pairs(series.get("SOFR"))}
    effr = {d: v for d, v in to_pairs(series.get("EFFR"))}
    spread = [(d, round((sofr[d] - effr[d]) * 100.0, 1))
              for d in sorted(set(sofr) & set(effr))]
    srf = to_pairs(series.get("SRF_USAGE"))
    vix = to_pairs(series.get("VIXCLS"))
    dgs2 = to_pairs(series.get("DGS2"))
    price = to_pairs(series.get(asset))

    if not price:
        raise RuntimeError(f"{asset} 价格序列为空")

    cond_rets: list[float] = []
    rest_rets: list[float] = []
    samples: list[dict[str, object]] = []
    regime_counts = {"expand": 0, "neutral": 0, "contract": 0}
    skipped_no_fwd = 0

    for day, price0 in price:
        if day < start:
            continue
        fwd = at_or_before(price, day + timedelta(days=horizon))
        if fwd is None or (fwd[0] - day).days < min_fwd_days:
            skipped_no_fwd += 1
            continue
        fwd_ret = round((fwd[1] - price0) / price0, 5)

        r = at_or_before(reserve_w, day)
        r_base = at_or_before(reserve_w, day - timedelta(days=WINDOW_DAYS)) if r else None
        reserve_chg = (r[1] - r_base[1]) * 1000.0 if r and r_base and r_base[0] != r[0] else None
        rrp_chg = chg_over_days(rrp, day, WINDOW_DAYS)
        tga_chg = chg_over_days(tga_raw, day, WINDOW_DAYS)
        tga_chg = tga_chg / 1000.0 if tga_chg is not None else None
        sp = at_or_before(spread, day)
        spread_bp = sp[1] if sp and (day - sp[0]).days <= 7 else None
        srf30 = [v for d, v in srf if day - timedelta(days=30) <= d <= day]
        v = at_or_before(vix, day)
        vix_v = v[1] if v and (day - v[0]).days <= 7 else None

        score, parts = regime_score(
            reserve_t=r[1] if r else None,
            reserve_chg4w_b=reserve_chg,
            rrp_chg4w_b=rrp_chg,
            tga_chg4w_b=tga_chg,
            spread_bp=spread_bp,
            srf_max30d_b=max(srf30) if srf30 else None,
        )
        stressed = (spread_bp is not None and spread_bp > SPREAD_DANGER_BP) or (
            vix_v is not None and vix_v >= VIX_STRESS)
        regime_counts["expand" if score >= SCORE_EXPAND else
                      ("contract" if score <= SCORE_CONTRACT else "neutral")] += 1

        in_cell = ((cell == "expand" and score >= SCORE_EXPAND)
                   or (cell == "contract" and score <= SCORE_CONTRACT))
        group = "condition" if in_cell else "rest"
        (cond_rets if in_cell else rest_rets).append(fwd_ret)

        subtype = "na"
        if in_cell and d2y_split:
            d2 = at_or_before(dgs2, day)
            d2_base = at_or_before(dgs2, day - timedelta(days=WINDOW_DAYS)) if d2 else None
            delta2y_bp = (round((d2[1] - d2_base[1]) * 100.0, 1)
                          if d2 and d2_base and d2_base[0] != d2[0] else None)
            subtype = classify_subtype(delta2y_bp, stressed, thr_bp)

        samples.append({
            "day": day.isoformat(),
            "group": group,
            "subtype": subtype,
            "score": score,
            "stress": stressed,
            "fwd_ret": fwd_ret,
        })

    epi, epi_details = episodes_from(samples)
    epi_cond = epi.get("condition", [])
    welch_vs_rest = welch_t(cond_rets, rest_rets)

    cond = group_stats(cond_rets)
    rest = group_stats(rest_rets)
    sign = 1.0 if direction == "long" else -1.0
    gate_dir = bool(cond.get("n") and sign * float(cond["mean_pct"]) > 0
                    and float(cond["win_rate_pct"]) > PASS_WIN_RATE)
    gate_sep = bool(welch_vs_rest["t"] is not None
                    and sign * welch_vs_rest["t"] > 0
                    and abs(float(welch_vs_rest["t"])) >= PASS_ABS_T)

    sub_stats: dict[str, object] = {}
    welch_sub: dict[str, object] | None = None
    if d2y_split:
        sub_stats = {k: group_stats([float(s["fwd_ret"]) for s in samples
                                     if s["group"] == "condition" and s["subtype"] == k])
                     for k in ("hazard", "tighten", "undetermined")}
        sub_epi, sub_epi_details = episodes_from(
            [s for s in samples if s["group"] == "condition"], key_field="subtype")
        welch_sub = welch_t(
            [float(s["fwd_ret"]) for s in samples
             if s["group"] == "condition" and s["subtype"] == "hazard"],
            [float(s["fwd_ret"]) for s in samples
             if s["group"] == "condition" and s["subtype"] == "tighten"])
        epi_details.extend(sub_epi_details)

    return {
        "cell": {"asset": asset, "regime": cell, "direction": direction,
                 "label": ASSETS[asset]},
        "config": {
            "start": start.isoformat(), "horizon_days": horizon,
            "min_fwd_days": min_fwd_days, "window_days": WINDOW_DAYS,
            "d2y_split": d2y_split, "delta2y_thr_bp": thr_bp if d2y_split else None,
            "deadbands": {
                "reserve_chg_b": RESERVE_CHG_B, "rrp_chg_b": RRP_CHG_B,
                "tga_chg_b": TGA_CHG_B, "srf_trigger_b": SRF_TRIGGER_B,
                "spread_warn_bp": SPREAD_WARN_BP, "spread_danger_bp": SPREAD_DANGER_BP,
                "vix_stress": VIX_STRESS,
            },
        },
        "regime_counts": regime_counts,
        "condition_samples": len(cond_rets),
        "skipped_no_fwd": skipped_no_fwd,
        "daily": {
            "condition": cond, "rest": rest,
            "welch_condition_vs_rest": welch_vs_rest,
        },
        "episodes": group_stats(epi_cond),
        "episode_details": epi_details,
        "subtype_stats": sub_stats,
        "welch_subtypes": welch_sub,
        "data_coverage": {
            "grid": f"{asset} 交易日",
            "price_first": price[0][0].isoformat() if price else None,
            "price_last": price[-1][0].isoformat() if price else None,
        },
        "verdict": {"direction_gate": gate_dir, "separation": gate_sep,
                    "overall": gate_dir and gate_sep},
        "samples": samples,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="regime→资产映射格子回测")
    parser.add_argument("--asset", required=True, choices=sorted(ASSETS))
    parser.add_argument("--cell", required=True, choices=["expand", "contract"])
    parser.add_argument("--direction", required=True, choices=["long", "short"],
                        help="映射表声明的方向")
    parser.add_argument("--d2y-split", action="store_true",
                        help="contract 格子内按 Δ2Y 拆子类型（TLT 方案 A，已证伪）")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2018, 1, 1))
    parser.add_argument("--thr", type=float, default=20.0)
    parser.add_argument("--horizon", type=int, default=20)
    parser.add_argument("--scan", type=str, default="")
    args = parser.parse_args(argv)

    print("加载 payload（只读 canonical/derived）……", file=sys.stderr)
    payload = build_payload()

    result = run(payload, asset=args.asset, cell=args.cell, direction=args.direction,
                 start=args.start, horizon=args.horizon, min_fwd_days=14,
                 d2y_split=args.d2y_split, thr_bp=args.thr)
    result.pop("samples", None)

    if args.scan:
        scan_rows = []
        for thr in [float(x) for x in args.scan.split(",") if x.strip()]:
            r = run(payload, asset=args.asset, cell=args.cell,
                    direction=args.direction, start=args.start,
                    horizon=args.horizon, min_fwd_days=14,
                    d2y_split=args.d2y_split, thr_bp=thr)
            scan_rows.append({
                "thr_bp": thr,
                "condition": r["daily"]["condition"],
                "welch_t": r["daily"]["welch_condition_vs_rest"]["t"],
                "verdict": r["verdict"]["overall"],
            })
        result["scan"] = scan_rows

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = (OUTPUT_DIR /
                f"regime_mapping_{args.asset}_{args.cell}_{args.direction}_"
                f"{date.today().isoformat()}.json")
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2),
                        encoding="utf-8")

    daily = result["daily"]
    arrow = "偏多" if args.direction == "long" else "偏空"
    print(f"\n=== {args.asset} · {args.cell} → {arrow}（映射格子回测） ===")
    print(f"样本期 {args.start} 起 · 前瞻 {args.horizon} 自然日 · "
          f"价格覆盖 {result['data_coverage']['price_first']} → "
          f"{result['data_coverage']['price_last']}")
    print(f"regime 天数：{result['regime_counts']}")
    print(f"条件样本 {result['condition_samples']} 天"
          f"（剔除无前瞻 {result['skipped_no_fwd']}）")
    for label, key in (("条件组", "condition"), ("全网格对照", "rest")):
        s = daily[key]
        if s.get("n"):
            print(f"  {label:8s} n={s['n']:5d}  mean={s['mean_pct']:+.2f}%  "
                  f"win={s['win_rate_pct']}%  median={s['median_pct']:+.2f}%")
    w = daily["welch_condition_vs_rest"]
    print(f"  Welch 条件−对照: t={w['t']}, df={w['df']}")
    epi = result["episodes"]
    if epi.get("n"):
        print(f"  段落样本 n={epi['n']}  mean={epi['mean_pct']:+.2f}%  "
              f"win={epi['win_rate_pct']}%")
    if args.d2y_split:
        print(f"  子类型拆分：")
        for k, s in result["subtype_stats"].items():
            if s.get("n"):
                print(f"    {k:12s} n={s['n']:4d}  mean={s['mean_pct']:+.2f}%  "
                      f"win={s['win_rate_pct']}%")
    if args.scan:
        print(f"  阈值敏感性：")
        for row in result["scan"]:
            s = row["condition"]
            print(f"    ±{row['thr_bp']:.0f}bp: n={s.get('n',0)} "
                  f"mean={s.get('mean_pct',0):+.2f}% win={s.get('win_rate_pct',0)}% "
                  f"t={row['welch_t']} PASS={row['verdict']}")
    v = result["verdict"]
    print(f"\n判定：方向门禁={v['direction_gate']}  与对照分离={v['separation']}  "
          f"→  格子 {'通过' if v['overall'] else '未通过'}")
    print(f"JSON: {out_path}")
    return 0 if v["overall"] else 1


if __name__ == "__main__":
    sys.exit(main())
