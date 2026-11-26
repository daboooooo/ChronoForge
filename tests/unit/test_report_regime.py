"""Regime 收敛层：打分、状态、压力警报与方向建议门禁。"""

from __future__ import annotations

from datetime import date, timedelta

from chronoforge.report.regime import (
    ACTIVE_CELLS,
    compute_regime,
)


def _pairs(dates: list[date], values: list[float]) -> dict[str, list]:
    return {"t": [d.isoformat() for d in dates], "v": list(values)}


def _payload(
    *,
    day: date,
    reserve_t: float = 3.5,
    reserve_chg_t: float = 0.0,
    rrp_start: float = 200.0,
    rrp_end: float = 100.0,
    tga_start_m: float = 800_000.0,
    tga_end_m: float = 700_000.0,
    sofr: float = 5.05,
    effr: float = 5.00,
    srf: float = 0.0,
    vix: float = 15.0,
) -> dict:
    """构造单日评估点 + 前推 40 天历史的合成 payload。

    单位口径与 canonical 一致：WRESBAL/TGA 百万美元，RRP/SRF 十亿美元。
    """
    hist = [day - timedelta(days=n) for n in range(40, -1, -1)]
    n = len(hist)
    return {
        "series": {
            "WRESBAL": _pairs(hist, [ (reserve_t + reserve_chg_t * i / (n - 1)) * 1e6
                                      for i in range(n) ]),
            "RRPONTSYD": _pairs(hist, [rrp_start + (rrp_end - rrp_start) * i / (n - 1)
                                       for i in range(n)]),
            "SOFR": _pairs(hist, [sofr] * n),
            "EFFR": _pairs(hist, [effr] * n),
            "SRF_USAGE": _pairs(hist, [srf] * n),
            "VIXCLS": _pairs(hist, [vix] * n),
        },
        "tga": {"daily": _pairs(hist, [tga_start_m + (tga_end_m - tga_start_m) * i / (n - 1)
                                       for i in range(n)])},
    }


def test_expand_regime_lists_active_long_cells() -> None:
    # R1 充裕 +1 · R3 RRP 下降 +1 · R4 TGA 下降 +1 → 总分 +3 扩张
    out = compute_regime(_payload(day=date(2026, 11, 20)))
    assert out["available"] is True
    assert out["regime"] == "expand"
    assert out["score"] == 3
    assert out["stress"] is False
    assert out["position_tier"] == "standard"
    assets = [d["asset"] for d in out["directions"]]
    assert assets == ["SPX", "NDX", "BTC"]
    assert all(d["direction"] == "long" for d in out["directions"])
    # 方向建议必须携带回测证据
    assert all("win_rate_pct" in d["evidence"] for d in out["directions"])


def test_contract_regime_lists_dxy_only() -> None:
    # R1 紧张 −1 · R2 准备金 4 周降 −1 · R4 TGA 4 周升 −1 · R5 12.5bp −1 → −4 收缩
    out = compute_regime(_payload(
        day=date(2026, 11, 20), reserve_t=2.8, reserve_chg_t=-0.1,
        rrp_start=100.0, rrp_end=100.0,
        tga_start_m=700_000.0, tga_end_m=800_000.0,
        sofr=5.125, effr=5.00))
    assert out["regime"] == "contract"
    assert out["stress"] is False
    assert out["position_tier"] == "light"
    assert [d["asset"] for d in out["directions"]] == ["DXY"]
    assert out["directions"][0]["direction"] == "long"


def test_stress_overrides_directions_and_tier() -> None:
    # 收缩 + SOFR−EFFR 18bp > 17bp → 压力警报：方向建议清空、档位防御
    out = compute_regime(_payload(
        day=date(2026, 11, 20), reserve_t=2.8, reserve_chg_t=-0.1,
        rrp_start=100.0, rrp_end=100.0,
        tga_start_m=700_000.0, tga_end_m=800_000.0,
        sofr=5.18, effr=5.00))
    assert out["regime"] == "contract"
    assert out["stress"] is True
    assert out["stress_reasons"]
    assert out["position_tier"] == "defense"
    assert out["directions"] == []


def test_vix_stress_alone_triggers_defense() -> None:
    out = compute_regime(_payload(day=date(2026, 11, 20), vix=31.0))
    assert out["stress"] is True
    assert out["position_tier"] == "defense"
    assert out["directions"] == []


def test_missing_components_score_zero_and_neutral() -> None:
    payload = {"series": {"SOFR": _pairs([date(2026, 11, 20)], [5.0]),
                          "EFFR": _pairs([date(2026, 11, 20)], [5.0])}}
    out = compute_regime(payload)
    assert out["available"] is True
    assert out["score"] == 0
    assert out["regime"] == "neutral"
    assert out["directions"] == []


def test_no_grid_reports_unavailable() -> None:
    out = compute_regime({"series": {}})
    assert out["available"] is False


def test_regime_transition_detected_in_history() -> None:
    # TGA 持平（R4=0）：前段 spread 5bp → +2 扩张；后段 13bp → +1 中性 → 转换出现
    day = date(2026, 11, 20)
    hist = [day - timedelta(days=n) for n in range(40, -1, -1)]
    payload = _payload(day=day, tga_start_m=750_000.0, tga_end_m=750_000.0)
    switch = day - timedelta(days=5)  # 切换点落在近 10 日 history 窗口内
    payload["series"]["SOFR"] = _pairs(
        hist, [5.13 if d >= switch else 5.05 for d in hist])
    payload["series"]["EFFR"] = _pairs(hist, [5.00] * len(hist))
    out = compute_regime(payload)
    assert out["regime"] == "neutral"
    assert any("扩张→中性" in t for t in out["transitions"])
    assert len(out["history"]) == 10


def test_active_cells_only_contain_backtest_passed() -> None:
    assert set(ACTIVE_CELLS) == {"expand", "contract"}
    assert {c["asset"] for c in ACTIVE_CELLS["expand"]} == {"SPX", "NDX", "BTC"}
    assert {c["asset"] for c in ACTIVE_CELLS["contract"]} == {"DXY"}
