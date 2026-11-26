"""market.py 单元测试：利率概率、ETF 资金流统计与空数据降级。"""

from __future__ import annotations

from datetime import date, timedelta

from chronoforge.report.market import (
    build_etf_flow_chart,
    build_rates_chart,
    flow_correlation,
    flow_stats,
    meeting_probabilities,
    policy_moves,
)

REPORT_DAY = date(2026, 6, 1)


def _days(n: int, start: date = date(2025, 1, 1)) -> list[date]:
    return [start + timedelta(days=i) for i in range(n)]


def _block(days: list[date], values: list[float]) -> dict:
    return {"t": [d.isoformat() for d in days], "v": list(values)}


def test_meeting_probabilities_sum_to_one_and_directional() -> None:
    days = _days(41)
    # 前 10 日持平，后 30 日每日 +30bp → 强加息定价信号
    dgs2 = [(d, 4.0 if i < 10 else 4.0 + 0.3 * (i - 9)) for i, d in enumerate(days)]
    probs = meeting_probabilities(dgs2, [])
    assert probs is not None
    assert abs(probs["hold"] + probs["hike"] + probs["cut"] - 1.0) < 1e-6
    assert probs["hike"] == max(probs["hold"], probs["hike"], probs["cut"])
    assert probs["s_mom_bp"] > 0 and probs["signal_bp"] > 0


def test_meeting_probabilities_flat_signal_favors_hold() -> None:
    days = _days(40)
    dgs2 = [(d, 4.0) for d in days]
    probs = meeting_probabilities(dgs2, [])
    assert probs is not None
    assert probs["hold"] == max(probs["hold"], probs["hike"], probs["cut"])


def test_meeting_probabilities_insufficient_sample_returns_none() -> None:
    days = _days(10)
    assert meeting_probabilities([(d, 4.0) for d in days], []) is None


def test_policy_moves_filters_small_noise() -> None:
    days = _days(5)
    effr = [(days[0], 4.0), (days[1], 4.0), (days[2], 4.001),
            (days[3], 4.3), (days[4], 4.0)]
    moves = policy_moves(effr)
    assert [(d, round(bp, 1)) for d, bp in moves] == [
        (days[3], 29.9), (days[4], -30.0)
    ]


def test_build_rates_chart_aligns_and_computes_spread() -> None:
    days = _days(90)
    btc_days = days[:80]  # BTC 序列提前结束
    payload = {
        "series": {
            "DGS2": _block(days, [4.0 + 0.001 * i for i in range(90)]),
            "EFFR": _block(days, [4.25] * 90),
            "BTC": _block(btc_days, [50000.0 + 10 * i for i in range(80)]),
        }
    }
    chart = build_rates_chart(payload, REPORT_DAY)
    assert len(chart["t"]) == 90
    assert len(chart["dgs2"]) == 90
    assert len(chart["btc"]) == 90
    assert chart["btc"][-1] == 50000.0 + 10 * 79  # 末段前值填充
    assert chart["spread"][0] == 4.0 - 4.25
    assert chart["probs"] is not None


def test_build_rates_chart_empty_when_rates_missing() -> None:
    chart = build_rates_chart({"series": {}}, REPORT_DAY)
    assert chart["t"] == [] and chart["probs"] is None


def test_flow_stats_counts_and_cumulative() -> None:
    days = _days(6)
    flow = [
        (days[0], 1e9), (days[1], 2e9), (days[2], -0.5e9),
        (days[3], -0.5e9), (days[4], 3e9), (days[5], 1e9),
    ]
    stats = flow_stats(flow)
    assert stats["cumulative_b"] == 6.0
    assert stats["inflow_pct"] == round(4 / 6 * 100, 1)
    assert stats["max_consecutive_in"] == 2
    assert stats["max_consecutive_out"] == 2
    assert stats["avg_inflow_b"] == round(7e9 / 4 / 1e9, 3)
    assert stats["avg_outflow_b"] == -0.5


def test_flow_correlation_tracks_positive_relationship() -> None:
    days = _days(40)
    # 收益率与流量同向递增 → 正相关
    btc: list[tuple[date, float]] = [(days[0], 100.0)]
    flow: list[tuple[date, float]] = []
    for i in range(1, 40):
        btc.append((days[i], btc[-1][1] * (1.0 + 0.005 + 0.0001 * i)))
    for i, d in enumerate(days[1:]):
        flow.append((d, 1e9 * (1.0 + 0.1 * i)))
    corr = flow_correlation(btc, flow)
    assert corr["corr_all"] is not None and corr["corr_all"] > 0.99
    assert corr["corr_30d"] is not None and corr["corr_30d"] > 0.99


def test_flow_correlation_insufficient_data_returns_none() -> None:
    days = _days(5)
    corr = flow_correlation([(d, 100.0) for d in days], [(d, 1e9) for d in days])
    assert corr == {"corr_30d": None, "corr_all": None}


def test_build_etf_flow_chart_units_and_cumulative() -> None:
    days = _days(30)
    flow_days = days[:20]
    payload = {
        "series": {
            "BTC": _block(days, [60000.0] * 30),
            "ETF_FLOW": _block(flow_days, [1e9 * (1 if i % 2 == 0 else -0.5)
                                           for i in range(20)]),
        }
    }
    chart = build_etf_flow_chart(payload, REPORT_DAY)
    assert len(chart["t"]) == 30
    assert len(chart["flow_t"]) == 20
    assert chart["flow_b"][0] == 1.0 and chart["flow_b"][1] == -0.5
    # 累计单调等于逐日累加
    assert chart["cum_b"][-1] == round(
        sum(1e9 * (1 if i % 2 == 0 else -0.5) for i in range(20)) / 1e9, 3
    )
    assert chart["stats"]["total_days"] == 20


def test_build_etf_flow_chart_empty_when_flow_missing() -> None:
    payload = {"series": {"BTC": _block(_days(30), [1.0] * 30)}}
    chart = build_etf_flow_chart(payload, REPORT_DAY)
    assert chart["t"] == [] and chart["stats"] == {}
