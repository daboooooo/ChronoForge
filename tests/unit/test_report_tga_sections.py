"""tga_sections.py 单元测试：精简板块的聚合、单位换算与降级（纯函数部分）。"""

from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import polars as pl

from chronoforge.report.tga_sections import (
    FLOWS_CAP,
    TgaFactsError,
    _capability_line,
    _composition_rows,
    _dm_summary,
    _flows_rows,
    _horizon_rows,
    _pressure_block,
    _stale_block,
    _status_block,
)

THROUGH = date(2026, 6, 1)


def _fcst() -> pl.DataFrame:
    rows = []
    # 逐日行（非边界）：供 _flows_rows 取 daily_net
    for i in range(1, 5):
        rows.append({
            "scenario": "base",
            "is_horizon_boundary": False,
            "horizon": i,
            "target_date": THROUGH + timedelta(days=i),
            "predicted_tga": 800_000.0,
            "daily_net": -1_000.0,
        })
    for scenario in ("base", "liquidity_easing", "liquidity_tightening"):
        for horizon in (7, 14, 30):
            rows.append({
                "scenario": scenario,
                "is_horizon_boundary": True,
                "horizon": horizon,
                "target_date": THROUGH + timedelta(days=horizon),
                "predicted_tga": 800_000.0 + horizon * 1_000.0
                + (500_000.0 if scenario == "liquidity_easing" else 0.0),
                "daily_net": -1_000.0,
            })
    return pl.DataFrame(rows)


def _comps() -> pl.DataFrame:
    rows = []
    for i, (category, amount) in enumerate([
        ("DEBT_ISSUANCE", 2_000_000.0),
        ("TAX", -1_500_000.0),
        ("BENEFIT", -800_000.0),
        ("UNCLASSIFIED", -100_000.0),
    ]):
        rows.append({
            "scenario": "base",
            "target_date": THROUGH + timedelta(days=i + 1),
            "predicted": amount,
            "category": category,
            "event_key": "ISSUE:x" if category == "DEBT_ISSUANCE" else None,
            "source_type": "KNOWN_FINAL" if i < 2 else "SEASONAL",
        })
    return pl.DataFrame(rows)


def test_horizon_rows_aggregates_scenarios_in_billions() -> None:
    fcst = _fcst()
    boundary = fcst.filter(
        (pl.col("scenario") == "base") & pl.col("is_horizon_boundary")
    ).sort("horizon")
    rows = _horizon_rows(fcst, boundary)
    assert [r["horizon"] for r in rows] == [7, 14, 30]
    assert rows[0]["values"]["base"] == 807.0  # 800000 + 7000 → 807 B
    assert rows[0]["values"]["liquidity_easing"] == 1307.0
    assert rows[0]["target_date"] == (THROUGH + timedelta(days=7)).isoformat()
    assert rows[0]["scenarios"] == ["base", "liquidity_easing", "liquidity_tightening"]


def test_flows_rows_split_income_outlay_and_events() -> None:
    base_fcst = _fcst().filter(pl.col("scenario") == "base")
    rows = _flows_rows(base_fcst, _comps())
    assert len(rows) == 4
    first = rows[0]
    assert first["income_b"] == 2000.0  # 2,000,000 M → 2000 B
    assert first["outlay_b"] == 0.0
    assert first["events"] == ["ISSUE"]
    assert first["net_b"] == -1.0  # daily_net -1000 M → -1 B


def test_composition_rows_label_and_billion() -> None:
    rows = _composition_rows(_comps())
    by_label = {r["label"]: r for r in rows}
    assert by_label["国债发行"]["inflow_b"] == 2000.0
    assert by_label["税收收入"]["outlay_b"] == -1500.0
    assert by_label["未识别"]["net_b"] == -100.0
    # 按 net 升序：最负的排最前
    assert rows[0]["label"] == "税收收入"


def test_status_block_changes_in_billions() -> None:
    days = [THROUGH - timedelta(days=i) for i in range(40, 0, -1)]
    values = [1_000_000.0 + i * 2_000.0 for i in range(40)]
    bal = pl.DataFrame({"date": days, "closing": values})
    status = _status_block(bal)
    assert status["tga_b"] == 1078.0
    assert status["date"] == (THROUGH - timedelta(days=1)).isoformat()
    assert status["chg_1d_b"] == 2.0
    assert status["chg_7d_b"] == 14.0
    assert status["chg_30d_b"] == 60.0


def test_status_block_uses_calendar_days_not_row_offsets() -> None:
    """回归：旧实现按观测条数回退，在仅工作日的 TGA 上把 7 日算成 11 天。"""
    start = date(2026, 9, 1)
    days = [
        start + timedelta(days=i)
        for i in range(0, 63)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    bal = pl.DataFrame({
        "date": days,
        "closing": [float((d - start).days) * 1_000_000.0 for d in days],
    })
    status = _status_block(bal)
    assert status["date"] == "2026-11-02"  # 周一
    # 7 个自然日前 = 10-26（同为工作日）→ 7 天 × 1e6（M）= 7000 B
    assert status["chg_7d_b"] == 7000.0
    # 30 个自然日前 = 10-03（周六）→ 取 10-02，实际 31 天
    assert status["chg_30d_b"] == 31000.0


def test_stale_block_flags_expired_horizons() -> None:
    latest = {"date": "2026-11-19", "tga_b": 900.0}
    cutoff = {"date": "2026-11-02", "tga_b": 930.0}
    rows = [
        {"horizon": 7, "target_date": "2026-11-13"},
        {"horizon": 14, "target_date": "2026-11-20"},
        {"horizon": 30, "target_date": "2026-12-04"},
    ]
    stale = _stale_block(latest, cutoff, rows, date(2026, 11, 19))
    assert stale["stale_days"] == 17
    assert stale["is_stale"] is True
    assert stale["cutoff_behind_latest_days"] == 17
    assert stale["expired_horizons"] == [7]


def test_pressure_block_maps_fields_to_billions() -> None:
    block = _pressure_block({
        "cash_target": 850_000.0,
        "predicted_tga": 800_000.0,
        "gap": 50_000.0,
        "period_end": THROUGH,
        "publication_time": THROUGH,
    })
    assert block == {
        "cash_target_b": 850.0,
        "predicted_b": 800.0,
        "gap_b": 50.0,
        "period_end": THROUGH.isoformat(),
        "publication_time": THROUGH.isoformat(),
    }
    assert _pressure_block(None) is None


def test_dm_summary_variants() -> None:
    empty = _dm_summary(pl.DataFrame())
    assert "暂缺" in empty
    rows = pl.DataFrame([
        {"benchmark": "naive", "horizon": 7, "mean_loss_diff": 100.0,
         "significant_bonf": True},
        {"benchmark": "naive", "horizon": 14, "mean_loss_diff": -50.0,
         "significant_bonf": False},
    ])
    text = _dm_summary(rows)
    assert "T+7 显著更差" in text and "T+14 差距不显著" in text


def test_capability_line_without_backtest() -> None:
    fake = SimpleNamespace(MODEL_VERSION="tga-forecast-test", eval_metrics=None)
    line = _capability_line(fake, None, pl.DataFrame(), pl.DataFrame())
    assert "尚未运行" in line and "不得宣称优于 Naive" in line


def test_capability_line_with_main_vs_naive_mae() -> None:
    class FakeBacktest:
        MODEL_VERSION = "tga-forecast-test"

        @staticmethod
        def eval_metrics(rows: pl.DataFrame) -> pl.DataFrame:
            return rows.group_by("model_version", "horizon").agg(
                pl.col("abs_error").mean().alias("mae")
            ).sort("model_version", "horizon")

    eval_rows = pl.DataFrame([
        {"model_version": "tga-forecast-test", "horizon": 7, "abs_error": 20_000.0},
        {"model_version": "naive", "horizon": 7, "abs_error": 40_000.0},
    ])
    line = _capability_line(FakeBacktest, {"backtest_run_id": "bt"}, eval_rows,
                            pl.DataFrame())
    assert "T+7 MAE 20.0 B vs Naive 40.0 B" in line
    assert "不可用于交易决策" in line


def test_flows_cap_constant_is_thirty() -> None:
    assert FLOWS_CAP == 30


def test_tga_facts_error_is_runtime_error() -> None:
    assert issubclass(TgaFactsError, RuntimeError)
