"""export_data 只读加载器：interval 过滤与预测 run 精确取数。"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import polars as pl

from chronoforge.report.facts import load_export_module

# visualization/ 不是包：与生产路径一致，经 facts.load_export_module 按文件加载
ex = load_export_module()


def _write_tga_forecast(root: Path) -> None:
    """按生产布局写 run_date/scenario 分区（run_date 由 hive 目录提供）。"""
    for run_id, run_date, target, value in (
        ("run-a", "2026-11-01", date(2026, 11, 8), 100.0),
        ("run-b", "2026-11-02", date(2026, 11, 9), 200.0),
    ):
        target_dir = (
            root / "derived" / "tga_forecast" / f"run_date={run_date}" / "scenario=base"
        )
        target_dir.mkdir(parents=True)
        pl.DataFrame({
            "run_id": [run_id],
            "scenario": ["base"],
            "target_date": [target],
            "predicted_tga": [value],
            "lower": [value - 10.0],
            "upper": [value + 10.0],
        }).write_parquet(target_dir / "part-0001.parquet")


def test_load_tga_forecast_prefers_requested_run_id(tmp_path) -> None:
    _write_tga_forecast(tmp_path)
    # 缺省：最大 run_date（run-b）
    default = ex.load_tga_forecast(tmp_path)
    assert default["scenarios"]["base"]["v"] == [200.0]
    # 显式 run_id：与 meta 的 latest SUCCESS run 对齐
    picked = ex.load_tga_forecast(tmp_path, run_id="run-a")
    assert picked["scenarios"]["base"]["v"] == [100.0]
    # run_id 在派生层找不到 → 回退到最大 run_date，不返回空图
    fallback = ex.load_tga_forecast(tmp_path, run_id="missing")
    assert fallback["scenarios"]["base"]["v"] == [200.0]


def test_load_ohlcv_filters_interval(tmp_path) -> None:
    entity = "TEST:SYM:SPOT"
    part_dir = tmp_path / "canonical" / "OHLCV" / f"entity={entity}"
    part_dir.mkdir(parents=True)
    pl.DataFrame({
        "event_time": [
            datetime(2026, 1, 1), datetime(2026, 1, 1, 0, 5), datetime(2026, 1, 2),
        ],
        "close": [1.0, 2.0, 3.0],
        "source_timestamp": [
            datetime(2026, 1, 1), datetime(2026, 1, 1, 0, 5), datetime(2026, 1, 2),
        ],
        "interval": ["1d", "1h", "1d"],
    }).write_parquet(part_dir / "part-0001.parquet")

    series = ex.load_ohlcv(tmp_path, entity, datetime(2020, 1, 1))
    # 只保留 1d：日内 1h bar 不得混入日线
    assert series.to_list() == [1.0, 3.0]
