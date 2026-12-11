"""LocalOHLCVSource.fetch_bars 按 interval 过滤回归（审计 H-3/M-9 根因：
无过滤时 1d 数据集读到混合周期序列——每天 00:00 混入日线 bar）。"""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "kline_analysis_report.py"


def _load():
    name = "kline_report_source_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


kr = _load()


@pytest.fixture()
def hive_glob(tmp_path: Path) -> str:
    """entity=TEST 下并存 interval=1d（20 根日线）与 interval=4h（120 根四小时线）。"""
    base = tmp_path / "canonical" / "OHLCV" / "entity=TEST"
    ingest = pd.Timestamp("2025-01-25")
    daily = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=20, freq="D"),
        "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
        "ingest_timestamp": ingest,
    })
    fourh = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=120, freq="4h"),
        "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
        "ingest_timestamp": ingest,
    })
    (base / "interval=1d").mkdir(parents=True)
    (base / "interval=4h").mkdir(parents=True)
    daily.to_parquet(base / "interval=1d" / "part.parquet")
    fourh.to_parquet(base / "interval=4h" / "part.parquet")
    return (base / "**" / "*.parquet").as_posix()


def test_fetch_bars_filters_by_interval(hive_glob: str) -> None:
    con = duckdb.connect()
    profile = kr.MarketProfile.for_market(kr.Market.CRYPTO)
    src = kr.LocalOHLCVSource(con, hive_glob, "TEST", kr.Timeframe.D1, profile)
    bars = src.fetch_bars(
        "TEST", kr.Timeframe.D1,
        datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 2, 1, tzinfo=UTC),
    )
    ts = [b.timestamp for b in bars]
    assert len(ts) == 20  # 修复前：混合序列 120 根（去重后）
    assert all(t.hour == 0 and t.minute == 0 for t in ts)  # 全部为日线时刻
