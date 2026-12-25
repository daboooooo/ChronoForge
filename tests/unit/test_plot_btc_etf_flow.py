"""plot_btc_etf_flow.load_btc 读取分区时的 interval 过滤测试。"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from chronoforge.models.identity import encode_entity_dir


def _write_btc_partition(
    root: Path, interval: str, rows: list[tuple[str, float]]
) -> None:
    entity = encode_entity_dir("CCXT-BINANCE:BTCUSDT:SPOT")
    out = (
        root / "canonical" / "OHLCV" / f"entity={entity}" / "year=2026"
        / f"part-{interval}.parquet"
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "event_time": [datetime.fromisoformat(ts) for ts, _ in rows],
            "close": [close for _, close in rows],
            "interval": [interval] * len(rows),
        }
    ).to_parquet(out, index=False)


def test_load_btc_filters_1d_interval_and_has_unique_dates(tmp_path: Path) -> None:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
    import plot_btc_etf_flow as plot_mod

    rows_1d = [("2026-12-20 00:00:00", 90000.0), ("2026-12-21 00:00:00", 91000.0)]
    rows_4h = [
        ("2026-12-20 00:00:00", 90001.0),
        ("2026-12-20 04:00:00", 90002.0),
        ("2026-12-21 00:00:00", 91001.0),
    ]
    _write_btc_partition(tmp_path, "1d", rows_1d)
    _write_btc_partition(tmp_path, "4h", rows_4h)

    series = plot_mod.load_btc(tmp_path, datetime(2026, 12, 1))
    assert len(series) == 2
    assert series.index.is_unique
    assert list(series.values) == pytest.approx([90000.0, 91000.0])
