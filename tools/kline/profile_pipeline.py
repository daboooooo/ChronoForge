"""测量 AnalysisPipeline 各阶段耗时。

Usage:
    .venv/bin/python benchmark/profile_pipeline.py --file tests/fixtures/kline/BTC_USDT-1h.feather
    .venv/bin/python benchmark/profile_pipeline.py --file tests/fixtures/kline/BTC_USDT-1d.feather
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from kline_analysis.analyzer.cli import create_default_pipeline
from kline_analysis.analyzer.pipeline import DEFAULT_ORDER
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import RecognitionContext
from kline_analysis.structure.envelope import DEFAULT_ENVELOPE_WINDOW

FILENAME_RE = re.compile(r"^(?P<symbol>[A-Z]+)_USDT-(?P<tf>[0-9A-Za-z]+)\.feather$")
TF_MAP: dict[str, Timeframe] = {
    "1h": Timeframe.H1,
    "4h": Timeframe.H4,
    "1d": Timeframe.D1,
    "1w": Timeframe.W1,
}


class FeatherDataSource:
    """从本地 feather 文件加载 K 线数据的 DataSource 实现。"""

    def __init__(self, feather_path: Path) -> None:
        self._path = feather_path
        m = FILENAME_RE.match(feather_path.name)
        if m is None:
            raise ValueError(f"文件名不符合规范: {feather_path.name}")
        self._symbol = f"{m.group('symbol')}/USDT"
        self._timeframe = TF_MAP.get(m.group("tf"), Timeframe.H1)

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        df = pd.read_feather(self._path)
        bars: list[Bar] = []
        for _, row in df.iterrows():
            ts = row["date"].to_pydatetime()
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if ts < start or ts >= end:
                continue
            bars.append(
                Bar(
                    timestamp=ts,
                    open=float(row["open"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    close=float(row["close"]),
                    volume=float(row["volume"]),
                    symbol=symbol,
                    timeframe=timeframe,
                )
            )
        return BarArray.from_bars(bars)

    def list_symbols(self, market: Market) -> list[str]:
        return [self._symbol]

    def fetch_corporate_actions(self, symbol: str, start: datetime, end: datetime) -> list:
        return []


def profile_pipeline(feather_path: Path) -> None:
    """测量各阶段耗时。"""
    ds = FeatherDataSource(feather_path)
    pipeline = create_default_pipeline(ds)

    # 全量加载所有 K 线（时间范围覆盖全部数据）
    start = datetime(2000, 1, 1, tzinfo=timezone.utc)
    end = datetime(2100, 1, 1, tzinfo=timezone.utc)

    # 先 run 一次初始化 numba JIT 缓存
    pipeline.run(ds._symbol, ds._timeframe, start, end)

    # 获取 bars 用于分阶段计时
    bars = pipeline._bars
    n = len(bars)
    if n == 0:
        print("No bars loaded")
        return

    config = pipeline._config
    market_profile = pipeline._market_profile

    # 分阶段计时（3 次取中位数）
    def time_stage(fn, runs=3):
        times = []
        for _ in range(runs):
            t0 = time.perf_counter()
            result = fn()
            times.append(time.perf_counter() - t0)
        times.sort()
        return times[len(times) // 2], result

    # 1. Indicators
    t_ind, indicators = time_stage(lambda: pipeline._compute_indicators(bars))

    # 2. Scanner
    t_scan, points = time_stage(lambda: pipeline._scanner.scan(bars, DEFAULT_ORDER))

    # 3. Segment
    t_seg, segments = time_stage(
        lambda: pipeline._segment_builder.build(points, bars)
    )

    # 4. Envelope
    t_env, envelopes = time_stage(
        lambda: pipeline._envelope_fitter.fit(
            points, window_size=DEFAULT_ENVELOPE_WINDOW, min_points=3
        )
    )

    # 5. Patterns
    def run_patterns():
        ctx = RecognitionContext(
            bars=bars,
            reversal_points=points,
            segments=segments,
            envelopes=envelopes,
            indicators=indicators,
            config=config,
            market_profile=market_profile,
            max_index=n - 1,
        )
        return pipeline._dispatcher.dispatch(ctx, precomputed_order=DEFAULT_ORDER)

    t_pat, patterns = time_stage(run_patterns)

    # 6. Signals
    t_sig, signals = time_stage(
        lambda: pipeline._signal_generator.generate(
            patterns, indicators, bars, market_profile
        )
    )

    # 全量
    t_total, _ = time_stage(
        lambda: pipeline._analyze(bars)
    )

    print(f"\n{'='*60}")
    print(f"File: {feather_path.name}")
    print(f"Bars: {n}  |  Patterns: {len(patterns)}  |  Signals: {len(signals)}")
    print(f"{'='*60}")
    print(f"Total:         {t_total*1000:>8.1f} ms")
    print(f"  Indicators:  {t_ind*1000:>8.1f} ms  ({t_ind/t_total*100:>5.1f}%)")
    print(f"  Scanner:     {t_scan*1000:>8.1f} ms  ({t_scan/t_total*100:>5.1f}%)")
    print(f"  Segment:     {t_seg*1000:>8.1f} ms  ({t_seg/t_total*100:>5.1f}%)")
    print(f"  Envelope:    {t_env*1000:>8.1f} ms  ({t_env/t_total*100:>5.1f}%)")
    print(f"  Patterns:    {t_pat*1000:>8.1f} ms  ({t_pat/t_total*100:>5.1f}%)")
    print(f"  Signals:     {t_sig*1000:>8.1f} ms  ({t_sig/t_total*100:>5.1f}%)")
    print(f"{'='*60}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Profile AnalysisPipeline stage timings"
    )
    parser.add_argument(
        "--file",
        required=True,
        help="feather 文件路径（如 tests/fixtures/kline/BTC_USDT-1h.feather）",
    )
    args = parser.parse_args()

    feather_path = Path(args.file)
    if not feather_path.is_absolute():
        feather_path = Path(__file__).resolve().parent.parent / feather_path

    if not feather_path.exists():
        print(f"Error: file not found: {feather_path}", file=sys.stderr)
        return 1

    profile_pipeline(feather_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
