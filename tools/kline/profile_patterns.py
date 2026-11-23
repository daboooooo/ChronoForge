"""按识别器粒度测量形态识别耗时，定位具体瓶颈。

Usage:
    .venv/bin/python benchmark/profile_patterns.py --file tests/fixtures/kline/BTC_USDT-1d.feather
    .venv/bin/python benchmark/profile_patterns.py --file tests/fixtures/kline/BTC_USDT-1h.feather
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from kline_analysis.analyzer.cli import create_default_pipeline
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import RecognitionContext
from kline_analysis.patterns.registry import create_default_registry
from kline_analysis.structure.envelope import DEFAULT_ENVELOPE_WINDOW
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder

FILENAME_RE = re.compile(r"^(?P<symbol>[A-Z]+)_USDT-(?P<tf>[0-9A-Za-z]+)\.feather$")
TF_MAP: dict[str, Timeframe] = {
    "1h": Timeframe.H1,
    "4h": Timeframe.H4,
    "1d": Timeframe.D1,
    "1w": Timeframe.W1,
}


class FeatherDataSource:
    """从本地 feather 文件加载 K 线数据。"""

    def __init__(self, feather_path: Path) -> None:
        self._path = feather_path
        m = FILENAME_RE.match(feather_path.name)
        if m is None:
            raise ValueError(f"文件名不符合规范: {feather_path.name}")
        self._symbol = f"{m.group('symbol')}/USDT"
        self._timeframe = TF_MAP.get(m.group("tf"), Timeframe.H1)

    def fetch_bars(
        self, symbol, timeframe, start, end,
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

    def fetch_corporate_actions(self, symbol, start, end) -> list:
        return []


def profile_patterns(feather_path: Path) -> None:
    """按识别器粒度测量耗时。"""
    ds = FeatherDataSource(feather_path)
    pipeline = create_default_pipeline(ds)

    start = datetime(2000, 1, 1, tzinfo=timezone.utc)
    end = datetime(2100, 1, 1, tzinfo=timezone.utc)

    # 先 run 一次初始化 numba JIT 缓存
    pipeline.run(ds._symbol, ds._timeframe, start, end)

    bars = pipeline._bars
    n = len(bars)
    if n == 0:
        print("No bars loaded")
        return

    config = pipeline._config
    market_profile = pipeline._market_profile
    indicators = pipeline._compute_indicators(bars)

    scanner = ZigZagScanner()
    segment_builder = SegmentBuilder()
    from kline_analysis.structure.envelope import EnvelopeFitter

    envelope_fitter = EnvelopeFitter()
    registry = create_default_registry()

    orders = (5, 9, 13)
    # 每识别器 × 每 order 耗时（3 次取中位数）
    timings: dict[tuple[int, str], float] = {}
    pattern_counts: dict[tuple[int, str], int] = {}

    for order in orders:
        points = scanner.scan(bars, order)
        segments = segment_builder.build(points, bars)
        envelopes = envelope_fitter.fit(
            points, window_size=DEFAULT_ENVELOPE_WINDOW, min_points=3
        )
        if len(points) < 2:
            continue

        sub_ctx = RecognitionContext(
            bars=bars,
            reversal_points=points,
            segments=segments,
            envelopes=envelopes,
            indicators=indicators,
            config=config,
            market_profile=market_profile,
            max_index=n - 1,
        )

        for pattern_type in registry.list_recognizers():
            recognizer = registry.get(pattern_type)
            times = []
            count = 0
            for _ in range(3):
                t0 = time.perf_counter()
                pats = recognizer.recognize(sub_ctx)
                times.append(time.perf_counter() - t0)
                count = len(pats)
            times.sort()
            timings[(order, pattern_type)] = times[len(times) // 2]
            pattern_counts[(order, pattern_type)] = count

    # 汇总：按识别器聚合 3 个 order
    by_recognizer: dict[str, float] = defaultdict(float)
    by_recognizer_count: dict[str, int] = defaultdict(int)
    by_order: dict[int, float] = defaultdict(float)
    for (order, ptype), t in timings.items():
        by_recognizer[ptype] += t
        by_recognizer_count[ptype] += pattern_counts[(order, ptype)]
        by_order[order] += t

    total = sum(by_recognizer.values())

    print(f"\n{'='*70}")
    print(f"File: {feather_path.name}")
    print(f"Bars: {n}  |  Total pattern time: {total*1000:.1f} ms")
    print(f"{'='*70}")

    print(f"\n{'--- By Order ---':^70}")
    for order in orders:
        t = by_order.get(order, 0)
        print(f"  order={order:<3}  {t*1000:>8.1f} ms  ({t/total*100:>5.1f}%)")

    print(f"\n{'--- By Recognizer (sorted by total time) ---':^70}")
    print(f"  {'Recognizer':<28} {'Time(ms)':>10} {'%':>7} {'Count':>7}")
    print(f"  {'-'*28} {'-'*10} {'-'*7} {'-'*7}")
    sorted_recs = sorted(by_recognizer.items(), key=lambda x: x[1], reverse=True)
    for ptype, t in sorted_recs:
        pct = t / total * 100 if total > 0 else 0
        cnt = by_recognizer_count[ptype]
        print(f"  {ptype:<28} {t*1000:>10.1f} {pct:>6.1f}% {cnt:>7}")

    print(f"\n{'--- Top 3 Hotspots (per order) ---':^70}")
    for order in orders:
        order_items = [(pt, t) for (o, pt), t in timings.items() if o == order]
        order_items.sort(key=lambda x: x[1], reverse=True)
        print(f"  order={order}:")
        for pt, t in order_items[:3]:
            print(f"    {pt:<28} {t*1000:>8.1f} ms  ({pattern_counts[(order, pt)]} patterns)")
    print(f"{'='*70}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Profile pattern recognition time per recognizer"
    )
    parser.add_argument(
        "--file",
        required=True,
        help="feather 文件路径",
    )
    args = parser.parse_args()

    feather_path = Path(args.file)
    if not feather_path.is_absolute():
        feather_path = Path(__file__).resolve().parent.parent / feather_path

    if not feather_path.exists():
        print(f"Error: file not found: {feather_path}", file=sys.stderr)
        return 1

    profile_patterns(feather_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
