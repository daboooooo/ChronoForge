"""V3 基准测试数据生成器。

从 BTC 1H K 线数据生成完整链路的 golden data (test vectors)，
供后续优化时做可复现性验证。

生成内容：
  - 反转点 (ZigZagScanner output for orders 5, 9, 13)
  - 包络线 (EnvelopeFitter output, 5 种参数组合 × 3 orders)
  - 价格段 (SegmentBuilder output for orders 5, 9, 13)
  - 趋势线 (TrendLineBuilder output for orders 5, 9, 13)
  - 形态 (ZigZagDispatcher 全链路 output: 识别器 + 去重后结果)
  - 输入数据哈希 (用于检测输入数据是否被修改)

输出目录：tests/fixtures/kline/

用法：
  python3 tools/kline/generate_benchmark.py
  python3 tools/kline/generate_benchmark.py --tail 10000
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / "src"))

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.envelope import EnvelopeFitter
from kline_analysis.structure.segment import SegmentBuilder
from kline_analysis.structure.trend import TrendLineBuilder

DATA_FILE = ROOT / "tests" / "fixtures" / "kline" / "BTC_USDT-1h.feather"
OUTPUT_DIR = ROOT / "tests" / "fixtures" / "kline"

# 测试配置
ORDERS = [5, 9, 13]

# Envelope 参数组合（key → 构造参数）
ENVELOPE_CONFIGS = {
    "default": {},
    "tolerance_zero": {"touch_tolerance": 0.0},
    "tolerance_1pct": {"touch_tolerance": 0.01},
}


def _serialize_point(p) -> dict:
    """序列化 ReversalPoint 为 JSON"""
    return {
        "index": int(p.index),
        "timestamp": float(p.timestamp),
        "pole": float(round(p.pole, 8)),
        "body": float(round(p.body, 8)),
        "pole_type": p.pole_type.value,
        "status": p.status.value,
    }


def _serialize_envelope(e) -> dict:
    """序列化 Envelope 为 JSON（按 index 标识，不含完整 ReversalPoint）"""
    return {
        "start_idx": int(e.start_point.index),
        "end_idx": int(e.end_point.index),
        "k": float(round(e.k, 12)),
        "b": float(round(e.b, 8)),
        "weight": int(e.weight),
        "movable_distance": float(round(e.movable_distance, 8)),
        "pole_type": e.start_point.pole_type.value,
        "touch_indexes": [int(p.index) for p in e.touch_pivots],
        "breakout_idx": (
            int(e.breakout_pivot.index) if e.breakout_pivot is not None else None
        ),
    }


def _serialize_segment(s) -> dict:
    """序列化 Segment 为 JSON。"""
    return {
        "start_idx": int(s.start_point.index),
        "end_idx": int(s.end_point.index),
        "direction": s.direction,
        "k": float(round(s.k, 12)),
        "b": float(round(s.b, 8)),
        "volatility": float(round(s.volatility, 8)),
        "index_span": int(s.index_span),
        "total_volume": float(round(s.total_volume, 8)),
        "average_volume": float(round(s.average_volume, 8)),
    }


def _serialize_trendline(t) -> dict:
    """序列化 TrendLine 为 JSON。"""
    return {
        "start_idx": int(t.start_point.index),
        "end_idx": int(t.end_point.index),
        "direction": t.direction,
        "k": float(round(t.k, 12)),
        "b": float(round(t.b, 8)),
    }


def _round_json(value, ndigits: int = 8):
    """递归 round 浮点数（序列化 extra_data / sub_scores 用）。

    保持 JSON 可序列化：numpy 标量转 Python 标量。
    """
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, float) or isinstance(value, np.floating):
        return float(round(float(value), ndigits))
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, dict):
        return {str(k): _round_json(v, ndigits) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_round_json(v, ndigits) for v in value]
    return value


def _serialize_pattern(p) -> dict:
    """序列化 Pattern 为 JSON。"""
    return {
        "type": p.type,
        "k": float(round(p.k, 12)),
        "b": float(round(p.b, 8)),
        "start_index": int(p.start_index),
        "end_index": int(p.end_index),
        "start_timestamp": float(round(p.start_timestamp, 6)),
        "end_timestamp": float(round(p.end_timestamp, 6)),
        "segments_count": int(p.segments_count),
        "volatility": float(round(p.volatility, 8)),
        "sub_scores": _round_json(p.sub_scores),
        "total_score": float(round(p.total_score, 8)),
        "direction": p.direction.value,
        "order": int(p.order),
        "has_tentative_points": bool(p.has_tentative_points),
        "extra_data": _round_json(p.extra_data),
    }


def _data_hash(bars: BarArray) -> str:
    """计算输入数据的 SHA256 哈希（仅用 OHLCV 数据，不依赖 timestamp 精度）。"""
    opens, highs, lows, closes, volumes, _ = bars.to_struct_arrays()
    raw = np.column_stack([opens, highs, lows, closes, volumes]).tobytes()
    return hashlib.sha256(raw).hexdigest()


def load_and_build_bars(filepath: Path, tail: int | None = None) -> BarArray:
    """加载 feather 文件并构建 BarArray。"""
    df = pd.read_feather(str(filepath))

    # 列名标准化
    col_map = {}
    for col in df.columns:
        low = col.lower()
        if low in ("datetime", "timestamp", "date", "time"):
            col_map[col] = "date"
        elif low in ("open", "high", "low", "close", "volume", "vol"):
            col_map[col] = low if low != "vol" else "volume"
    if col_map:
        df = df.rename(columns=col_map)

    if tail and tail < len(df):
        df = df.tail(tail).copy()

    bars: list[Bar] = []
    for _, row in df.iterrows():
        ts = row["date"].to_pydatetime()
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        bars.append(Bar(
            timestamp=ts,
            open=float(row["open"]),
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            volume=float(row["volume"]),
            symbol="BTC/USDT",
            timeframe=Timeframe.H1,
        ))
    return BarArray.from_bars(bars)


def generate_reversals(bars: BarArray, orders: list[int]) -> dict:
    """生成所有 order 的反转点基准数据。"""
    scanner = ZigZagScanner(is_realtime=False)
    result = {}
    for order in orders:
        points = scanner.scan(bars, order)
        result[str(order)] = {
            "order": order,
            "count": len(points),
            "points": [_serialize_point(p) for p in points],
        }
    return result


def build_indicator_bundle(bars: BarArray):
    """构造 IndicatorBundle（与 pipeline._compute_indicators 同逻辑）。

    供 patterns golden 生成与回归测试共用，保证指标输入一致。
    """
    from kline_analysis.indicators.atr import ATR
    from kline_analysis.indicators.base import IndicatorBundle
    from kline_analysis.indicators.ema import EMA
    from kline_analysis.indicators.vegas import VegasChannel

    atr_result = ATR(period=14).compute(bars)
    vegas_result = VegasChannel().compute(bars)
    return IndicatorBundle(
        atr_14_raw=atr_result.metadata.get("atr_raw", atr_result.values),
        atr_14=atr_result.values,
        ema_144=EMA(period=144).compute(bars).values,
        ema_169=EMA(period=169).compute(bars).values,
        vegas=vegas_result.metadata.get("result"),
    )


def generate_segments(bars: BarArray, orders: list[int]) -> dict:
    """生成所有 order 的价格段基准数据。"""
    scanner = ZigZagScanner(is_realtime=False)
    builder = SegmentBuilder()
    result = {}
    for order in orders:
        points = scanner.scan(bars, order)
        segments = builder.build(points, bars)
        result[str(order)] = {
            "order": order,
            "count": len(segments),
            "segments": [_serialize_segment(s) for s in segments],
        }
    return result


def generate_trendlines(bars: BarArray, orders: list[int]) -> dict:
    """生成所有 order 的趋势线基准数据。"""
    scanner = ZigZagScanner(is_realtime=False)
    builder = TrendLineBuilder()
    result = {}
    for order in orders:
        points = scanner.scan(bars, order)
        lines = builder.build(points, min_points=6)
        result[str(order)] = {
            "order": order,
            "count": len(lines),
            "trendlines": [_serialize_trendline(t) for t in lines],
        }
    return result


def generate_patterns(bars: BarArray, orders: list[int]) -> dict:
    """生成形态识别全链路基准数据（dispatcher + 去重）。

    覆盖 structure（scanner/segment/envelope）→ patterns（全部注册
    识别器 + 去重）完整链路，锁定优化前后行为一致性。
    """
    from kline_analysis.marketdata.market_profile import MarketProfile
    from kline_analysis.marketdata.models import Market
    from kline_analysis.patterns.context import PatternConfig, RecognitionContext
    from kline_analysis.patterns.dispatcher import ZigZagDispatcher
    from kline_analysis.patterns.registry import create_default_registry

    bundle = build_indicator_bundle(bars)
    dispatcher = ZigZagDispatcher(
        ZigZagScanner(is_realtime=False), create_default_registry()
    )
    ctx = RecognitionContext(
        bars=bars,
        reversal_points=[],
        segments=[],
        envelopes=[],
        indicators=bundle,
        config=PatternConfig.historical(),
        market_profile=MarketProfile.for_market(Market.CRYPTO),
        max_index=len(bars) - 1,
    )
    patterns = dispatcher.dispatch(ctx, orders)

    # 按 (order, type, start_index, end_index) 排序保证确定性
    patterns = sorted(
        patterns,
        key=lambda p: (p.order, p.type, p.start_index, p.end_index),
    )
    return {
        "orders": orders,
        "count": len(patterns),
        "type_distribution": {
            t: sum(1 for p in patterns if p.type == t)
            for t in sorted({p.type for p in patterns})
        },
        "patterns": [_serialize_pattern(p) for p in patterns],
    }


def generate_envelopes(
    bars: BarArray, orders: list[int], configs: dict
) -> dict:
    """生成所有 order × config 组合的包络线基准数据。"""
    scanner = ZigZagScanner(is_realtime=False)
    result = {}

    for order in orders:
        points = scanner.scan(bars, order)
        order_key = str(order)

        for config_name, cfg in configs.items():
            fitter = EnvelopeFitter(**cfg)
            envelopes = fitter.fit(points, min_points=3)

            # 分别统计 peak / valley
            peaks = [e for e in envelopes
                     if e.start_point.pole_type in ("HH", "LH")]
            valleys = [e for e in envelopes
                       if e.start_point.pole_type in ("HL", "LL")]

            key = f"order_{order_key}__{config_name}"
            result[key] = {
                "order": order,
                "config": cfg,
                "config_name": config_name,
                "peak_count": len(peaks),
                "valley_count": len(valleys),
                "total_count": len(envelopes),
                "peak_envelopes": [_serialize_envelope(e) for e in peaks],
                "valley_envelopes": [_serialize_envelope(e) for e in valleys],
            }

    return result


def main():
    parser = argparse.ArgumentParser(
        description="生成 V3 基准测试向量 (golden data)")
    parser.add_argument("--tail", type=int, default=5000,
                        help="使用最后 N 根 K 线 (default: 5000)")
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR,
                        help="输出目录 (default: tests/fixtures/kline/)")
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)

    # ── 加载数据 ──
    print(f"[load] {DATA_FILE.name}")
    bars = load_and_build_bars(DATA_FILE, tail=args.tail)
    print(f"  {len(bars)} bars  "
          f"({bars[0].timestamp} → {bars[-1].timestamp})")

    # ── 生成反转点 ──
    print("\n[reversals] scanning ZigZag points...")
    reversals = generate_reversals(bars, ORDERS)
    for o in ORDERS:
        print(f"  order={o}: {reversals[str(o)]['count']} points")

    # ── 生成包络线 ──
    print(f"\n[envelopes] fitting {len(ENVELOPE_CONFIGS)} configs × {len(ORDERS)} orders...")
    envelopes = generate_envelopes(bars, ORDERS, ENVELOPE_CONFIGS)
    for key, info in envelopes.items():
        print(f"  {key}: {info['peak_count']}P/{info['valley_count']}V "
              f"(total={info['total_count']})")

    # ── 生成价格段 ──
    print("\n[segments] building segments...")
    segments = generate_segments(bars, ORDERS)
    for o in ORDERS:
        print(f"  order={o}: {segments[str(o)]['count']} segments")

    # ── 生成趋势线 ──
    print("\n[trendlines] building trend lines...")
    trendlines = generate_trendlines(bars, ORDERS)
    for o in ORDERS:
        print(f"  order={o}: {trendlines[str(o)]['count']} trendlines")

    # ── 生成形态（全链路） ──
    print("\n[patterns] dispatching full pipeline...")
    patterns = generate_patterns(bars, ORDERS)
    print(f"  total={patterns['count']} patterns")
    for t, c in patterns["type_distribution"].items():
        print(f"    {t}: {c}")

    # ── 汇总 ──
    input_hash = _data_hash(bars)
    benchmark = {
        "version": "1.1.0",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source_file": DATA_FILE.name,
        "input_hash": input_hash,
        "bar_count": len(bars),
        "first_bar_ts": bars[0].timestamp.isoformat(),
        "last_bar_ts": bars[-1].timestamp.isoformat(),
        "config_orders": ORDERS,
        "config_envelope": {
            name: cfg for name, cfg in ENVELOPE_CONFIGS.items()
        },
        "reversal_points": reversals,
        "envelopes": envelopes,
        "segments": segments,
        "trendlines": trendlines,
        "patterns": patterns,
    }

    # ── 写入 JSON ──
    ts_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = args.output_dir / f"benchmark_v3_btc_1h_{ts_str}.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(benchmark, f, indent=2, ensure_ascii=False, sort_keys=True)

    print(f"\n[DONE] → {out_path}  ({out_path.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
