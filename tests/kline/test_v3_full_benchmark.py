"""V3 全链路基准测试（快照对比）。

从 golden benchmark JSON 加载预期输出，重新执行 segments / trendlines /
patterns 全链路算法，逐字段验证结果一致性。任何差异都会导致测试失败，
用于捕获重构/优化引入的回归。

测试覆盖：
  - TestSegments: SegmentBuilder 输出的价格段 (orders 5/9/13)
  - TestTrendLines: TrendLineBuilder 输出的趋势线 (orders 5/9/13)
  - TestPatterns: ZigZagDispatcher 全链路形态输出（全部识别器 + 去重）

运行方式：
    python3 -m pytest tests/v3/test_v3_full_benchmark.py -v

更新 golden data：
    python3 tools/kline/generate_benchmark.py --tail 5000
    cp tests/fixtures/kline/benchmark_v3_btc_1h_*.json tests/fixtures/kline/golden_v3_btc_1h.json
"""

from __future__ import annotations

import json
import sys
from datetime import timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / "tools" / "kline"))

from generate_benchmark import (
    generate_patterns,
    generate_segments,
    generate_trendlines,
    load_and_build_bars,
)

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe

# ──────────────────────────────────────────────────────────
# 路径
# ──────────────────────────────────────────────────────────
DATA_FILE = ROOT / "tests" / "fixtures" / "kline" / "BTC_USDT-1h.feather"
GOLDEN_FILE = ROOT / "tests" / "fixtures" / "kline" / "golden_v3_btc_1h.json"


# ──────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def benchmark() -> dict:
    """加载 golden benchmark JSON。"""
    if not GOLDEN_FILE.exists():
        pytest.skip(
            f"Golden data not found at {GOLDEN_FILE}. "
            f"Run `python3 tools/kline/generate_benchmark.py --tail 5000` first."
        )
    with open(GOLDEN_FILE, encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture(scope="module")
def bars(benchmark: dict) -> BarArray:
    """从数据源重建 BarArray（与 golden 生成时相同的尾部截取）。"""
    return load_and_build_bars(DATA_FILE, tail=benchmark["bar_count"])


# ──────────────────────────────────────────────────────────
# 价格段测试
# ──────────────────────────────────────────────────────────

class TestSegments:
    """SegmentBuilder 输出价格段一致性测试。"""

    @pytest.mark.parametrize("order_str", ["5", "9", "13"])
    def test_segment_count(self, benchmark: dict, bars: BarArray, order_str: str):
        """验证价格段数量与 golden data 一致。"""
        expected = benchmark["segments"][order_str]["count"]
        actual = generate_segments(bars, [int(order_str)])
        assert actual[order_str]["count"] == expected, (
            f"order={order_str}: expected {expected} segments, "
            f"got {actual[order_str]['count']}"
        )

    @pytest.mark.parametrize("order_str", ["5", "9", "13"])
    def test_segment_details(self, benchmark: dict, bars: BarArray, order_str: str):
        """逐段验证价格段字段与 golden data 一致。"""
        expected_segs = benchmark["segments"][order_str]["segments"]
        actual = generate_segments(bars, [int(order_str)])
        actual_segs = actual[order_str]["segments"]

        assert len(actual_segs) == len(expected_segs), (
            f"order={order_str}: segment count mismatch "
            f"(expected {len(expected_segs)}, got {len(actual_segs)})"
        )

        mismatches: list[str] = []
        for i, (ae, ee) in enumerate(zip(actual_segs, expected_segs)):
            diffs = []
            if ae["start_idx"] != ee["start_idx"]:
                diffs.append(f"start_idx: {ae['start_idx']} != {ee['start_idx']}")
            if ae["end_idx"] != ee["end_idx"]:
                diffs.append(f"end_idx: {ae['end_idx']} != {ee['end_idx']}")
            if ae["direction"] != ee["direction"]:
                diffs.append(f"direction: {ae['direction']} != {ee['direction']}")
            if abs(ae["k"] - ee["k"]) > 1e-10:
                diffs.append(f"k: {ae['k']} != {ee['k']}")
            if abs(ae["b"] - ee["b"]) > 1e-6:
                diffs.append(f"b: {ae['b']} != {ee['b']}")
            if abs(ae["volatility"] - ee["volatility"]) > 1e-6:
                diffs.append(f"volatility: {ae['volatility']} != {ee['volatility']}")
            if ae["index_span"] != ee["index_span"]:
                diffs.append(f"index_span: {ae['index_span']} != {ee['index_span']}")
            if abs(ae["total_volume"] - ee["total_volume"]) > 1e-4:
                diffs.append(f"total_volume: {ae['total_volume']} != {ee['total_volume']}")
            if diffs:
                mismatches.append(f"  seg[{i}] ({ae['start_idx']}→{ae['end_idx']}): " + "; ".join(diffs))

        assert not mismatches, (
            f"order={order_str}: {len(mismatches)} segments differ:\n"
            + "\n".join(mismatches[:20])
        )


# ──────────────────────────────────────────────────────────
# 趋势线测试
# ──────────────────────────────────────────────────────────

class TestTrendLines:
    """TrendLineBuilder 输出趋势线一致性测试。"""

    @pytest.mark.parametrize("order_str", ["5", "9", "13"])
    def test_trendline_count(self, benchmark: dict, bars: BarArray, order_str: str):
        """验证趋势线数量与 golden data 一致。"""
        expected = benchmark["trendlines"][order_str]["count"]
        actual = generate_trendlines(bars, [int(order_str)])
        assert actual[order_str]["count"] == expected, (
            f"order={order_str}: expected {expected} trendlines, "
            f"got {actual[order_str]['count']}"
        )

    @pytest.mark.parametrize("order_str", ["5", "9", "13"])
    def test_trendline_details(self, benchmark: dict, bars: BarArray, order_str: str):
        """逐线验证趋势线字段与 golden data 一致。"""
        expected_lines = benchmark["trendlines"][order_str]["trendlines"]
        actual = generate_trendlines(bars, [int(order_str)])
        actual_lines = actual[order_str]["trendlines"]

        assert len(actual_lines) == len(expected_lines), (
            f"order={order_str}: trendline count mismatch "
            f"(expected {len(expected_lines)}, got {len(actual_lines)})"
        )

        mismatches: list[str] = []
        for i, (ae, ee) in enumerate(zip(actual_lines, expected_lines)):
            diffs = []
            if ae["start_idx"] != ee["start_idx"]:
                diffs.append(f"start_idx: {ae['start_idx']} != {ee['start_idx']}")
            if ae["end_idx"] != ee["end_idx"]:
                diffs.append(f"end_idx: {ae['end_idx']} != {ee['end_idx']}")
            if ae["direction"] != ee["direction"]:
                diffs.append(f"direction: {ae['direction']} != {ee['direction']}")
            if abs(ae["k"] - ee["k"]) > 1e-10:
                diffs.append(f"k: {ae['k']} != {ee['k']}")
            if abs(ae["b"] - ee["b"]) > 1e-6:
                diffs.append(f"b: {ae['b']} != {ee['b']}")
            if diffs:
                mismatches.append(f"  line[{i}] ({ae['start_idx']}→{ae['end_idx']}): " + "; ".join(diffs))

        assert not mismatches, (
            f"order={order_str}: {len(mismatches)} trendlines differ:\n"
            + "\n".join(mismatches[:20])
        )


# ──────────────────────────────────────────────────────────
# 形态（全链路）测试
# ──────────────────────────────────────────────────────────

class TestPatterns:
    """ZigZagDispatcher 全链路形态输出一致性测试。"""

    def test_pattern_count(self, benchmark: dict, bars: BarArray):
        """验证去重后形态总数与 golden data 一致。"""
        expected = benchmark["patterns"]["count"]
        actual = generate_patterns(bars, benchmark["config_orders"])
        assert actual["count"] == expected, (
            f"expected {expected} patterns, got {actual['count']}"
        )

    def test_pattern_type_distribution(self, benchmark: dict, bars: BarArray):
        """验证各类型形态数量分布与 golden data 一致（快速定位差异类型）。"""
        expected_dist = benchmark["patterns"]["type_distribution"]
        actual = generate_patterns(bars, benchmark["config_orders"])

        all_types = sorted(set(expected_dist) | set(actual["type_distribution"]))
        diffs = [
            f"{t}: expected {expected_dist.get(t, 0)}, got {actual['type_distribution'].get(t, 0)}"
            for t in all_types
            if expected_dist.get(t, 0) != actual["type_distribution"].get(t, 0)
        ]
        assert not diffs, "type distribution mismatches:\n  " + "\n  ".join(diffs)

    def test_pattern_details(self, benchmark: dict, bars: BarArray):
        """逐字段验证全部形态（含 sub_scores / extra_data）。"""
        expected_pats = benchmark["patterns"]["patterns"]
        actual = generate_patterns(bars, benchmark["config_orders"])
        actual_pats = actual["patterns"]

        assert len(actual_pats) == len(expected_pats), (
            f"pattern count mismatch (expected {len(expected_pats)}, "
            f"got {len(actual_pats)})"
        )

        mismatches: list[str] = []
        for i, (ae, ee) in enumerate(zip(actual_pats, expected_pats)):
            diffs = []
            if ae["type"] != ee["type"]:
                diffs.append(f"type: {ae['type']} != {ee['type']}")
            if ae["start_index"] != ee["start_index"]:
                diffs.append(f"start_index: {ae['start_index']} != {ee['start_index']}")
            if ae["end_index"] != ee["end_index"]:
                diffs.append(f"end_index: {ae['end_index']} != {ee['end_index']}")
            if ae["order"] != ee["order"]:
                diffs.append(f"order: {ae['order']} != {ee['order']}")
            if ae["direction"] != ee["direction"]:
                diffs.append(f"direction: {ae['direction']} != {ee['direction']}")
            if ae["segments_count"] != ee["segments_count"]:
                diffs.append(f"segments_count: {ae['segments_count']} != {ee['segments_count']}")
            if ae["has_tentative_points"] != ee["has_tentative_points"]:
                diffs.append("has_tentative_points mismatch")
            if abs(ae["total_score"] - ee["total_score"]) > 1e-6:
                diffs.append(f"total_score: {ae['total_score']} != {ee['total_score']}")
            if abs(ae["k"] - ee["k"]) > 1e-10:
                diffs.append(f"k: {ae['k']} != {ee['k']}")
            if abs(ae["b"] - ee["b"]) > 1e-6:
                diffs.append(f"b: {ae['b']} != {ee['b']}")
            if ae["sub_scores"] != ee["sub_scores"]:
                diffs.append(f"sub_scores: {ae['sub_scores']} != {ee['sub_scores']}")
            if ae["extra_data"] != ee["extra_data"]:
                diffs.append(f"extra_data: {ae['extra_data']} != {ee['extra_data']}")
            if diffs:
                mismatches.append(
                    f"  pat[{i}] {ae['type']} o{ae['order']} "
                    f"[{ae['start_index']}→{ae['end_index']}]: " + "; ".join(diffs)
                )

        assert not mismatches, (
            f"{len(mismatches)} patterns differ from golden data:\n"
            + "\n".join(mismatches[:20])
        )
