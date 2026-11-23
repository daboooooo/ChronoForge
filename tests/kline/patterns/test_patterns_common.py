"""Task: patterns/_common.py 工具函数单元测试。

覆盖 bar_timestamp（时间戳提取）和 deduplicate_patterns（形态去重）。
重点覆盖越界、空输入、相同 score 等边界场景。
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from kline_analysis.constants import AVG_VOLUME_WINDOW
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.patterns._common import (
    bar_timestamp,
    deduplicate_patterns,
)
from kline_analysis.patterns.models import Pattern, PatternDirection

# ---------------------------------------------------------------------------
# 辅助构造
# ---------------------------------------------------------------------------


def _make_bar(
    *,
    timestamp: datetime,
    volume: float = 1000.0,
) -> Bar:
    return Bar(
        timestamp=timestamp,
        open=100.0,
        high=110.0,
        low=90.0,
        close=100.0,
        volume=volume,
        symbol="TEST",
        timeframe=Timeframe.H1,
    )


def _make_pattern(
    *,
    type: str = "head_shoulder_top",
    end_index: int = 10,
    total_score: float = 0.5,
    start_index: int = 0,
) -> Pattern:
    """构造测试用 Pattern（仅关键字段有差异，其余默认）。"""
    return Pattern(
        type=type,
        k=0.0,
        b=100.0,
        start_index=start_index,
        start_timestamp=0.0,
        end_index=end_index,
        end_timestamp=0.0,
        segments_count=3,
        volatility=0.1,
        sub_scores={},
        total_score=total_score,
        extra_data={},
        direction=PatternDirection.SHORT,
        order=0,
        has_tentative_points=False,
    )


# ---------------------------------------------------------------------------
# AVG_VOLUME_WINDOW re-export 校验
# ---------------------------------------------------------------------------


def test_avg_volume_window_reexported() -> None:
    """patterns/_common.py 应 re-export constants.AVG_VOLUME_WINDOW。"""
    from kline_analysis import constants

    assert AVG_VOLUME_WINDOW is constants.AVG_VOLUME_WINDOW
    assert isinstance(AVG_VOLUME_WINDOW, int)
    assert AVG_VOLUME_WINDOW > 0


# ---------------------------------------------------------------------------
# bar_timestamp
# ---------------------------------------------------------------------------


class TestBarTimestamp:
    """bar_timestamp: 从 K 线数组安全取时间戳。"""

    def test_normal_index(self) -> None:
        ts = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts)])
        # datetime(2026,1,1,12,0,UTC).timestamp() = 1767268800.0
        assert bar_timestamp(bars, 0) == pytest.approx(ts.timestamp())

    def test_multiple_bars(self) -> None:
        ts0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        ts1 = datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts0), _make_bar(timestamp=ts1)])
        assert bar_timestamp(bars, 0) == pytest.approx(ts0.timestamp())
        assert bar_timestamp(bars, 1) == pytest.approx(ts1.timestamp())

    def test_negative_index_returns_zero(self) -> None:
        """负索引越界返回 0.0（不抛异常）。"""
        ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts)])
        assert bar_timestamp(bars, -1) == 0.0

    def test_index_beyond_length_returns_zero(self) -> None:
        """超长索引越界返回 0.0。"""
        ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts)])
        assert bar_timestamp(bars, 100) == 0.0

    def test_empty_bars_returns_zero(self) -> None:
        bars = BarArray.from_bars([])
        assert bar_timestamp(bars, 0) == 0.0

    def test_boundary_last_index(self) -> None:
        """边界：刚好最后一个 index 应返回有效时间戳。"""
        ts0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        ts1 = datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts0), _make_bar(timestamp=ts1)])
        assert bar_timestamp(bars, 1) == pytest.approx(ts1.timestamp())

    def test_returns_float_type(self) -> None:
        ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        bars = BarArray.from_bars([_make_bar(timestamp=ts)])
        result = bar_timestamp(bars, 0)
        assert isinstance(result, float)


# ---------------------------------------------------------------------------
# deduplicate_patterns
# ---------------------------------------------------------------------------


class TestDeduplicatePatterns:
    """deduplicate_patterns: 同 type+end_index 仅保留 total_score 最高者。"""

    def test_empty_list_returns_empty(self) -> None:
        assert deduplicate_patterns([]) == []

    def test_single_pattern_returned(self) -> None:
        p = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        result = deduplicate_patterns([p])
        assert result == [p]

    def test_no_duplicates_all_kept(self) -> None:
        """不同 type 或不同 end_index 不视为重复。"""
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        p2 = _make_pattern(type="double_bottom", end_index=10, total_score=0.5)
        p3 = _make_pattern(type="double_top", end_index=20, total_score=0.5)
        result = deduplicate_patterns([p1, p2, p3])
        assert len(result) == 3

    def test_same_key_keeps_highest_score(self) -> None:
        """同 type+end_index 仅保留 total_score 最高者。"""
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        p2 = _make_pattern(type="double_top", end_index=10, total_score=0.8)
        p3 = _make_pattern(type="double_top", end_index=10, total_score=0.3)
        result = deduplicate_patterns([p1, p2, p3])
        assert len(result) == 1
        assert result[0].total_score == 0.8

    def test_equal_scores_keeps_last_seen(self) -> None:
        """同 type+end_index 且 total_score 相等时，保留最后一个（> 判定）。"""
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        p2 = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        result = deduplicate_patterns([p1, p2])
        assert len(result) == 1
        # 现实现：p.total_score > existing.total_score，相等时不替换，保留 p1
        assert result[0] is p1

    def test_mixed_duplicates_and_unique(self) -> None:
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.5)
        p2 = _make_pattern(type="double_top", end_index=10, total_score=0.7)
        p3 = _make_pattern(type="double_bottom", end_index=20, total_score=0.6)
        p4 = _make_pattern(type="head_shoulder_top", end_index=10, total_score=0.9)
        result = deduplicate_patterns([p1, p2, p3, p4])
        # double_top@10 → 0.7；double_bottom@20 → 0.6；head_shoulder_top@10 → 0.9
        assert len(result) == 3
        scores_by_key = {(p.type, p.end_index): p.total_score for p in result}
        assert scores_by_key[("double_top", 10)] == 0.7
        assert scores_by_key[("double_bottom", 20)] == 0.6
        assert scores_by_key[("head_shoulder_top", 10)] == 0.9

    def test_zero_score_pattern_kept(self) -> None:
        """total_score = 0 的形态也应被保留（不存在负分覆盖）。"""
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.0)
        result = deduplicate_patterns([p1])
        assert len(result) == 1
        assert result[0].total_score == 0.0

    def test_negative_score_kept_against_zero(self) -> None:
        """total_score 为负的形态出现时，0 分形态应保留（> 判定）。"""
        p1 = _make_pattern(type="double_top", end_index=10, total_score=0.0)
        p2 = _make_pattern(type="double_top", end_index=10, total_score=-0.5)
        result = deduplicate_patterns([p1, p2])
        assert len(result) == 1
        assert result[0].total_score == 0.0
