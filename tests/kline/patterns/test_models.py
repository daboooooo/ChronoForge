"""Task 10: patterns/models.py 测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from kline_analysis.patterns.models import (
    AggregatedPatterns,
    CandlePattern,
    Pattern,
    PatternDirection,
    PatternType,
)


def test_pattern_is_frozen() -> None:
    p = Pattern(
        type="head_shoulder_top",
        k=0.01,
        b=100.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=100,
        end_timestamp=100.0,
        segments_count=4,
        volatility=0.05,
        sub_scores={"symmetry": 0.5},
        total_score=0.7,
    )
    assert p.direction == PatternDirection.NEUTRAL
    assert p.order == 0
    assert p.has_tentative_points is False
    assert p.extra_data == {}
    with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
        p.type = "x"  # type: ignore[misc]


def test_pattern_defaults() -> None:
    p = Pattern(
        type="x",
        k=0.0,
        b=0.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=0,
        end_timestamp=0.0,
        segments_count=0,
        volatility=0.0,
        sub_scores={},
        total_score=0.0,
        direction=PatternDirection.SHORT,
        order=9,
        has_tentative_points=True,
        extra_data={"neckline": 99.0},
    )
    assert p.direction == PatternDirection.SHORT
    assert p.order == 9
    assert p.has_tentative_points is True
    assert p.extra_data["neckline"] == 99.0


def test_candle_pattern_is_frozen() -> None:
    c = CandlePattern(
        type="bullish_engulfing",
        end_index=10,
        end_time=100.0,
        direction=PatternDirection.LONG,
        sub_scores={"body_proportion": 0.8},
        total_score=0.75,
    )
    assert c.direction == PatternDirection.LONG
    assert c.extra_data == {}
    with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
        c.type = "x"  # type: ignore[misc]


def test_aggregated_patterns_is_frozen() -> None:
    ap = AggregatedPatterns(by_direction={}, top_n=[])
    assert ap.by_direction == {}
    assert ap.top_n == []
    with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
        ap.top_n = [None]  # type: ignore[assignment]


def test_pattern_direction_enum_values() -> None:
    assert PatternDirection.NEUTRAL.value == "neutral"
    assert PatternDirection.SHORT.value == "short"
    assert PatternDirection.LONG.value == "long"


# ---------------------------------------------------------------------------
# PatternType Enum 测试
# ---------------------------------------------------------------------------


def test_pattern_type_is_str_enum() -> None:
    """PatternType 继承 str，保证与字符串比较 / 字典键混用兼容。"""
    assert PatternType.HEAD_SHOULDER_TOP == "head_shoulder_top"
    assert hash(PatternType.DOUBLE_TOP) == hash("double_top")
    # 可作为字典键且与字符串键等价
    d: dict[str, int] = {PatternType.DOUBLE_TOP.value: 1}
    assert d["double_top"] == 1


def test_pattern_type_values_match_expected_strings() -> None:
    """所有 PatternType 成员的 value 与原始字符串一致。"""
    expected = {
        "head_shoulder_top",
        "head_shoulder_bottom",
        "double_top",
        "double_bottom",
        "dow_2b_top",
        "dow_2b_bottom",
        "dow_123_top",
        "dow_123_bottom",
        "just_broke_peak_envelope",
        "just_broke_valley_envelope",
        "big_broke_peak_envelope",
        "big_broke_valley_envelope",
        "near_peak_envelope",
        "near_valley_envelope",
        "rising_channel",
        "rising_flag",
        "falling_channel",
        "falling_flag",
        "rising_wedge",
        "falling_wedge",
        "triangle",
        "broadening_top",
        "rising_broadening",
        "falling_broadening",
    }
    actual = {member.value for member in PatternType}
    assert actual == expected


def test_pattern_type_no_duplicate_values() -> None:
    """PatternType 不应有重复的 value。"""
    values = [member.value for member in PatternType]
    assert len(values) == len(set(values))


def test_pattern_type_exported_from_patterns_init() -> None:
    """PatternType 应从 patterns 包顶层导出。"""
    from kline_analysis.patterns import PatternType as ExportedPatternType

    assert ExportedPatternType is PatternType
