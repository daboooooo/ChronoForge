"""patterns 数据模型。

依据 architecture.md §4.4 / §7.4 与 analysis-engine plan §5.4 / Task 10。
- ``Pattern``：ZigZag 形态（含 ``order`` / ``has_tentative_points`` 用于 look-ahead 防护）。
- ``CandlePattern``：K 线蜡烛形态（无 order 概念）。
- ``AggregatedPatterns``：按方向分组 + top_n 聚合结果。
所有模型均为 frozen dataclass，避免下游误改。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class PatternDirection(str, Enum):
    """形态方向归类。"""

    NEUTRAL = "neutral"  # 通道/旗形/楔形/三角形/包络线突破等
    SHORT = "short"  # 头肩顶、双顶、道氏顶部反转
    LONG = "long"  # 头肩底、双底、道氏底部反转


class PatternType(str, Enum):
    """ZigZag 形态类型枚举。

    所有 ZigZag 体系形态的 ``type`` 字符串统一于此定义，
    避免跨识别器硬编码字符串导致的拼写错误风险。

    继承 ``str`` 以保证 ``PatternType.X == "x"`` 与 ``hash`` 一致，
    便于与既有字符串比较 / 字典键混用（``Pattern.type`` 仍为 ``str``）。
    """

    # 头肩（head_shoulder.py）
    HEAD_SHOULDER_TOP = "head_shoulder_top"
    HEAD_SHOULDER_BOTTOM = "head_shoulder_bottom"

    # 双顶/双底（double_top_bottom.py）
    DOUBLE_TOP = "double_top"
    DOUBLE_BOTTOM = "double_bottom"

    # 道氏反转（dow_reversal.py）
    DOW_2B_TOP = "dow_2b_top"
    DOW_2B_BOTTOM = "dow_2b_bottom"
    DOW_123_TOP = "dow_123_top"
    DOW_123_BOTTOM = "dow_123_bottom"

    # 包络线突破（envelope_breakout.py）
    JUST_BROKE_PEAK_ENVELOPE = "just_broke_peak_envelope"
    JUST_BROKE_VALLEY_ENVELOPE = "just_broke_valley_envelope"
    BIG_BROKE_PEAK_ENVELOPE = "big_broke_peak_envelope"
    BIG_BROKE_VALLEY_ENVELOPE = "big_broke_valley_envelope"
    NEAR_PEAK_ENVELOPE = "near_peak_envelope"
    NEAR_VALLEY_ENVELOPE = "near_valley_envelope"

    # 包络线收敛：通道/旗形/楔形/三角形（envelope_convergence.py）
    RISING_CHANNEL = "rising_channel"
    RISING_FLAG = "rising_flag"
    FALLING_CHANNEL = "falling_channel"
    FALLING_FLAG = "falling_flag"
    RISING_WEDGE = "rising_wedge"
    FALLING_WEDGE = "falling_wedge"
    TRIANGLE = "triangle"

    # 包络线发散：扩散（envelope_divergence.py）
    BROADENING_TOP = "broadening_top"
    RISING_BROADENING = "rising_broadening"
    FALLING_BROADENING = "falling_broadening"


@dataclass(frozen=True)
class Pattern:
    """ZigZag 形态识别结果。

    - ``type``：形态类型字符串（如 ``PatternType.HEAD_SHOULDER_TOP.value``）。
    - ``k`` / ``b``：形态主体直线的斜率/截距（如颈线、趋势线），``y = k × index + b``。
    - ``start_index`` / ``end_index``：形态覆盖的 K 线 index 区间。
    - ``segments_count``：构成形态的 Segment 数。
    - ``volatility``：形态内波动率（相对值）。
    - ``sub_scores``：分维度评分（0-1）。
    - ``total_score``：加权综合评分（0-1）。
    - ``extra_data``：形态专属字段（如颈线价位、突破点）。
    - ``direction``：方向归类。
    - ``order``：ZigZag 调度的 order 层级（5/9/13）。
    - ``has_tentative_points``：是否含 ``TENTATIVE`` 反转点（look-ahead 防护）。
    """

    type: str
    k: float
    b: float
    start_index: int
    start_timestamp: float
    end_index: int
    end_timestamp: float
    segments_count: int
    volatility: float
    sub_scores: dict[str, float]
    total_score: float
    extra_data: dict[str, Any] = field(default_factory=dict)
    direction: PatternDirection = PatternDirection.NEUTRAL
    order: int = 0
    has_tentative_points: bool = False


@dataclass(frozen=True)
class CandlePattern:
    """K 线蜡烛形态识别结果。

    基于最近 3 根 K 线（默认去包含处理后）特征组合识别的短期反转形态。
    """

    type: str
    end_index: int
    end_time: float
    direction: PatternDirection
    sub_scores: dict[str, float]
    total_score: float
    extra_data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class AggregatedPatterns:
    """形态聚合结果：按方向分组 + top_n 排序。

    - ``by_direction``：``PatternDirection → list[Pattern]``（每组按 ``total_score`` 降序）。
    - ``top_n``：跨方向取评分最高的 n 个。
    """

    by_direction: dict[PatternDirection, list[Pattern]]
    top_n: list[Pattern]
