"""PatternConfig 与 RecognitionContext。

依据 architecture.md §4.4 / §7.4 与 analysis-engine plan §5.4 / Task 11。
- ``PatternConfig``：历史模式容忍更长时间跨度，实时模式缩短窗口并启用 ``TENTATIVE`` 防护。
- ``RecognitionContext``：形态识别依赖注入载体，携带一次识别所需的全部只读上下文。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..structure.models import Envelope, ReversalPoint, Segment


@dataclass(frozen=True)
class PatternConfig:
    """形态识别参数。

    历史模式容忍更长时间跨度，实时模式缩短窗口并启用 ``TENTATIVE`` 防护。
    各字段含义参见 chart_patterns_reference.md 各形态的"关键参数"表。
    """

    is_realtime: bool
    # 头肩
    hs_max_time_span: int
    hs_pole_order: int
    hs_shoulder_check_span: int
    is_legacy_neckline: bool
    is_legacy_volume_trend: bool
    # 双顶/底
    dt_max_time_span: int = 500
    dt_check_span: int = 500
    dt_pole_order: int = 2
    # 道氏
    dow_error_rate: float = 0.01
    dow_max_time_span: int = 400
    # 包络收敛
    env_min_overlap_ratio: float = 0.6
    # 包络突破
    eb_approaching_threshold: float = 0.01
    eb_max_break_span: int = 5
    # segment 终点与包络线末端（最后一个拐点）的最大距离（K线根数）。
    # 超过该距离说明包络线早已失效，跳过 near/break 判断（与 v1 过滤行为一致）
    eb_max_distance_from_envelope_end: int = 200
    # 喇叭型
    ed_min_overlap_ratio: float = 0.6
    ed_min_divergence: float = 0.001  # 最小发散斜率差
    # 喇叭顶直扫参数（broadening_top 不再依赖 envelope 对，直接扫描反转点序列）
    bt_min_points: int = 5  # 窗口内最少反转点数
    bt_max_points: int = 20  # 窗口内最多反转点数
    bt_min_peak_expansion: float = 0.03  # 最小峰扩张幅度（末峰/首峰-1）
    bt_min_amplitude: float = 0.05  # 最小整体振幅（峰谷差/中价）
    bt_min_total_score: float = 0.6  # 最小总分门槛

    @classmethod
    def historical(cls) -> PatternConfig:
        """历史模式：长跨度、松 pole_order、v3 改进版颈线/量能。

        v3 改进版颈线（连接两回调极值的真实斜线）与量能趋势（右肩量萎缩）
        已稳定，默认启用。legacy 版本仅作为对比基线保留。
        """
        return cls(
            is_realtime=False,
            hs_max_time_span=500,
            hs_pole_order=2,
            hs_shoulder_check_span=500,
            is_legacy_neckline=False,
            is_legacy_volume_trend=False,
            ed_min_overlap_ratio=0.6,
            ed_min_divergence=0.001,
        )

    @classmethod
    def realtime(cls) -> PatternConfig:
        """实时模式：短窗口、严 pole_order，启用 TENTATIVE 防护。"""
        return cls(
            is_realtime=True,
            hs_max_time_span=200,
            hs_pole_order=3,
            hs_shoulder_check_span=200,
            is_legacy_neckline=False,
            is_legacy_volume_trend=False,
            dt_max_time_span=200,
            dt_check_span=200,
            dow_max_time_span=200,
            ed_min_overlap_ratio=0.6,
            ed_min_divergence=0.001,
        )


@dataclass(frozen=True)
class RecognitionContext:
    """形态识别依赖注入载体。

    携带一次识别所需的全部只读上下文，避免识别器访问全局状态。
    """

    bars: BarArray
    reversal_points: list[ReversalPoint]
    segments: list[Segment]
    envelopes: list[Envelope]
    indicators: IndicatorBundle
    config: PatternConfig
    market_profile: MarketProfile
    max_index: int
