"""ZigZagDispatcher：多层 order 调度、实时过滤、top_n 聚合。

依据 architecture.md §4.4 / §7.4 与 analysis-engine plan §5.4 / Task 15。
- 对 order 5/9/13 三层调度，每层重新扫描反转点并重建结构（Phase 1 接受此开销）。
- 去重后同 ``type``+``end_index`` 仅保留 ``total_score`` 最高者。
- Look-ahead 防护策略（两层）：
  - 识别层：zigzag 识别器在 ``recognize`` 入口过滤 ``TENTATIVE`` 反转点，
    确保形态构造不依赖未确认点；envelope 类识别器过滤 ``TENTATIVE`` envelope 端点，
    但保留含 ``TENTATIVE`` segment 端点的形态并标记 ``has_tentative_points=True``。
  - 信号层：``SignalGenerator`` 过滤 ``has_tentative_points=True`` 的形态（冗余防护，
    对 envelope 类形态有效，对 zigzag 类形态因入口已过滤而不触发）。
- ``top_n`` 按方向分组并返回评分最高的 n 个。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import TYPE_CHECKING

from ..structure.envelope import EnvelopeFitter
from ..structure.protocols import (
    EnvelopeFitterProtocol,
    SegmentBuilderProtocol,
    ZigZagScannerProtocol,
)
from ..structure.segment import SegmentBuilder
from ._common import deduplicate_patterns
from .context import PatternConfig, RecognitionContext
from .models import AggregatedPatterns, Pattern, PatternDirection
from .registry import PatternRegistry

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..structure.models import ReversalPoint

# 默认 order 层级（architecture.md §4.4）
DEFAULT_ORDERS: tuple[int, ...] = (5, 9, 13)


class ZigZagDispatcher:
    """ZigZag 形态调度器。

    对 order 5/9/13 三层调度，去重后保留同 type+end_index 的 total_score 最高者。
    scanner 与 registry 通过构造函数注入，避免全局状态。

    Args:
        scanner: ZigZag 反转点扫描器（realtime 模式由调用方决定）。
        registry: 形态识别器注册表。
        segment_builder: 段构建器（可选，默认创建无状态实例）。
        envelope_fitter: 包络线拟合器（可选，默认创建无状态实例）。
    """

    def __init__(
        self,
        scanner: ZigZagScannerProtocol,
        registry: PatternRegistry,
        segment_builder: SegmentBuilderProtocol | None = None,
        envelope_fitter: EnvelopeFitterProtocol | None = None,
    ) -> None:
        self._scanner = scanner
        self._registry = registry
        # SegmentBuilder / EnvelopeFitter 无状态，允许注入便于测试
        self._segment_builder = segment_builder or SegmentBuilder()
        self._envelope_fitter = envelope_fitter or EnvelopeFitter()

    def dispatch(
        self,
        ctx: RecognitionContext,
        orders: Sequence[int] | None = None,
        *,
        precomputed_order: int | None = None,
    ) -> list[Pattern]:
        """多层 order 调度，返回去重后的形态列表。

        Args:
            ctx: 识别上下文（提供 bars / indicators / config / market_profile）。
                当 ``precomputed_order`` 与当前 order 匹配时，``ctx`` 中的
                ``reversal_points`` / ``segments`` / ``envelopes`` 将被直接复用，
                避免重复扫描（M10 优化）。
            orders: 调度的 order 层级，默认 ``(5, 9, 13)``。
            precomputed_order: 预计算结构所在的 order 层级（通常为 5）。
                当迭代到该 order 时，复用 ``ctx`` 中已计算的结构结果而非重新扫描。
                ``None`` 时每层均重新扫描（向后兼容）。

        Returns:
            去重后的 ``Pattern`` 列表。同 ``type``+``end_index`` 仅保留 ``total_score`` 最高者。
        """
        if orders is None:
            orders = DEFAULT_ORDERS

        all_patterns: list[Pattern] = []
        for order in orders:
            # M10 优化：若 ctx 中已含本 order 的预计算结果，直接复用避免重复扫描
            if precomputed_order is not None and order == precomputed_order:
                points = ctx.reversal_points
                segments = ctx.segments
                envelopes = ctx.envelopes
            else:
                points = self._scanner.scan(ctx.bars, order)
                segments = self._segment_builder.build(points, ctx.bars)
                envelopes = self._envelope_fitter.fit(
                    points,
                    min_points=3,
                )
            if len(points) < 2:
                continue

            # 构建该 order 的子上下文（frozen dataclass 直接构造新实例）
            sub_ctx = RecognitionContext(
                bars=ctx.bars,
                reversal_points=points,
                segments=segments,
                envelopes=envelopes,
                indicators=ctx.indicators,
                config=ctx.config,
                market_profile=ctx.market_profile,
                max_index=ctx.max_index,
            )

            # 运行所有已注册识别器
            for pattern_type in self._registry.list_recognizers():
                recognizer = self._registry.get(pattern_type)
                patterns = recognizer.recognize(sub_ctx)
                # 标记 order（Pattern 为 frozen，用 replace 创建新实例）
                for p in patterns:
                    all_patterns.append(replace(p, order=order))

        return deduplicate_patterns(all_patterns)

    def recognize_with_points(
        self,
        bars: BarArray,
        points: list[ReversalPoint],
        indicators: IndicatorBundle,
        config: PatternConfig,
        market_profile: MarketProfile,
        max_index: int,
    ) -> list[Pattern]:
        """用指定反转点子集构建结构并运行全部识别器（单次，不调度多 order、不去重）。

        供 ``ReplayEngine`` 等场景复用：调用方负责 order 层级调度与去重，
        本方法只负责"给定反转点 → 识别形态"的单步逻辑，与 ``dispatch``
        内层循环共享同一识别路径（统一接口约束）。

        Args:
            bars: K 线序列（完整历史数据，识别器读取量能等）。
            points: 反转点子集（已确认，按 index 升序）。
            indicators: 指标包。
            config: 形态识别配置。
            market_profile: 市场画像。
            max_index: 最新 K 线 index（= ``len(bars)-1``）。

        Returns:
            原始 ``Pattern`` 列表（未标记 order、未去重），调用方按需处理。
            ``len(points) < 2`` 时返回空列表（与 ``dispatch`` 一致）。
        """
        if len(points) < 2:
            return []

        segments = self._segment_builder.build(points, bars)
        envelopes = self._envelope_fitter.fit(
            points,
            min_points=3,
        )
        ctx = RecognitionContext(
            bars=bars,
            reversal_points=points,
            segments=segments,
            envelopes=envelopes,
            indicators=indicators,
            config=config,
            market_profile=market_profile,
            max_index=max_index,
        )
        results: list[Pattern] = []
        for pattern_type in self._registry.list_recognizers():
            recognizer = self._registry.get(pattern_type)
            results.extend(recognizer.recognize(ctx))
        return results

    def filter_realtime(
        self,
        patterns: list[Pattern],
        max_index: int,
        max_distance: int,
    ) -> list[Pattern]:
        """实时过滤：仅保留 ``end_index`` 在 ``max_index - max_distance`` 之后的形态。

        含 ``TENTATIVE`` 点的形态保留（不剔除），由下游 signals 模块根据
        ``has_tentative_points`` 标记决定是否生成信号。

        Args:
            patterns: 待过滤的形态列表。
            max_index: 当前最新 K 线 index。
            max_distance: 最大回看距离（K 线根数）。

        Returns:
            过滤后的形态列表。
        """
        threshold = max_index - max_distance
        return [p for p in patterns if p.end_index >= threshold]

    def top_n(
        self,
        patterns: list[Pattern],
        n: int = 5,
    ) -> AggregatedPatterns:
        """按方向分组 + top_n 聚合。

        - ``by_direction``：每组按 ``total_score`` 降序。
        - ``top_n``：跨方向取评分最高的 n 个。

        Args:
            patterns: 待聚合的形态列表。
            n: top_n 数量，默认 5。

        Returns:
            ``AggregatedPatterns``。
        """
        by_direction: dict[PatternDirection, list[Pattern]] = {
            PatternDirection.LONG: [],
            PatternDirection.SHORT: [],
            PatternDirection.NEUTRAL: [],
        }
        for p in patterns:
            by_direction[p.direction].append(p)

        # 每组按 total_score 降序
        for direction in by_direction:
            by_direction[direction].sort(key=lambda p: p.total_score, reverse=True)

        # 跨方向 top_n
        all_sorted = sorted(patterns, key=lambda p: p.total_score, reverse=True)
        top = all_sorted[:n] if n > 0 else []

        return AggregatedPatterns(by_direction=by_direction, top_n=top)
