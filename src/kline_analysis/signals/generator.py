"""信号生成器：面向 Pattern 的信号编排入口。

依据 architecture.md §4.5 / §7.4 与 analysis-engine plan §5.5 / Task 20。

编排流程：
1. **Look-ahead 过滤**：无条件跳过含 ``TENTATIVE`` 反转点的形态（§7.4）
2. **状态过滤**：跳过已处理形态（``TRIGGERED`` / ``FAILED`` / ``EXPIRED``），
   避免增量分析中重复产出信号
3. **突破确认**：调用 ``BreakoutConfirmator`` 执行 4 条件确认（§7.5）
4. **假突破过滤**（Phase 2）：调用 ``FalseBreakoutDetector`` 排除假突破，
   命中时迁移状态至 ``FAILED``
5. **信号构建**：从确认通过的形态构建 ``Signal``，携带确定性 ``signal_id``
   与 ``decision_timestamp`` / ``data_available_until``（look-ahead 审计字段），
   构建后迁移状态至 ``TRIGGERED``
6. **Vegas 信号合并**（Phase 2）：若注入 ``VegasSignalGenerator`` 且指标包含
   Vegas 通道结果，调用其 ``generate`` 产出 A/B/C 信号并合并
7. **信号组合**：``generate_combined`` 按方向分组后调用 ``SignalCombiner``

Phase 1：突破确认 + 组合。
Phase 2：接入假突破过滤、Vegas 信号、多周期共振、形态状态机。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..patterns.models import PatternDirection
from .models import CombinedSignal, ConfirmationResult, Signal, SignalDirection, SignalSource
from .protocols import (
    BreakoutConfirmatorProtocol,
    FalseBreakoutDetectorProtocol,
    PatternStateManagerProtocol,
    SignalCombinerProtocol,
    SignalGeneratorProtocol,
    VegasSignalGeneratorProtocol,
)
from .state import PatternEvent
from .vegas import DEFAULT_NEUTRAL_SCORE

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..patterns.models import Pattern


class SignalGenerator(SignalGeneratorProtocol):
    """面向 Pattern 的信号编排入口：确认 → 组合 → 输出。

    Args:
        confirmator: 突破确认器（收盘价原则、幅度达标、3 日原则、量能配合）。
        combiner: 同方向信号组合器（概率并集模型）。
        false_breakout_detector: 假突破检测器（Phase 2，可选）。
        vegas_generator: Vegas A/B/C 信号生成器（Phase 2，可选）。注入后会在
            ``generate`` 中自动调用，与形态突破信号合并输出。
        state_manager: 形态状态管理器（Phase 2，可选）。注入后会追踪形态生命周期
            （``DETECTED → CONFIRMED → TRIGGERED/FAILED``），跳过已处理形态，
            并在假突破时迁移至 ``FAILED``。未注入时状态追踪关闭（历史回测场景）。

    Note:
        ``has_tentative_points=True`` 的形态在 ``generate`` 中被**无条件过滤**，
        无论实时/历史模式（§7.4 Look-ahead 防护）。TENTATIVE 反转点尚未确认，
        可能随新 K 线变化，包含它会引入 look-ahead bias。
    """

    def __init__(
        self,
        confirmator: BreakoutConfirmatorProtocol,
        combiner: SignalCombinerProtocol,
        false_breakout_detector: FalseBreakoutDetectorProtocol | None = None,
        vegas_generator: VegasSignalGeneratorProtocol | None = None,
        state_manager: PatternStateManagerProtocol | None = None,
    ) -> None:
        self._confirmator = confirmator
        self._combiner = combiner
        self._false_breakout_detector = false_breakout_detector
        self._vegas_generator = vegas_generator
        self._state_manager = state_manager

    def generate(
        self,
        patterns: list[Pattern],
        indicators: IndicatorBundle,
        bars: BarArray,
        profile: MarketProfile,
        *,
        resonance_score: float = DEFAULT_NEUTRAL_SCORE,
    ) -> list[Signal]:
        """从形态列表生成信号。

        编排顺序：
        1. 无条件过滤 ``has_tentative_points=True`` 的形态（§7.4 Look-ahead 防护）
        2. （Phase 2）跳过已处理形态（``TRIGGERED`` / ``FAILED`` / ``EXPIRED``）
        3. 对每个形态执行突破确认，未通过则跳过
        4. （Phase 2）假突破检测，命中则迁移至 ``FAILED`` 并跳过
        5. 构建携带 look-ahead 审计字段的 ``Signal``，迁移至 ``TRIGGERED``
        6. （Phase 2）若注入 Vegas 信号生成器且指标包含 Vegas 通道，
           调用 ``VegasSignalGenerator.generate`` 产出 A/B/C 信号并合并

        Args:
            patterns: 形态列表（来自 ``ZigZagDispatcher``）。
            indicators: 指标包（用于 ATR 归一化等；含 Vegas 通道结果）。
            bars: K 线序列（需包含形态结束后的 K 线）。
            profile: 市场画像（影响量能判断）。
            resonance_score: 多周期共振评分 [0, 1]，默认 0.5 中性。
                由 analyzer 层调用 ``MultiTimeframeResonance.check`` 获取
                ``score_boost`` 后传入，影响 Vegas 信号的 resonance 评分维度。

        Returns:
            ``Signal`` 列表，包含形态突破信号与 Vegas A/B/C 信号（若启用）。
        """
        signals: list[Signal] = []
        for pattern in patterns:
            # 1. Look-ahead 防护：无条件跳过含 TENTATIVE 反转点的形态
            if pattern.has_tentative_points:
                continue

            # 2. （Phase 2）状态过滤：跳过已处理形态避免重复产出信号
            if (
                self._state_manager is not None
                and self._state_manager.is_processed(pattern)
            ):
                continue

            # 3. 突破确认
            result = self._confirmator.confirm(pattern, bars, indicators, profile)
            if not result.confirmed:
                continue

            # 4. （Phase 2）假突破检测：命中时迁移至 FAILED
            if (
                self._false_breakout_detector is not None
                and self._false_breakout_detector.detect(
                    pattern, bars, result
                )
            ):
                if self._state_manager is not None:
                    self._state_manager.transition(pattern, PatternEvent.FAIL)
                continue

            # 5. 构建 Signal 并迁移至 TRIGGERED
            signal = self._build_signal(pattern, bars, result)
            signals.append(signal)
            if self._state_manager is not None:
                # CONFIRM → TRIGGERED（单次 generate 内完成）
                self._state_manager.transition(pattern, PatternEvent.CONFIRM)
                self._state_manager.transition(pattern, PatternEvent.TRIGGER)

        # 6. （Phase 2）Vegas 信号合并
        if self._vegas_generator is not None and indicators.vegas is not None:
            vegas_signals = self._vegas_generator.generate(
                bars,
                indicators.vegas,
                patterns=patterns,
                resonance_score=resonance_score,
            )
            signals.extend(vegas_signals)

        return signals

    def generate_combined(
        self,
        patterns: list[Pattern],
        indicators: IndicatorBundle,
        bars: BarArray,
        profile: MarketProfile,
        *,
        resonance_score: float = DEFAULT_NEUTRAL_SCORE,
    ) -> list[CombinedSignal]:
        """生成信号并按方向组合。

        便捷方法：先调用 ``generate`` 产出 ``list[Signal]``，
        再调用 ``SignalCombiner.combine_by_direction`` 按方向分组组合。

        Args:
            patterns: 形态列表。
            indicators: 指标包。
            bars: K 线序列。
            profile: 市场画像。
            resonance_score: 多周期共振评分 [0, 1]。

        Returns:
            ``CombinedSignal`` 列表，每个方向至多一个。
        """

        signals = self.generate(
            patterns, indicators, bars, profile,
            resonance_score=resonance_score,
        )
        return self._combiner.combine_by_direction(signals)

    # -------------------------------------------------------------------
    # 内部方法
    # -------------------------------------------------------------------

    def _build_signal(
        self,
        pattern: Pattern,
        bars: BarArray,
        result: ConfirmationResult,
    ) -> Signal:
        """从确认通过的形态构建 ``Signal``。

        - ``index``：突破 K 线索引（``pattern.end_index + pattern.order + 1``）
        - ``timestamp``：突破 K 线的 Unix 时间戳
        - ``first_seen_index``：3 日原则确认时刻（``result.confirmation_index``），
          即信号**首次可执行**的 K 线索引。回测应从此索引起算持有期。
        - ``first_seen_timestamp``：``first_seen_index`` 对应的 Unix 时间戳
        - ``direction``：从 ``PatternDirection`` 映射
        - ``entry_price``：突破价位（颈线/突破线/截距）
        - ``score``：``pattern.total_score × 100``（0-1 → 0-100）
        - ``decision_timestamp``：= ``first_seen_timestamp``（真正决策时刻）
        - ``data_available_until``：最后一根 K 线收盘时间（可用数据截止）

        Note:
            调用前应已通过 ``BreakoutConfirmator.confirm`` 且 ``confirmed=True``。
            此时 ``result.confirmation_index`` 必然非 None（3 日原则通过才会
            ``confirmed=True``）。P0-C 确认延迟补偿：形态最后反转点需 ``order``
            根 K 线后才确认，信号只能在确认后下一根 K 线生成。
        """
        breakout_idx = pattern.end_index + pattern.order + 1
        breakout_bar = bars[breakout_idx]

        # first_seen_index：3 日原则确认时刻（信号首次可执行的 K 线索引）
        # confirmed=True 时 confirmation_index 必然非 None
        confirmation_idx = result.confirmation_index
        assert confirmation_idx is not None, (
            "confirmed=True but confirmation_index is None — invariant violated"
        )
        first_seen_bar = bars[confirmation_idx]

        direction = self._map_direction(pattern.direction)
        entry_price = self._extract_entry_price(pattern)
        score = pattern.total_score * 100.0

        # 形态结构推导的止损/目标参考位（分析结论，非交易指令）
        stop_loss_hint = pattern.extra_data.get("stop_loss")
        target_hint = pattern.extra_data.get("target")

        # Look-ahead 防护审计字段（UNIX 秒，与 Signal.timestamp 类型一致）
        # decision_timestamp = first_seen_timestamp（真正可决策的时刻）
        first_seen_timestamp = first_seen_bar.timestamp.timestamp()
        data_available_until = bars[-1].timestamp.timestamp()

        return Signal(
            signal_id="",  # 留空触发确定性自动计算
            index=breakout_idx,
            timestamp=breakout_bar.timestamp.timestamp(),
            direction=direction,
            entry_price=entry_price,
            source=SignalSource.PATTERN_BREAKOUT,
            score=score,
            pattern_type=pattern.type,
            stop_loss_hint=stop_loss_hint,
            target_hint=target_hint,
            decision_timestamp=first_seen_timestamp,
            data_available_until=data_available_until,
            first_seen_index=confirmation_idx,
            first_seen_timestamp=first_seen_timestamp,
        )

    @staticmethod
    def _map_direction(direction: PatternDirection) -> SignalDirection:
        """``PatternDirection`` → ``SignalDirection`` 映射。"""
        if direction == PatternDirection.SHORT:
            return SignalDirection.SHORT
        if direction == PatternDirection.LONG:
            return SignalDirection.LONG
        return SignalDirection.NEUTRAL

    @staticmethod
    def _extract_entry_price(pattern: Pattern) -> float:
        """从形态提取入场价位（突破价位）。

        优先级与 ``BreakoutConfirmator._extract_breakout_level`` 一致：
        ``extra_data['neckline_rate']`` > ``extra_data['breakout_level']`` > ``pattern.b``。
        """
        if "neckline_rate" in pattern.extra_data:
            return float(pattern.extra_data["neckline_rate"])
        if "breakout_level" in pattern.extra_data:
            return float(pattern.extra_data["breakout_level"])
        return float(pattern.b)
