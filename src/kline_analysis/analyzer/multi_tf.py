"""多周期分析编排器。

依据 architecture.md §4.5 / Phase 2。
编排周/日/4H 三周期 pipeline，调用 ``MultiTimeframeResonance`` 计算共振评分，
并用 ``score_boost`` 重新生成主周期（H4）的 Vegas 信号。

设计原则：
- ``AnalysisPipeline`` 保持单周期职责单一，多周期编排由本类承担
- 依赖方向单向：analyzer → signals（``MultiTimeframeResonance`` 接收
  ``MultiTFAnalysisInput`` 而非 ``AnalysisResult``，避免反向依赖）
- 主周期（H4）的 Vegas 信号用 ``score_boost`` 重新生成，其他周期信号不变
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from ..marketdata.models import Timeframe
from ..signals.resonance import (
    MultiTFContext,
    MultiTimeframeResonance,
    ResonanceResult,
)

if TYPE_CHECKING:
    from .pipeline import AnalysisPipeline
    from .result import AnalysisResult


@dataclass(frozen=True)
class MultiTFResult:
    """多周期分析结果。

    Args:
        h4_result: 主周期（4H）分析结果（Vegas 信号已用共振评分重新生成）。
        w1_result: 周线分析结果。
        d1_result: 日线分析结果。
        resonance_result: 多周期共振结果。
    """

    h4_result: AnalysisResult
    w1_result: AnalysisResult
    d1_result: AnalysisResult
    resonance_result: ResonanceResult


class MultiTimeframeAnalyzer:
    """周/日/4H 多周期分析编排器。

    编排流程：
    1. 各周期 pipeline 全量分析 → ``AnalysisResult``
    2. 转换为 ``MultiTFAnalysisInput``（提取各周期主导方向）
    3. 调用 ``MultiTimeframeResonance.check`` 计算共振等级与 ``score_boost``
    4. 用 ``score_boost`` 重新生成主周期（H4）Vegas 信号

    Args:
        pipeline_w1: 周线 pipeline。
        pipeline_d1: 日线 pipeline。
        pipeline_h4: 4H pipeline（主周期，Vegas 信号接收共振评分）。
        resonance: 多周期共振检测器（默认 ``MultiTimeframeResonance``）。
    """

    def __init__(
        self,
        pipeline_w1: AnalysisPipeline,
        pipeline_d1: AnalysisPipeline,
        pipeline_h4: AnalysisPipeline,
        resonance: MultiTimeframeResonance | None = None,
    ) -> None:
        self._pipeline_w1 = pipeline_w1
        self._pipeline_d1 = pipeline_d1
        self._pipeline_h4 = pipeline_h4
        self._resonance = resonance or MultiTimeframeResonance()

    def run(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> MultiTFResult:
        """执行三周期分析并计算共振。

        Args:
            symbol: 标的符号。
            start: 起始时间（UTC，含）。
            end: 结束时间（UTC，不含）。

        Returns:
            ``MultiTFResult``：含三周期结果与共振信息。
        """
        # 1. 各周期全量分析
        result_w1 = self._pipeline_w1.run(symbol, Timeframe.W1, start, end)
        result_d1 = self._pipeline_d1.run(symbol, Timeframe.D1, start, end)
        result_h4 = self._pipeline_h4.run(symbol, Timeframe.H4, start, end)

        # 2. 转换为 MultiTFAnalysisInput（避免 signals 反向依赖 analyzer）
        inputs = {
            Timeframe.W1: result_w1.to_multi_tf_input(Timeframe.W1),
            Timeframe.D1: result_d1.to_multi_tf_input(Timeframe.D1),
            Timeframe.H4: result_h4.to_multi_tf_input(Timeframe.H4),
        }

        # 3. 计算多周期共振（pending_mask 默认空，历史模式无 pending）
        ctx = MultiTFContext(pending_mask={})
        resonance_result = self._resonance.check(inputs, ctx)

        # 4. 用共振评分重新生成主周期（H4）Vegas 信号
        h4_with_resonance = self._regenerate_with_resonance(
            result_h4, resonance_result.score_boost
        )

        return MultiTFResult(
            h4_result=h4_with_resonance,
            w1_result=result_w1,
            d1_result=result_d1,
            resonance_result=resonance_result,
        )

    def _regenerate_with_resonance(
        self,
        result: AnalysisResult,
        score_boost: float,
    ) -> AnalysisResult:
        """用共振评分重新生成 Vegas 信号。

        重新调用 ``SignalGenerator.generate``，传入 ``resonance_score=score_boost``，
        替换原 result 中的 signals。形态突破信号不受影响（不依赖 resonance_score），
        Vegas A/B/C 信号的 resonance 维度（权重 20%）使用 ``score_boost``。

        Args:
            result: 原 AnalysisResult。
            score_boost: 多周期共振评分加成 [0, 1]。

        Returns:
            新的 ``AnalysisResult``（signals 已更新）。
        """
        from ..exceptions import AnalyzerError
        from .result import AnalysisResult

        # 从 pipeline_h4 获取 signal_generator 重新生成信号
        # pipeline_h4 内部的 signal_generator 已配置全部依赖
        if result.indicators is None:
            raise AnalyzerError("cannot regenerate signals: indicators is None")
        new_signals = self._pipeline_h4._signal_generator.generate(
            result.patterns,
            result.indicators,
            result.bars,
            self._pipeline_h4._market_profile,
            resonance_score=score_boost,
        )

        # 返回新的 AnalysisResult（frozen，需重建）
        return AnalysisResult(
            bars=result.bars,
            indicators=result.indicators,
            reversal_points=result.reversal_points,
            segments=result.segments,
            envelopes=result.envelopes,
            patterns=result.patterns,
            signals=new_signals,
        )
