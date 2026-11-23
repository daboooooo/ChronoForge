"""多周期共振检测。

依据 architecture.md §4.5 / Phase 2 与 analysis-engine plan §5.5 / Task 19。

多周期共振检查周/日/4H 三个周期的方向一致性：
- **STRONG**（强共振）：输入三周期齐全且方向一致（非 NEUTRAL）；
  若某一周期因 pending 被排除，剩余至少两个周期方向一致也视为 STRONG
- **WEAK**（弱共振）：仅两个周期有数据且一致（第三周期完全缺失），
  或存在 NEUTRAL 方向但无冲突
- **CONFLICT**（冲突）：存在相反方向（LONG 与 SHORT 同时出现）
- **INSUFFICIENT**（数据不足）：输入中不足两个周期有数据，无法判定

``pending_mask`` 降级（§7.4 Look-ahead 防护）：
- 实时模式下，高周期 K 线可能未收盘（pending），使用未收盘 K 线会引入未来数据
- 命中 pending 的周期标记为 ``degraded``，``score_boost`` 折半（最低 0.1）
- 命中 pending 的周期不参与方向一致性判定（避免噪声）
- pending 排除与"周期完全缺失"区分：三周期齐全但 pending 排除一个后
  两周期一致仍为 STRONG（数据本质齐全）；仅两周期有数据则为 WEAK

设计说明：
- ``MultiTimeframeResonance`` 接收 ``MultiTFAnalysisInput`` 而非 ``AnalysisResult``，
  避免 ``signals`` 反向依赖 ``analyzer``，保持依赖方向单向（§6.4）
- ``score_boost`` 范围 [0, 1]：1.0 = 强共振无 pending，0.5 = 强共振但 pending 降级
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING

from ..exceptions import SignalError
from .models import SignalDirection

if TYPE_CHECKING:
    from ..marketdata.models import Timeframe
    from .models import Signal


# ---------------------------------------------------------------------------
# 默认权重（周/日/4H 三周期等权）
# ---------------------------------------------------------------------------
DEFAULT_TF_WEIGHTS: dict[str, float] = {
    "1w": 0.40,  # 周线：长期趋势，权重最高
    "1d": 0.35,  # 日线：中期趋势
    "4h": 0.25,  # 4H：短期趋势
}

# 共振等级 → score_boost 映射
RESONANCE_SCORE_BOOST: dict[str, float] = {
    "strong": 1.0,
    "weak": 0.6,
    "conflict": 0.2,
    "insufficient": 0.3,
}


class ResonanceLevel(str, Enum):
    """共振等级。"""

    STRONG = "strong"  # 强共振：三周期方向一致
    WEAK = "weak"  # 弱共振：两周期一致，一个 NEUTRAL/缺失
    CONFLICT = "conflict"  # 冲突：存在相反方向
    INSUFFICIENT = "insufficient"  # 数据不足


@dataclass(frozen=True)
class MultiTFContext:
    """多周期共振上下文。

    Args:
        pending_mask: ``{Timeframe: bool}``，标记各周期 K 线是否未收盘（pending）。
            ``True`` 表示该周期当前 K 线未收盘，需降级处理。
    """

    pending_mask: dict[Timeframe, bool] = field(default_factory=dict)


@dataclass(frozen=True)
class MultiTFAnalysisInput:
    """单周期分析摘要。

    避免 ``signals`` 反向依赖 ``analyzer.AnalysisResult``（§6.4 依赖方向单向）。
    由 analyzer 层将 ``AnalysisResult`` 转换为本类型后传入 ``MultiTimeframeResonance``。

    Args:
        timeframe: 周期。
        dominant_direction: 该周期主导方向（按信号数量或评分聚合得出）。
        signals: 该周期产出的信号列表（仅用于统计，不直接参与共振判定）。
    """

    timeframe: Timeframe
    dominant_direction: SignalDirection
    signals: tuple[Signal, ...] = ()


@dataclass(frozen=True)
class ResonanceResult:
    """多周期共振结果。

    Args:
        level: 共振等级（STRONG/WEAK/CONFLICT/INSUFFICIENT）。
        weekly_direction: 周线主导方向（``"unknown"`` 表示无数据或 pending 降级）。
        daily_direction: 日线主导方向。
        h4_direction: 4H 主导方向。
        score_boost: 评分加成 [0, 1]，由共振等级与 pending 降级共同决定。
            VegasSignalGenerator 的 resonance 维度可直接使用此值。
        pending_degraded: 是否因 pending 命中而降级。
        degraded_timeframes: 被降级的周期列表（pending 命中的周期）。
    """

    level: ResonanceLevel
    weekly_direction: str
    daily_direction: str
    h4_direction: str
    score_boost: float
    pending_degraded: bool
    degraded_timeframes: tuple[str, ...] = ()


class MultiTimeframeResonance:
    """周/日/4H 多周期共振检测器。

    检查三周期方向一致性，并依据 ``pending_mask`` 对未收盘 K 线降级。

    使用方式：
    1. analyzer 层将各周期 ``AnalysisResult`` 转换为 ``MultiTFAnalysisInput``
    2. 构造 ``MultiTFContext``（含 pending_mask 与 weights）
    3. 调用 ``check`` 获取 ``ResonanceResult``
    4. 将 ``score_boost`` 传入 ``VegasSignalGenerator.generate`` 的 ``resonance_score``
    """

    def check(
        self,
        inputs: dict[Timeframe, MultiTFAnalysisInput],
        ctx: MultiTFContext,
    ) -> ResonanceResult:
        """执行多周期共振检查。

        Args:
            inputs: ``{Timeframe: MultiTFAnalysisInput}``，至少包含周/日/4H 中的
                两个周期。``None`` 或空字典返回 ``INSUFFICIENT``。
            ctx: 共振上下文（pending_mask 与 weights）。

        Returns:
            ``ResonanceResult``：共振等级、各周期方向、score_boost 与降级信息。
        """
        if not inputs:
            return self._build_insufficient(ctx)

        # 识别 pending 周期
        degraded: list[str] = []
        for tf, is_pending in ctx.pending_mask.items():
            if not isinstance(is_pending, bool):
                raise SignalError(
                    f"pending_mask value must be bool, got {type(is_pending).__name__}"
                )
            if is_pending and tf in inputs:
                degraded.append(tf.value)

        pending_degraded = len(degraded) > 0

        # 提取各周期方向（pending 周期不参与一致性判定，标记为 unknown）
        weekly_dir = self._extract_direction(inputs, "1w", degraded)
        daily_dir = self._extract_direction(inputs, "1d", degraded)
        h4_dir = self._extract_direction(inputs, "4h", degraded)

        # 有效方向（非 unknown）
        directions: list[SignalDirection] = []
        for d in (weekly_dir, daily_dir, h4_dir):
            if d != "unknown":
                directions.append(self._parse_direction(d))

        # 输入中实际包含的周期数（区分"pending 排除"与"完全缺失"）
        tf_provided_count = sum(
            1 for tf_value in ("1w", "1d", "4h")
            if self._has_timeframe(inputs, tf_value)
        )

        # 周期数不足（输入中 < 2 个周期）→ INSUFFICIENT
        if tf_provided_count < 2:
            base_boost = RESONANCE_SCORE_BOOST["insufficient"]
            score_boost = (
                max(0.1, base_boost * 0.5) if pending_degraded else base_boost
            )
            return ResonanceResult(
                level=ResonanceLevel.INSUFFICIENT,
                weekly_direction=weekly_dir,
                daily_direction=daily_dir,
                h4_direction=h4_dir,
                score_boost=score_boost,
                pending_degraded=pending_degraded,
                degraded_timeframes=tuple(degraded),
            )

        # 判定共振等级
        long_count = sum(1 for d in directions if d == SignalDirection.LONG)
        short_count = sum(1 for d in directions if d == SignalDirection.SHORT)
        neutral_count = sum(1 for d in directions if d == SignalDirection.NEUTRAL)
        all_same_non_neutral = (
            (long_count == len(directions) and long_count > 0)
            or (short_count == len(directions) and short_count > 0)
        )

        if long_count > 0 and short_count > 0:
            level = ResonanceLevel.CONFLICT
        elif all_same_non_neutral and tf_provided_count == 3:
            # 三周期齐全且方向一致（pending 排除后剩余一致也算）→ STRONG
            level = ResonanceLevel.STRONG
        elif all_same_non_neutral and tf_provided_count < 3:
            # 仅两周期有数据且一致，第三周期完全缺失 → WEAK
            level = ResonanceLevel.WEAK
        elif neutral_count > 0:
            # 存在 NEUTRAL 但无冲突 → WEAK
            level = ResonanceLevel.WEAK
        else:
            # 兜底：方向不足或缺失
            level = ResonanceLevel.WEAK

        # 计算 score_boost
        base_boost = RESONANCE_SCORE_BOOST[level.value]
        # pending 降级：boost 折半（最低 0.1）
        if pending_degraded:
            score_boost = max(0.1, base_boost * 0.5)
        else:
            score_boost = base_boost

        return ResonanceResult(
            level=level,
            weekly_direction=weekly_dir,
            daily_direction=daily_dir,
            h4_direction=h4_dir,
            score_boost=score_boost,
            pending_degraded=pending_degraded,
            degraded_timeframes=tuple(degraded),
        )

    # -------------------------------------------------------------------
    # 内部方法
    # -------------------------------------------------------------------

    @staticmethod
    def _extract_direction(
        inputs: dict[Timeframe, MultiTFAnalysisInput],
        tf_value: str,
        degraded: list[str],
    ) -> str:
        """从 inputs 提取指定周期的主导方向字符串。

        Args:
            inputs: 多周期输入字典。
            tf_value: 周期字符串值（如 ``"1w"``）。
            degraded: 已降级周期列表。

        Returns:
            方向字符串（``"long"``/``"short"``/``"neutral"``/``"unknown"``）。
            周期缺失或被降级时返回 ``"unknown"``。
        """
        from ..marketdata.models import Timeframe

        try:
            tf = Timeframe(tf_value)
        except ValueError:
            return "unknown"

        if tf not in inputs:
            return "unknown"
        if tf.value in degraded:
            return "unknown"
        return inputs[tf].dominant_direction.value

    @staticmethod
    def _has_timeframe(
        inputs: dict[Timeframe, MultiTFAnalysisInput],
        tf_value: str,
    ) -> bool:
        """检查 inputs 是否包含指定周期（不论是否 pending）。"""
        from ..marketdata.models import Timeframe

        try:
            tf = Timeframe(tf_value)
        except ValueError:
            return False
        return tf in inputs

    @staticmethod
    def _parse_direction(s: str) -> SignalDirection:
        """字符串 → SignalDirection 解析（容错）。"""
        try:
            return SignalDirection(s)
        except ValueError:
            return SignalDirection.NEUTRAL

    @staticmethod
    def _build_insufficient(ctx: MultiTFContext) -> ResonanceResult:
        """构造 INSUFFICIENT 结果。"""
        degraded = tuple(
            tf.value for tf, is_pending in ctx.pending_mask.items() if is_pending
        )
        return ResonanceResult(
            level=ResonanceLevel.INSUFFICIENT,
            weekly_direction="unknown",
            daily_direction="unknown",
            h4_direction="unknown",
            score_boost=RESONANCE_SCORE_BOOST["insufficient"],
            pending_degraded=len(degraded) > 0,
            degraded_timeframes=degraded,
        )
