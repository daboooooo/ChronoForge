"""突破确认与假突破检测。

依据 architecture.md §4.5 / §7.5 与 analysis-engine plan §5.5 / Task 18 / Phase 2。

突破确认（``BreakoutConfirmator``）4 条件模型（依据 chart_patterns_reference.md §7.1）：
1. **收盘价越过**：收盘价（而非盘中价）越过突破线
2. **幅度达标**：突破幅度 ≥ 3%（高波动品种按 ATR 归一化放宽至 5%~8%，低波动收窄至 1%）
3. **3 日原则**：突破后 3 日内价格未重新走回形态内
4. **量能配合**：向上突破需量能支持（≥ 1.5 倍均量）；向下突破不强制

假突破检测（``FalseBreakoutDetector``，Phase 2）：
依据 chart_patterns_reference.md §7.2 假突破识别与 §7.7.3 形态失败应对。
检测 ``BreakoutConfirmator`` 短期确认通过后的"延迟失败"：
- 收盘价未站稳：突破后 ``detection_window`` 内收盘价回到突破线内侧
- 量能快速萎缩：突破后量能低于均量的 ``volume_shrink_ratio``

突破方向：
- ``SHORT`` 形态（头肩顶/双顶/道氏顶）：向下突破颈线/支撑
- ``LONG`` 形态（头肩底/双底/道氏底）：向上突破颈线/阻力
- ``NEUTRAL`` 形态（通道/旗形/楔形）：按 K 线收盘价与突破线的位置自动判定方向

突破价位提取（优先级从高到低）：
1. ``extra_data['neckline_rate']``：颈线价位（头肩/双顶双底）
2. ``extra_data['breakout_level']``：显式突破价位（包络线突破）
3. ``pattern.b``：形态主体直线截距（趋势线）
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..constants import (
    AVG_VOLUME_WINDOW,
    DEFAULT_MAGNITUDE_PCT,
    HIGH_VOLATILITY_ATR_RATIO,
    HIGH_VOLATILITY_MAGNITUDE_PCT,
    LOW_VOLATILITY_ATR_RATIO,
    LOW_VOLATILITY_MAGNITUDE_PCT,
    VERY_HIGH_VOLATILITY_ATR_RATIO,
    VERY_HIGH_VOLATILITY_MAGNITUDE_PCT,
)
from ..patterns.models import PatternDirection
from ..utils import avg_volume
from .models import ConfirmationResult
from .protocols import (
    BreakoutConfirmatorProtocol,
    FalseBreakoutDetectorProtocol,
)

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..patterns.models import Pattern


# ---------------------------------------------------------------------------
# 默认阈值（依据 chart_patterns_reference.md §7.1）
# ---------------------------------------------------------------------------
DEFAULT_HOLD_DAYS = 3  # 3 日原则
DEFAULT_VOLUME_RATIO = 1.5  # 向上突破量能倍数

# 假突破检测默认参数（依据 §7.7.3：三角形突破 3 日内回到形态内即失败；
# 头肩/双顶双底无明确窗口，经验取 5 日覆盖延迟失败场景）
DEFAULT_FALSE_BREAKOUT_WINDOW = 5  # 突破后 N 根 K 线检测窗口
DEFAULT_VOLUME_SHRINK_RATIO = 0.7  # 量能萎缩阈值：突破后量能 / 均量 < 0.7 视为萎缩


class BreakoutConfirmator(BreakoutConfirmatorProtocol):
    """收盘价突破确认器。

    依据 §7.5 收盘价确认哲学，对单个 ``Pattern`` 执行 4 条件确认：
    收盘价越过、幅度达标、3 日原则、量能配合。

    设计说明：
    - 不在确认层过滤 TENTATIVE 形态（由 ``SignalGenerator`` 负责实时模式过滤）
    - 非 adaptive 模式下按 ATR 归一化自动放宽幅度阈值（per-bar 分档）
    - ``adaptive_mode=True`` 时跳过 per-bar 分档，直接使用注入的 ``magnitude_pct``
      （由 ``AdaptiveConfig.to_breakout_params`` 预计算，避免双重自适应冲突）
    - 向下突破不强制量能配合（§7.1：向下突破可无量但放量更可靠）
    - 突破后 K 线不足 3 根时，``three_day_holds`` 保守返回 False

    Warning:
        非 adaptive 模式下 ``hold_days`` 固定为 3（对所有 timeframe 一律 3 根 K 线）；
        adaptive 模式下 ``hold_days`` 按 ``constants.TIMEFRAME_HOLD_DAYS`` 查表
        （如 1d→1, 4h→2, 1h→3）。切换 ``--adaptive`` 后 4h/1d/1w 的 hold_days
        会变化，回测结果不可直接对比。

    Args:
        magnitude_pct: 突破幅度阈值（默认 0.03 = 3%）
        hold_days: 3 日原则的持有天数（默认 3）
        volume_ratio: 向上突破量能倍数阈值（默认 1.5）
        adaptive_mode: 启用 ATR 自适应模式时设为 True，跳过 per-bar ATR 分档
            （ magnitude_pct 已由 AdaptiveConfig 预计算，避免双重覆盖）
    """

    def __init__(
        self,
        magnitude_pct: float = DEFAULT_MAGNITUDE_PCT,
        hold_days: int = DEFAULT_HOLD_DAYS,
        volume_ratio: float = DEFAULT_VOLUME_RATIO,
        *,
        adaptive_mode: bool = False,
    ) -> None:
        self._magnitude_pct = magnitude_pct
        self._hold_days = hold_days
        self._adaptive_mode = adaptive_mode
        self._volume_ratio = volume_ratio

    def confirm(
        self,
        pattern: Pattern,
        bars: BarArray,
        indicators: IndicatorBundle,
        profile: MarketProfile,
    ) -> ConfirmationResult:
        """对单个形态执行突破确认。

        Args:
            pattern: 待确认的形态。
            bars: K 线序列（需包含形态确认后的 K 线，至少 ``hold_days`` 根）。
            indicators: 指标包（用于 ATR 归一化）。
            profile: 市场画像（影响量能判断，如 NOISY 市场量能不可靠）。

        Returns:
            ``ConfirmationResult``：4 条件结果与合成 ``confirmed`` 标志。

        Note:
            突破 K 线起点 = ``end_index + order + 1``（P0-C 确认延迟补偿）。
            形态最后反转点需 ``order`` 根 K 线后才确认，在此之前形态尚未
            可见，检查突破属于 look-ahead。``order=0`` 时退化为 ``end_index + 1``
            （兼容无 order 概念的场景）。
        """
        n = len(bars)
        breakout_level = self._extract_breakout_level(pattern)
        direction = pattern.direction

        # 形态确认后的 K 线范围
        # 严格 look-ahead 防护：突破 K 线必须是形态最后反转点确认后的下一根 K 线，
        # 不得用形态自身的最后一根 K 线作为"突破 K 线"（§7.5）。
        # P0-C 修正：反转点需 order 根 K 线确认，post_start = end_index + order + 1
        end_idx = pattern.end_index
        post_start = end_idx + pattern.order + 1
        if post_start >= n:
            # 无后续 K 线，无法确认（不允许用形态内 K 线充当突破 K 线）
            return ConfirmationResult(
                confirmed=False,
                close_crosses=False,
                magnitude_ok=False,
                three_day_holds=False,
                volume_confirms=False,
                breakout_magnitude_pct=0.0,
                confirmation_index=None,
            )

        # 突破方向：SHORT 向下突破，LONG 向上突破，NEUTRAL 按 K 线位置自动判定
        is_short = direction == PatternDirection.SHORT
        is_long = direction == PatternDirection.LONG
        if not (is_short or is_long):
            # NEUTRAL：按突破后首根 K 线收盘价与突破线的关系判定
            # 必须用 bars[post_start] 而非 bars[-1]（C2 修复：避免方向误判）
            is_short = bars[post_start].close < breakout_level

        # 1. 收盘价越过突破线
        post_close = bars[post_start].close
        # 分母用 abs(breakout_level) 兼容负价格品种（M5 修复）
        denom = abs(breakout_level) if breakout_level != 0 else 0.0
        if is_short:
            close_crosses = post_close < breakout_level
            breakout_magnitude_pct = (
                (breakout_level - post_close) / denom if denom > 0 else 0.0
            )
        else:
            close_crosses = post_close > breakout_level
            breakout_magnitude_pct = (
                (post_close - breakout_level) / denom if denom > 0 else 0.0
            )
        breakout_magnitude_pct = max(0.0, breakout_magnitude_pct)

        # 2. 幅度达标（高波动按 ATR 归一化放宽）
        magnitude_threshold = self._adjusted_magnitude_threshold(
            breakout_level, indicators, post_start
        )
        magnitude_ok = breakout_magnitude_pct >= magnitude_threshold

        # 3. 3 日原则：突破后 hold_days 内未重新走回形态内
        three_day_holds = self._check_holds(
            bars, post_start, breakout_level, is_short
        )

        # 4. 量能配合
        volume_confirms = self._check_volume(
            bars, post_start, is_short, profile
        )

        confirmed = (
            close_crosses
            and magnitude_ok
            and three_day_holds
            and volume_confirms
        )

        # confirmation_index：3 日原则确认时刻（post_start + hold_days - 1）
        # 仅在 three_day_holds=True 时有效（3 日原则检查完成且通过）
        confirmation_index = (
            post_start + self._hold_days - 1 if three_day_holds else None
        )

        return ConfirmationResult(
            confirmed=confirmed,
            close_crosses=close_crosses,
            magnitude_ok=magnitude_ok,
            three_day_holds=three_day_holds,
            volume_confirms=volume_confirms,
            breakout_magnitude_pct=breakout_magnitude_pct,
            confirmation_index=confirmation_index,
        )

    # -------------------------------------------------------------------
    # 内部方法
    # -------------------------------------------------------------------

    @staticmethod
    def _extract_breakout_level(pattern: Pattern) -> float:
        """从形态提取突破价位。

        优先级：``extra_data['neckline_rate']`` >
        ``extra_data['breakout_level']`` > ``pattern.b``。
        """
        if "neckline_rate" in pattern.extra_data:
            return float(pattern.extra_data["neckline_rate"])
        if "breakout_level" in pattern.extra_data:
            return float(pattern.extra_data["breakout_level"])
        return float(pattern.b)

    def _adjusted_magnitude_threshold(
        self,
        breakout_level: float,
        indicators: IndicatorBundle,
        idx: int,
    ) -> float:
        """按 ATR 归一化调整突破幅度阈值（§7.1 分档）。

        - ``adaptive_mode=True``：直接返回注入的 ``magnitude_pct``（已由
          ``AdaptiveConfig`` 预计算，跳过 per-bar 分档避免双重覆盖）
        - ATR / 价格 > 5%：极高波动（加密货币），阈值 = 8%
        - ATR / 价格 > 3%：高波动，阈值 = 5%
        - ATR / 价格 ≤ 1%：低波动（外汇），阈值 = 1%
        - 其他：默认 3%
        """
        if self._adaptive_mode:
            return self._magnitude_pct
        atr_values = indicators.atr_14
        if idx < 0 or idx >= len(atr_values):
            return self._magnitude_pct
        atr = float(atr_values[idx])
        if breakout_level <= 0 or atr <= 0:
            return self._magnitude_pct
        atr_ratio = atr / breakout_level
        # P1-2: 统一使用严格 >（与 constants.py 注释意图一致），
        # 边界值 atr_ratio==0.03 判为非高波动（中波动），atr_ratio==0.05 判为非极高波动。
        if atr_ratio > VERY_HIGH_VOLATILITY_ATR_RATIO:
            return VERY_HIGH_VOLATILITY_MAGNITUDE_PCT
        if atr_ratio > HIGH_VOLATILITY_ATR_RATIO:
            return HIGH_VOLATILITY_MAGNITUDE_PCT
        if atr_ratio <= LOW_VOLATILITY_ATR_RATIO:
            return LOW_VOLATILITY_MAGNITUDE_PCT
        return self._magnitude_pct

    def _check_holds(
        self,
        bars: BarArray,
        post_start: int,
        breakout_level: float,
        is_short: bool,
    ) -> bool:
        """检查 3 日原则：突破后 hold_days 内未重新走回形态内。

        SHORT 形态：突破后 hold_days 内收盘价不应回到突破线之上
        LONG 形态：突破后 hold_days 内收盘价不应回到突破线之下

        若后续 K 线不足 hold_days 根，保守返回 False（未充分确认）。
        """
        n = len(bars)
        # 边界：post_start + hold_days == n 时，post_start..post_start+hold_days-1
        # 共 hold_days 根 K 线均有效，应能检查。严格大于 n 才不足。
        if post_start + self._hold_days > n:
            return False
        for i in range(post_start, min(post_start + self._hold_days, n)):
            close = bars[i].close
            if is_short and close > breakout_level:
                return False
            if not is_short and close < breakout_level:
                return False
        return True

    def _check_volume(
        self,
        bars: BarArray,
        post_start: int,
        is_short: bool,
        profile: MarketProfile,
    ) -> bool:
        """检查量能配合。

        - 向下突破（SHORT）：不强制量能（§7.1：可无量但放量更可靠）→ 返回 True
        - 向上突破（LONG）：突破日量能 ≥ ``volume_ratio`` × 近期均量

        NOISY 市场量能不可靠，但不跳过量能检查（避免误放过低量突破）。
        调用方可在 ``MarketProfile`` 层调整 ``volume_quality`` 以适配。
        """
        # 向下突破不强制量能
        if is_short:
            return True

        # 向上突破需量能配合
        n = len(bars)
        if post_start >= n:
            return False
        breakout_volume = float(bars[post_start].volume)

        # 计算均量（突破前的 AVG_VOLUME_WINDOW 根）
        avg_vol = avg_volume(bars, post_start, AVG_VOLUME_WINDOW)
        if avg_vol <= 0:
            return False

        return breakout_volume >= avg_vol * self._volume_ratio


# ---------------------------------------------------------------------------
# 假突破检测（Phase 2）
# ---------------------------------------------------------------------------


class FalseBreakoutDetector(FalseBreakoutDetectorProtocol):
    """假突破检测器。

    依据 chart_patterns_reference.md §7.2 假突破识别与 §7.7.3 形态失败应对。

    检测 ``BreakoutConfirmator`` 短期确认通过后可能出现的"延迟失败"：
    - **收盘价未站稳**（核心条件）：突破后 ``detection_window`` 内任一收盘价
      回到突破线内侧（SHORT 形态收盘价回到突破线之上；LONG 形态回到之下）
    - **量能快速萎缩**（辅助条件）：突破后量能低于均量的
      ``volume_shrink_ratio``（默认 0.7）。仅当核心条件触发时作为增强证据；
      不单独触发假突破判定，避免误杀正常缩量回调。

    与 ``BreakoutConfirmator`` 的关系：
    - ``BreakoutConfirmator`` 检查突破当根与 3 日原则（短期确认）
    - ``FalseBreakoutDetector`` 检查更长窗口内的延迟失败（中期确认）
    - 两者窗口可重叠，但 ``FalseBreakoutDetector`` 关注"已确认但后续失败"

    与 ``PatternStateMachine`` 的关系：
    - 检测到假突破时，调用方应 ``transition(PatternEvent.FAIL)`` 迁移至 ``FAILED``
    - 终态形态不再参与信号生成（由 ``SignalGenerator`` 过滤）

    Args:
        detection_window: 检测窗口（突破后 N 根 K 线），默认 5。
        volume_shrink_ratio: 量能萎缩阈值（突破后量能 / 均量 < 此值视为萎缩），
            默认 0.7。
    """

    def __init__(
        self,
        detection_window: int = DEFAULT_FALSE_BREAKOUT_WINDOW,
        volume_shrink_ratio: float = DEFAULT_VOLUME_SHRINK_RATIO,
    ) -> None:
        self._detection_window = detection_window
        self._volume_shrink_ratio = volume_shrink_ratio

    def detect(
        self,
        pattern: Pattern,
        bars: BarArray,
        result: ConfirmationResult | None = None,
    ) -> bool:
        """检测是否为假突破。

        Args:
            pattern: 已确认的形态。
            bars: K 线序列（需包含突破后 ``detection_window`` 根 K 线）。
            result: 突破确认结果（可选）。若提供且 ``confirmed=False``，直接返回
                ``False``（未确认的形态不进入假突破检测）。

        Returns:
            ``True`` 表示检测到假突破（收盘价回到突破线内侧）。

        Note:
            若突破后 K 线不足 ``detection_window`` 根，仅检测可用部分；
            数据不足时不视为假突破（保守返回 ``False``）。
        """
        # 未通过确认的形态不进入假突破检测
        if result is not None and not result.confirmed:
            return False

        n = len(bars)
        breakout_level = BreakoutConfirmator._extract_breakout_level(pattern)
        direction = pattern.direction
        is_short = direction == PatternDirection.SHORT
        is_long = direction == PatternDirection.LONG

        # 突破 K 线索引（形态确认后下一根，P0-C 确认延迟补偿）
        post_start = pattern.end_index + pattern.order + 1
        if post_start >= n:
            return False  # 无后续 K 线，无法检测

        # NEUTRAL 形态：按突破后首根收盘价与突破线关系判定方向
        if not (is_short or is_long):
            is_short = bars[post_start].close < breakout_level

        # 核心条件：检测窗口内收盘价是否回到突破线内侧
        end_check = min(post_start + self._detection_window, n)
        for i in range(post_start, end_check):
            close = bars[i].close
            if is_short and close > breakout_level:
                # SHORT 形态：收盘价回到突破线之上 → 假突破
                return True
            if not is_short and close < breakout_level:
                # LONG 形态：收盘价回到突破线之下 → 假突破
                return True

        return False

    def has_volume_shrink(
        self,
        pattern: Pattern,
        bars: BarArray,
    ) -> bool:
        """检测突破后量能是否快速萎缩（辅助指标）。

        单独使用仅作预警，不构成假突破判定。``detect`` 内部未调用此方法，
        调用方可结合 ``detect`` 与本方法做更精细的失败应对。

        Returns:
            ``True`` 表示突破后窗口内平均量能低于突破前均量的
            ``volume_shrink_ratio``。
        """
        n = len(bars)
        post_start = pattern.end_index + pattern.order + 1
        if post_start >= n:
            return False

        # 突破前均量
        pre_avg = avg_volume(bars, post_start, AVG_VOLUME_WINDOW)
        if pre_avg <= 0:
            return False

        # 突破后窗口内均量
        # 注意：此处不使用 avg_volume() 统一函数，因为窗口起点固定为 post_start
        # （而非 end_check - detection_window）。当 end_check 被 n 截断时，
        # avg_volume(bars, end_check, detection_window) 会回看到 post_start 之前，
        # 导致窗口扩大、行为不等价，故保留内联实现。
        end_check = min(post_start + self._detection_window, n)
        if end_check <= post_start:
            return False
        post_total = 0.0
        post_count = 0
        for i in range(post_start, end_check):
            post_total += float(bars[i].volume)
            post_count += 1
        if post_count == 0:
            return False
        post_avg = post_total / post_count

        return (post_avg / pre_avg) < self._volume_shrink_ratio
