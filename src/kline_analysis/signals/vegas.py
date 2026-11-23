"""Vegas 通道信号生成。

依据 architecture.md §4.5 / Phase 2 与 vegas_channel.md §3.2 / §3.4。

A/B/C 三类信号（vegas_channel.md §3.2）：
- **A: 通道突破**（趋势启动）— 收盘价突破上/下轨，量能配合，通道非收敛，
  EMA 排列与突破方向一致
- **B: 通道回踩**（趋势延续）— 趋势确立后价格回调至轨道附近（±0.5×W 容差），
  量能萎缩 + 反转 K 线，通道斜率未反转
- **C: 通道交叉**（趋势转换）— EMA144 与 EMA169 金叉/死叉，配合价格站上/跌破通道

5 维评分（vegas_channel.md §3.4 评分表）：
- 通道排列一致性 25%
- 通道斜率强度 20%
- 量能配合 15%
- 多周期共振 20%（默认 0.5 中性，由 analyzer 层通过 resonance 调整）
- 形态确认 20%（默认 0.5 中性，可传入 patterns 计算）

设计说明：
- ``VegasSignalGenerator.generate`` 可独立运行（共振/形态维度取中性 0.5）
- 若传入 ``patterns``，形态确认维度按同方向形态存在性计算
- 多周期共振维度由 analyzer 层在组合时通过 ``score_boost`` 调整，
  或由 ``SignalGenerator`` 传入 ``resonance_score`` 覆盖默认值
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import numpy as np

from ..constants import AVG_VOLUME_WINDOW
from ..exceptions import SignalError
from ..utils import avg_volume, clamp01
from .models import Signal, SignalDirection, SignalSource
from .protocols import VegasSignalGeneratorProtocol

if TYPE_CHECKING:
    from ..indicators.vegas import VegasChannelResult
    from ..marketdata.bar_array import BarArray
    from ..patterns.models import Pattern


# ---------------------------------------------------------------------------
# 5 维评分权重（vegas_channel.md §3.4）
# ---------------------------------------------------------------------------
VEGAS_SCORE_WEIGHTS: dict[str, float] = {
    "alignment": 0.25,  # 通道排列一致性
    "slope": 0.20,  # 通道斜率强度
    "volume": 0.15,  # 量能配合
    "resonance": 0.20,  # 多周期共振
    "pattern": 0.20,  # 形态确认
}

# 量能与斜率参数
# AVG_VOLUME_WINDOW 从 ..constants 导入（与 breakout.py / candle.py 共享）
DEFAULT_VOLUME_RATIO_STRONG = 1.5  # 量能强信号阈值（§3.2 信号 A）
DEFAULT_PULLBACK_TOLERANCE = 0.5  # 回踩容差（±0.5×W，§3.2 信号 B）
DEFAULT_SLOPE_FULL_SCORE_RATIO = 0.01  # 斜率满分基准：|slope|/price ≥ 1% 满分
DEFAULT_MIN_SCORE = 50.0  # 最低输出分数（低于此不产出 Signal）
DEFAULT_NEUTRAL_SCORE = 0.5  # 共振/形态维度中性默认值
PATTERN_CONFIRM_THRESHOLD = 0.7  # 形态确认维度采纳阈值（M3）


@dataclass(frozen=True)
class VegasSignalConfig:
    """Vegas 信号生成参数。

    Args:
        volume_avg_window: 均量计算窗口。
        volume_ratio_strong: 量能强信号阈值（突破时 volume / avg ≥ 此值满分）。
        pullback_tolerance: 回踩容差系数（×W，§3.2 信号 B "±0.5×W"）。
        slope_full_score_ratio: 斜率满分基准（|slope|/price ≥ 此值满分）。
        min_score: 最低输出分数（0-100），低于此分数的信号不产出。
    """

    volume_avg_window: int = AVG_VOLUME_WINDOW
    volume_ratio_strong: float = DEFAULT_VOLUME_RATIO_STRONG
    pullback_tolerance: float = DEFAULT_PULLBACK_TOLERANCE
    slope_full_score_ratio: float = DEFAULT_SLOPE_FULL_SCORE_RATIO
    min_score: float = DEFAULT_MIN_SCORE


class VegasSignalScorer:
    """Vegas 信号 5 维评分器。

    依据 vegas_channel.md §3.4 评分表，对 A/B/C 三类信号计算 0-100 分。

    5 维：
    - ``alignment``：通道排列一致性（EMA 排列与价格方向是否一致）
    - ``slope``：通道斜率强度（归一化后 > 阈值满分）
    - ``volume``：量能配合（A 类放量、B 类缩量、C 类中性）
    - ``resonance``：多周期共振（默认 0.5 中性，可传入）
    - ``pattern``：形态确认（默认 0.5 中性，可传入 patterns 计算）
    """

    def __init__(
        self,
        config: VegasSignalConfig | None = None,
    ) -> None:
        self._config = config or VegasSignalConfig()

    def score(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        signal_type: Literal["A", "B", "C"],
        *,
        idx: int,
        direction: SignalDirection,
        resonance_score: float = DEFAULT_NEUTRAL_SCORE,
        pattern_score: float = DEFAULT_NEUTRAL_SCORE,
    ) -> float:
        """计算单根 K 线处的 Vegas 信号评分。

        Args:
            bars: K 线序列。
            vegas: Vegas 通道计算结果。
            signal_type: 信号类型 ``"A"`` / ``"B"`` / ``"C"``。
            idx: 信号触发的 K 线索引。
            direction: 信号方向。
            resonance_score: 多周期共振评分 [0, 1]，默认 0.5 中性。
            pattern_score: 形态确认评分 [0, 1]，默认 0.5 中性。

        Returns:
            0-100 分制评分。
        """
        alignment = self._score_alignment(vegas, idx, direction)
        slope = self._score_slope(vegas, idx, bars)
        volume = self._score_volume(bars, idx, signal_type, direction)
        resonance = clamp01(resonance_score)
        pattern = clamp01(pattern_score)

        sub_scores = {
            "alignment": alignment,
            "slope": slope,
            "volume": volume,
            "resonance": resonance,
            "pattern": pattern,
        }
        total = sum(sub_scores[k] * w for k, w in VEGAS_SCORE_WEIGHTS.items())
        return min(100.0, total * 100.0)

    # -------------------------------------------------------------------
    # 维度评分
    # -------------------------------------------------------------------

    def _score_alignment(
        self,
        vegas: VegasChannelResult,
        idx: int,
        direction: SignalDirection,
    ) -> float:
        """通道排列一致性评分（基于 EMA144/EMA169 排列）。

        用 ``vegas.diff``（= EMA144 - EMA169）精确判定排列方向：
        - 多头排列：diff > 0（EMA144 在 EMA169 之上）
        - 空头排列：diff < 0（EMA144 在 EMA169 之下）

        评分：
        - 排列与方向一致 + 价格站上/下轨道 → 1.0
        - 排列与方向一致但价格未配合 → 0.5
        - 排列与方向不一致 → 0.0
        """
        if idx < 0 or idx >= len(vegas.diff):
            return 0.0
        diff = vegas.diff[idx]
        if np.isnan(diff):
            return 0.0
        upper = vegas.upper[idx]
        lower = vegas.lower[idx]
        if np.isnan(upper) or np.isnan(lower):
            return 0.0

        if direction == SignalDirection.LONG:
            if diff <= 0:
                return 0.0  # 空头排列，与 LONG 方向不一致
            # 多头排列：价格在上轨之上满分，否则半分
            state = vegas.state[idx]
            return 1.0 if state.value == "above_upper" else 0.5
        if direction == SignalDirection.SHORT:
            if diff >= 0:
                return 0.0  # 多头排列，与 SHORT 方向不一致
            state = vegas.state[idx]
            return 1.0 if state.value == "below_lower" else 0.5
        return 0.5  # NEUTRAL

    def _score_slope(
        self,
        vegas: VegasChannelResult,
        idx: int,
        bars: BarArray,
    ) -> float:
        """通道斜率强度评分。

        计算中轨在 ``slope_lookback`` 根 K 线内的斜率，归一化为 |slope|/price。
        """
        lookback = 5  # 固定回看 5 根
        if idx < lookback:
            return 0.0
        middle_now = vegas.middle[idx]
        middle_prev = vegas.middle[idx - lookback]
        if np.isnan(middle_now) or np.isnan(middle_prev):
            return 0.0
        price = float(bars[idx].close)
        if price <= 0:
            return 0.0
        slope = (middle_now - middle_prev) / middle_prev if middle_prev != 0 else 0.0
        normalized = abs(slope) / self._config.slope_full_score_ratio
        return clamp01(normalized)

    def _score_volume(
        self,
        bars: BarArray,
        idx: int,
        signal_type: Literal["A", "B", "C"],
        direction: SignalDirection,
    ) -> float:
        """量能配合评分。

        - A 类（突破）：volume / (ratio_strong × avg) 满分，最低 0
        - B 类（回踩）：缩量好 → 1 - min(volume / avg, 1)
        - C 类（交叉）：中性 0.5（量能不强制）
        """
        n = len(bars)
        if idx <= 0 or idx >= n:
            return 0.0
        vol = float(bars[idx].volume)
        window = self._config.volume_avg_window
        avg_start = max(0, idx - window)
        if idx <= avg_start:
            return 0.0
        total = 0.0
        count = 0
        for i in range(avg_start, idx):
            total += float(bars[i].volume)
            count += 1
        if count == 0:
            return 0.0
        avg = total / count
        if avg <= 0:
            return 0.0

        if signal_type == "A":
            # 放量突破：volume / (1.5 × avg) 满分
            return clamp01(vol / (self._config.volume_ratio_strong * avg))
        if signal_type == "B":
            # 回踩缩量：量能越低分越高
            return clamp01(1.0 - min(vol / avg, 1.0))
        # C 类：中性
        return DEFAULT_NEUTRAL_SCORE


class VegasSignalGenerator(VegasSignalGeneratorProtocol):
    """Vegas A/B/C 三类信号生成器。

    依据 vegas_channel.md §3.2：
    - 信号 A：通道突破（趋势启动）
    - 信号 B：通道回踩（趋势延续）
    - 信号 C：通道交叉（趋势转换）

    生成逻辑：
    1. 遍历每根 K 线（跳过 EMA warmup 阶段的 nan 值）
    2. 检测 A/B/C 三类信号的触发条件
    3. 调用 ``VegasSignalScorer`` 计算 5 维评分
    4. 评分 ≥ ``min_score`` 的信号产出 ``Signal``

    Args:
        scorer: 5 维评分器。``None`` 时内部创建默认实例。
        config: 信号生成参数。``None`` 时使用默认配置。
    """

    def __init__(
        self,
        scorer: VegasSignalScorer | None = None,
        config: VegasSignalConfig | None = None,
    ) -> None:
        self._config = config or VegasSignalConfig()
        self._scorer = scorer or VegasSignalScorer(self._config)

    def generate(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        *,
        patterns: list[Pattern] | None = None,
        resonance_score: float = DEFAULT_NEUTRAL_SCORE,
    ) -> list[Signal]:
        """生成 Vegas A/B/C 三类信号。

        Args:
            bars: K 线序列。
            vegas: Vegas 通道计算结果。
            patterns: 形态列表（可选）。若提供，用于计算形态确认维度评分。
            resonance_score: 多周期共振评分 [0, 1]，默认 0.5 中性。

        Returns:
            ``Signal`` 列表，按 index 升序。评分低于 ``min_score`` 的信号被过滤。
        """
        n = len(bars)
        if n == 0:
            return []

        # 长度一致性校验（M12：失败不静默）
        if len(vegas.upper) != n or len(vegas.diff) != n:
            raise SignalError(
                f"vegas arrays length mismatch: bars={n}, "
                f"upper={len(vegas.upper)}, diff={len(vegas.diff)}"
            )

        # 预计算形态确认评分（按方向分组）
        pattern_scores = self._compute_pattern_scores(patterns)

        signals: list[Signal] = []
        for i in range(n):
            if np.isnan(vegas.upper[i]) or np.isnan(vegas.lower[i]):
                continue

            # §7.5 收盘价确认哲学：未收盘 K 线的收盘价随行情变化，
            # 不得产出信号（look-ahead 防护）。
            # ``run_incremental`` 入口已拒绝未收盘 K 线，此处为 ``run()`` 实时
            # 模式下末根未收盘 K 线的冗余兜底（数据源可能返回 is_closed=False）。
            if not bars[i].is_closed:
                continue

            # A 类：通道突破
            sig_a = self._try_signal_a(bars, vegas, i, pattern_scores, resonance_score)
            if sig_a is not None:
                signals.append(sig_a)

            # B 类：通道回踩
            sig_b = self._try_signal_b(bars, vegas, i, pattern_scores, resonance_score)
            if sig_b is not None:
                signals.append(sig_b)

            # C 类：通道交叉
            sig_c = self._try_signal_c(bars, vegas, i, pattern_scores, resonance_score)
            if sig_c is not None:
                signals.append(sig_c)

        return signals

    # -------------------------------------------------------------------
    # 信号触发检测
    # -------------------------------------------------------------------

    def _try_signal_a(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        idx: int,
        pattern_scores: dict[SignalDirection, float],
        resonance_score: float,
    ) -> Signal | None:
        """信号 A：通道突破。

        触发条件（§3.2 A）：
        1. 收盘价突破上轨（多头）或下破下轨（空头）
        2. 量能 > 1×均量（最低要求；>1.5× 为强信号，由评分反映）
        3. 通道宽度非收敛（width 不在持续缩小）
        4. EMA 排列与突破方向一致（由 alignment 评分反映）
        """
        if idx <= 0:
            return None
        close = float(bars[idx].close)
        close_prev = float(bars[idx - 1].close)
        upper = vegas.upper[idx]
        lower = vegas.lower[idx]
        upper_prev = vegas.upper[idx - 1]
        lower_prev = vegas.lower[idx - 1]

        # 突破检测：前一根在通道内/另一侧，当前根突破
        long_break = close > upper and close_prev <= upper_prev
        short_break = close < lower and close_prev >= lower_prev

        if not (long_break or short_break):
            return None

        direction = SignalDirection.LONG if long_break else SignalDirection.SHORT

        # 通道宽度非收敛检查（width 不在持续缩小）
        if self._is_converging(vegas, idx):
            return None

        # 量能最低要求（>1× 均量）
        vol = float(bars[idx].volume)
        avg = avg_volume(bars, idx, self._config.volume_avg_window)
        if avg > 0 and vol < avg:
            return None

        pat_score = pattern_scores.get(direction, DEFAULT_NEUTRAL_SCORE)
        score = self._scorer.score(
            bars,
            vegas,
            "A",
            idx=idx,
            direction=direction,
            resonance_score=resonance_score,
            pattern_score=pat_score,
        )
        if score < self._config.min_score:
            return None

        return self._build_signal(bars, idx, direction, score, SignalSource.VEGAS_A, "A")

    def _try_signal_b(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        idx: int,
        pattern_scores: dict[SignalDirection, float],
        resonance_score: float,
    ) -> Signal | None:
        """信号 B：通道回踩。

        触发条件（§3.2 B）：
        1. 趋势已确立（EMA 多头/空头排列，由 state 判断）
        2. 价格回调至轨道附近（±0.5×W 容差）
        3. 回调量能萎缩（volume < avg）
        4. 出现反转 K 线（多头 close > open；空头 close < open）
        5. 通道斜率未反转（由 slope 评分反映）
        """
        if idx <= 0:
            return None
        close = float(bars[idx].close)
        open_ = float(bars[idx].open)
        upper = vegas.upper[idx]
        lower = vegas.lower[idx]
        middle = vegas.middle[idx]
        width = upper - lower
        tolerance = self._config.pullback_tolerance * width

        state = vegas.state[idx]
        # 多头回踩：趋势向上，价格回调至上轨附近
        # state 限定为 inside_upper_mid（已进入通道内但未跌破中轨）；
        # above_upper 表示价格仍在上轨之上，不属于回踩（M2 修复）
        long_pullback = (
            state.value == "inside_upper_mid"
            and upper > 0
            and abs(close - upper) <= tolerance
            and close >= middle  # 未跌破中轨
        )
        # 空头回踩：趋势向下，价格回调至下轨附近
        short_pullback = (
            state.value == "inside_mid_lower"
            and lower > 0
            and abs(close - lower) <= tolerance
            and close <= middle  # 未涨破中轨
        )

        if not (long_pullback or short_pullback):
            return None

        direction = SignalDirection.LONG if long_pullback else SignalDirection.SHORT

        # 量能萎缩
        vol = float(bars[idx].volume)
        avg = avg_volume(bars, idx, self._config.volume_avg_window)
        if avg > 0 and vol >= avg:
            return None

        # 反转 K 线：多头阳线，空头阴线
        if direction == SignalDirection.LONG and close <= open_:
            return None
        if direction == SignalDirection.SHORT and close >= open_:
            return None

        pat_score = pattern_scores.get(direction, DEFAULT_NEUTRAL_SCORE)
        score = self._scorer.score(
            bars,
            vegas,
            "B",
            idx=idx,
            direction=direction,
            resonance_score=resonance_score,
            pattern_score=pat_score,
        )
        if score < self._config.min_score:
            return None

        return self._build_signal(bars, idx, direction, score, SignalSource.VEGAS_B, "B")

    def _try_signal_c(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        idx: int,
        pattern_scores: dict[SignalDirection, float],
        resonance_score: float,
    ) -> Signal | None:
        """信号 C：通道交叉。

        触发条件（§3.2 C）：
        1. EMA144 与 EMA169 发生金叉/死叉（state == CROSSING）
        2. 配合价格站上/跌破通道（由 alignment 评分反映）

        金叉（EMA144 上穿 EMA169）→ 多头
        死叉（EMA144 下穿 EMA169）→ 空头

        方向判定用 ``vegas.diff`` 符号变化（C1 修复）：
        - 金叉：prev_diff < 0 且 diff > 0
        - 死叉：prev_diff > 0 且 diff < 0
        - diff==0 视为穿越零轴的边界，按当前 close 与 middle 关系判定
        """
        if idx <= 0:
            return None
        state = vegas.state[idx]
        if state.value != "crossing":
            return None

        diff = vegas.diff[idx]
        diff_prev = vegas.diff[idx - 1]
        if np.isnan(diff) or np.isnan(diff_prev):
            return None

        # 金叉：diff 由负转正（含 0 边界）
        golden_cross = diff_prev <= 0 and diff > 0
        # 死叉：diff 由正转负（含 0 边界）
        death_cross = diff_prev >= 0 and diff < 0

        if golden_cross:
            direction = SignalDirection.LONG
        elif death_cross:
            direction = SignalDirection.SHORT
        else:
            # diff==0 的水平穿越或其他边界，按 close 与 middle 关系兜底
            close = float(bars[idx].close)
            middle = vegas.middle[idx]
            if np.isnan(middle):
                return None
            if close > middle:
                direction = SignalDirection.LONG
            elif close < middle:
                direction = SignalDirection.SHORT
            else:
                return None

        pat_score = pattern_scores.get(direction, DEFAULT_NEUTRAL_SCORE)
        score = self._scorer.score(
            bars,
            vegas,
            "C",
            idx=idx,
            direction=direction,
            resonance_score=resonance_score,
            pattern_score=pat_score,
        )
        if score < self._config.min_score:
            return None

        return self._build_signal(bars, idx, direction, score, SignalSource.VEGAS_C, "C")

    # -------------------------------------------------------------------
    # 辅助方法
    # -------------------------------------------------------------------

    @staticmethod
    def _compute_pattern_scores(
        patterns: list[Pattern] | None,
    ) -> dict[SignalDirection, float]:
        """从形态列表计算各方向的形态确认评分。

        仅当存在同方向的高分形态（``total_score ≥ PATTERN_CONFIRM_THRESHOLD``）
        时，形态确认维度取该形态分数；否则该方向不纳入字典（调用方
        以默认 0.5 中性补齐）。

        Returns:
            ``{SignalDirection: score}`` 字典，score ∈ [0, 1]。
        """
        if not patterns:
            return {}
        # 按 direction 分组，仅采纳高分形态（M3 修复：避免低分形态拉低评分）
        best: dict[SignalDirection, float] = {}
        for pat in patterns:
            from ..patterns.models import PatternDirection as PD

            if pat.direction == PD.LONG:
                d = SignalDirection.LONG
            elif pat.direction == PD.SHORT:
                d = SignalDirection.SHORT
            else:
                continue
            if pat.total_score < PATTERN_CONFIRM_THRESHOLD:
                continue
            if d not in best or pat.total_score > best[d]:
                best[d] = pat.total_score
        return best

    def _is_converging(
        self,
        vegas: VegasChannelResult,
        idx: int,
    ) -> bool:
        """检测通道是否在收敛（width 持续缩小）。

        比较 idx 与 idx-1 的 width。若 width 在缩小则视为收敛。
        """
        if idx <= 0:
            return False
        w_now = vegas.width[idx]
        w_prev = vegas.width[idx - 1]
        if np.isnan(w_now) or np.isnan(w_prev):
            return False
        return bool(w_now < w_prev)

    @staticmethod
    def _build_signal(
        bars: BarArray,
        idx: int,
        direction: SignalDirection,
        score: float,
        source: SignalSource,
        signal_type: str,
    ) -> Signal:
        """构建 Vegas 信号。

        - ``entry_price``：突破/回踩/交叉 K 线的收盘价
        - ``decision_timestamp``：触发 K 线收盘时间
        - ``data_available_until``：最后一根 K 线收盘时间
        - ``pattern_type``：``vegas_{type}``（如 ``vegas_a_breakout``）
        """
        bar = bars[idx]
        last_bar = bars[-1]
        return Signal(
            signal_id="",  # 自动计算
            index=idx,
            timestamp=bar.timestamp.timestamp(),
            direction=direction,
            entry_price=float(bar.close),
            source=source,
            score=score,
            pattern_type=f"vegas_{signal_type.lower()}",
            decision_timestamp=bar.timestamp.timestamp(),
            data_available_until=last_bar.timestamp.timestamp(),
        )
