"""蜡烛形态识别器（独立子系统）。

依据 chart_patterns_reference.md §4。
基于最近 3 根 K 线（默认去包含处理后）特征组合识别的短期反转形态。

8 种形态：
- 多头（LONG）：暴涨、锤子筑底、多头吞没、启明星
- 空头（SHORT）：暴跌、锤子敲头、空头吞没、流星上吊

3 维评分：body_proportion / volatility_expansion / volume_surge。

当 ``MarketProfile.volume_quality == NOISY`` 时，量能维度置信度标注为 low
（不修改评分公式，仅在 ``extra_data`` 中标注）。

Note:
    本识别器为**独立子系统**，与 ZigZag 体系识别器（``PatternRecognizer`` Protocol）
    设计前提不同：基于最近 3 根 K 线特征组合，不依赖 reversal_points / segments /
    envelopes 结构。因此：
    - 不实现 ``PatternRecognizer`` Protocol（``recognize`` 签名不同）
    - 不注册到 ``PatternRegistry`` / ``create_default_registry``
    - 不接入 ``ZigZagDispatcher`` 主流程
    调用方需直接实例化并传入 ``bars`` / ``indicators`` / ``market_profile``。
    详见 ``patterns/__init__.py`` 模块文档。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..marketdata.bar_array import BarArray
from ..marketdata.market_profile import MarketProfile
from ..marketdata.models import Bar, VolumeQuality
from ..utils import avg_volume, clamp01
from .models import CandlePattern, PatternDirection

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle


# 3 维评分权重（chart_patterns_reference.md §4.5 评分表）
CANDLE_WEIGHTS: dict[str, float] = {
    "body_proportion": 0.40,
    "volatility_expansion": 0.35,
    "volume_surge": 0.25,
}

# K 线特征阈值（chart_patterns_reference.md §4.1）
SMALL_BODY_RATIO = 0.20  # body / range < 0.20
BIG_BODY_RATIO = 0.80  # body / range > 0.80
SMALL_VOLATILITY_RATIO = 0.6  # range < ATR × 0.6
BIG_VOLATILITY_RATIO = 1.5  # range > ATR × 1.5
BIG_BANG_RATIO = 3.0  # range > ATR × 3
WICK_THRESHOLD_RATIO = 0.5  # body_low > low + range × 0.5

# 包含处理窗口
INCLUSION_WINDOW = 10


@dataclass(frozen=True)
class CandleFeatures:
    """单根 K 线的形态特征。"""

    is_rise: bool
    is_fall: bool
    is_small_body: bool
    is_big_body: bool
    is_small_volatility: bool
    is_big_volatility: bool
    is_big_bang: bool
    is_lower_wick: bool
    is_upper_wick: bool
    percentage: float
    body: float
    range: float
    volume: float


class CandleRecognizer:
    """蜡烛形态识别器。

    Args:
        is_contain_applied: ``True`` 对最近 10 根 K 线去包含后取末 3 根；
                            ``False`` 直接取最近 3 根。
    """

    def __init__(self, is_contain_applied: bool = True) -> None:
        self.is_contain_applied = is_contain_applied

    def recognize(
        self,
        bars: BarArray,
        indicators: IndicatorBundle,
        market_profile: MarketProfile,
    ) -> list[CandlePattern]:
        """识别蜡烛形态。

        Args:
            bars: K 线数组。
            indicators: 指标包（需含 ``atr_14``）。
            market_profile: 市场画像（影响量能置信度）。

        Returns:
            识别到的蜡烛形态列表。无形态时返回空列表。
        """
        # 取参与判定的 K 线及最后一根的原始索引
        recent, last1_idx = self._get_recent_bars(bars)
        if len(recent) < 3:
            return []

        last3 = recent[-3:]  # [Last3, Last2, Last1]（从旧到新）
        atr_values = indicators.atr_14

        # 取 Last1 对应的 ATR（用于特征计算）
        # last1_idx 为 last3 最后一根在 bars 中的原始索引（去包含后可能与 n-1 不同）
        if last1_idx < 0 or last1_idx >= len(atr_values):
            return []
        atr = float(atr_values[last1_idx])
        if atr != atr or atr <= 0:  # NaN 或非正
            return []

        # 计算特征
        feats = [self._compute_features(b, atr) for b in last3]
        last3_feat, last2_feat, last1_feat = feats

        # 计算均量（近 20 根）
        avg_vol = avg_volume(bars, len(bars))

        # 量能置信度
        vol_quality = market_profile.volume_quality
        volume_confidence = "low" if vol_quality == VolumeQuality.NOISY else "normal"

        patterns: list[CandlePattern] = []
        end_idx = last1_idx
        end_bar = bars[end_idx]
        end_time = end_bar.timestamp.timestamp()

        # === 多头形态 ===
        # 1. 暴涨：Last1 is_big_bang ∧ is_big_body ∧ is_rise
        if last1_feat.is_big_bang and last1_feat.is_big_body and last1_feat.is_rise:
            patterns.append(
                self._build_pattern(
                    type_str=f"暴涨+{last1_feat.percentage:.2f}%",
                    direction=PatternDirection.LONG,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 2. 锤子筑底：Last2 非小波动 ∧ 非小实体 ∧ 下跌; Last1 小实体 ∨ 下影线
        if (
            not last2_feat.is_small_volatility
            and not last2_feat.is_small_body
            and last2_feat.is_fall
            and (last1_feat.is_small_body or last1_feat.is_lower_wick)
        ):
            patterns.append(
                self._build_pattern(
                    type_str="锤子筑底",
                    direction=PatternDirection.LONG,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 3. 多头吞没：Last2 非小波动 ∧ 非小实体 ∧ 下跌;
        #    Last1 非小波动 ∧ 非小实体 ∧ 上涨; Last1.close > Last2.high
        if (
            not last2_feat.is_small_volatility
            and not last2_feat.is_small_body
            and last2_feat.is_fall
            and not last1_feat.is_small_volatility
            and not last1_feat.is_small_body
            and last1_feat.is_rise
            and last3[-1].close > last3[-2].high
        ):
            patterns.append(
                self._build_pattern(
                    type_str="多头吞没",
                    direction=PatternDirection.LONG,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 4. 启明星：Last3 非小波动 ∧ 非小实体 ∧ 下跌;
        #    Last2 小实体 ∨ 下影线 ∨ 上影线;
        #    Last1 非小波动 ∧ 非小实体 ∧ 上涨
        if (
            not last3_feat.is_small_volatility
            and not last3_feat.is_small_body
            and last3_feat.is_fall
            and (last2_feat.is_small_body or last2_feat.is_lower_wick or last2_feat.is_upper_wick)
            and not last1_feat.is_small_volatility
            and not last1_feat.is_small_body
            and last1_feat.is_rise
        ):
            patterns.append(
                self._build_pattern(
                    type_str="启明星",
                    direction=PatternDirection.LONG,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # === 空头形态 ===
        # 5. 暴跌：Last1 is_big_bang ∧ is_big_body ∧ 下跌
        if last1_feat.is_big_bang and last1_feat.is_big_body and last1_feat.is_fall:
            patterns.append(
                self._build_pattern(
                    type_str=f"暴跌{last1_feat.percentage:.2f}%",
                    direction=PatternDirection.SHORT,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 6. 锤子敲头：Last2 非小波动 ∧ 非小实体 ∧ 上涨; Last1 小实体 ∨ 上影线
        if (
            not last2_feat.is_small_volatility
            and not last2_feat.is_small_body
            and last2_feat.is_rise
            and (last1_feat.is_small_body or last1_feat.is_upper_wick)
        ):
            patterns.append(
                self._build_pattern(
                    type_str="锤子敲头",
                    direction=PatternDirection.SHORT,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 7. 空头吞没：Last2 非小波动 ∧ 非小实体 ∧ 上涨;
        #    Last1 非小波动 ∧ 非小实体 ∧ 下跌; Last1.close < Last2.low
        if (
            not last2_feat.is_small_volatility
            and not last2_feat.is_small_body
            and last2_feat.is_rise
            and not last1_feat.is_small_volatility
            and not last1_feat.is_small_body
            and last1_feat.is_fall
            and last3[-1].close < last3[-2].low
        ):
            patterns.append(
                self._build_pattern(
                    type_str="空头吞没",
                    direction=PatternDirection.SHORT,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        # 8. 流星上吊：Last3 非小波动 ∧ 非小实体 ∧ 上涨;
        #    Last2 小实体 ∨ 下影线 ∨ 上影线;
        #    Last1 非小波动 ∧ 非小实体 ∧ 下跌
        if (
            not last3_feat.is_small_volatility
            and not last3_feat.is_small_body
            and last3_feat.is_rise
            and (last2_feat.is_small_body or last2_feat.is_lower_wick or last2_feat.is_upper_wick)
            and not last1_feat.is_small_volatility
            and not last1_feat.is_small_body
            and last1_feat.is_fall
        ):
            patterns.append(
                self._build_pattern(
                    type_str="流星上吊",
                    direction=PatternDirection.SHORT,
                    key_feat=last1_feat,
                    atr=atr,
                    avg_vol=avg_vol,
                    end_idx=end_idx,
                    end_time=end_time,
                    volume_confidence=volume_confidence,
                )
            )

        return patterns

    def _get_recent_bars(self, bars: BarArray) -> tuple[list[Bar], int]:
        """取参与判定的 K 线及最后一根的原始索引。

        ``is_contain_applied=True`` 时去包含后取末 3 根。返回 ``(bars, last_original_index)``，
        ``last_original_index`` 为返回列表最后一根在 ``bars.merged_bars`` 中的索引。
        """
        n = len(bars)
        if n == 0:
            return [], -1
        if not self.is_contain_applied:
            start = max(0, n - 3)
            recent = list(bars.merged_bars[start:])
            return recent, n - 1

        # 去包含：取最近 INCLUSION_WINDOW 根，逐对剔除包含关系
        window_start = max(0, n - INCLUSION_WINDOW)
        # 保留原始索引（merged_bars 中的位置）
        recent_with_idx: list[tuple[int, Bar]] = [
            (i, b) for i, b in enumerate(bars.merged_bars[window_start:], window_start)
        ]
        filtered = self._remove_inclusions(recent_with_idx)
        bars_list = [b for _, b in filtered]
        last_idx = filtered[-1][0] if filtered else -1
        return bars_list, last_idx

    @staticmethod
    def _remove_inclusions(bars: list[tuple[int, Bar]]) -> list[tuple[int, Bar]]:
        """逐对剔除包含关系（b 实体完全在紧邻前一根的 high-low 范围内则剔除 b）。

        与紧邻前一根输入 K 线比较（而非 last kept），避免大范围 K 线
        误吞噬后续无关 K 线。保留原始索引。
        """
        if len(bars) < 2:
            return bars
        result: list[tuple[int, Bar]] = [bars[0]]
        for i in range(1, len(bars)):
            _, prev_bar = bars[i - 1]
            idx, b = bars[i]
            # prev 包含 b：b 的 high-low 完全在 prev 的 high-low 范围内
            if b.high <= prev_bar.high and b.low >= prev_bar.low:
                # 剔除 b（被包含）
                continue
            result.append((idx, b))
        return result

    @staticmethod
    def _compute_features(bar: Bar, atr: float) -> CandleFeatures:
        """计算单根 K 线的形态特征。"""
        range_val = bar.high - bar.low
        body_high = max(bar.open, bar.close)
        body_low = min(bar.open, bar.close)
        body = body_high - body_low

        is_rise = bar.close > bar.open
        is_fall = bar.close < bar.open

        # 避免除零
        range_safe = range_val if range_val > 0 else 1e-9
        body_ratio = body / range_safe if range_safe > 0 else 0.0

        is_small_body = body_ratio < SMALL_BODY_RATIO
        is_big_body = body_ratio > BIG_BODY_RATIO

        # 波动率特征（基于 ATR）
        atr_safe = atr if atr > 0 else 1e-9
        is_small_volatility = range_val < atr_safe * SMALL_VOLATILITY_RATIO
        is_big_volatility = range_val > atr_safe * BIG_VOLATILITY_RATIO
        is_big_bang = range_val > atr_safe * BIG_BANG_RATIO

        # 影线特征
        is_lower_wick = body_low > bar.low + range_val * WICK_THRESHOLD_RATIO
        is_upper_wick = body_high < bar.low + range_val * WICK_THRESHOLD_RATIO

        # 涨跌幅百分比
        open_safe = bar.open if bar.open > 0 else 1e-9
        percentage = (
            math.log(bar.close / open_safe) * 100.0 if bar.close > 0 and bar.open > 0 else 0.0
        )

        return CandleFeatures(
            is_rise=is_rise,
            is_fall=is_fall,
            is_small_body=is_small_body,
            is_big_body=is_big_body,
            is_small_volatility=is_small_volatility,
            is_big_volatility=is_big_volatility,
            is_big_bang=is_big_bang,
            is_lower_wick=is_lower_wick,
            is_upper_wick=is_upper_wick,
            percentage=round(percentage, 2),
            body=body,
            range=range_val,
            volume=float(bar.volume),
        )

    @staticmethod
    def _build_pattern(
        type_str: str,
        direction: PatternDirection,
        key_feat: CandleFeatures,
        atr: float,
        avg_vol: float,
        end_idx: int,
        end_time: float,
        volume_confidence: str,
    ) -> CandlePattern:
        """构建 CandlePattern，含 3 维评分。"""
        # 1. 实体占比：body / range
        range_safe = key_feat.range if key_feat.range > 0 else 1e-9
        body_proportion = clamp01(key_feat.body / range_safe)

        # 2. 波动扩张：min(range / atr / 3, 1)
        atr_safe = atr if atr > 0 else 1e-9
        volatility_expansion = clamp01(min(key_feat.range / atr_safe / BIG_BANG_RATIO, 1.0))

        # 3. 量能放大：min(vol / avg_vol / 3, 1)
        avg_vol_safe = avg_vol if avg_vol > 0 else 1e-9
        volume_surge = clamp01(min(key_feat.volume / avg_vol_safe / BIG_BANG_RATIO, 1.0))

        sub_scores = {
            "body_proportion": body_proportion,
            "volatility_expansion": volatility_expansion,
            "volume_surge": volume_surge,
        }
        total = (
            body_proportion * CANDLE_WEIGHTS["body_proportion"]
            + volatility_expansion * CANDLE_WEIGHTS["volatility_expansion"]
            + volume_surge * CANDLE_WEIGHTS["volume_surge"]
        )
        total = clamp01(total)

        return CandlePattern(
            type=type_str,
            end_index=end_idx,
            end_time=end_time,
            direction=direction,
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "body": key_feat.body,
                "range": key_feat.range,
                "percentage": key_feat.percentage,
                "volume": key_feat.volume,
                "avg_volume": avg_vol,
                "volume_confidence": volume_confidence,
            },
        )
