"""patterns.adaptive 测试：ATR 自适应配置生成器（Task 9）。

覆盖：
- from_atr_ratio 工厂方法：低/高波动率下的突破确认参数差异
- to_breakout_params：返回 BreakoutConfirmator 所需参数元组
- compute_atr_ratio：ATR 归一化值计算
- 边界条件：负值、零、空序列、未知周期
"""

from __future__ import annotations

import pytest

from kline_analysis.patterns.adaptive import (
    VOLUME_RATIO_HIGH_VOL,
    VOLUME_RATIO_NORMAL,
    AdaptiveConfig,
    compute_atr_ratio,
)

# ---------------------------------------------------------------------------
# from_atr_ratio 参数生成测试
# ---------------------------------------------------------------------------


class TestFromAtrRatio:
    def test_very_high_volatility_loosens_volume_ratio(self):
        """极高波动率（ATR/close > 0.05）应放宽 volume_ratio 至 1.2。"""
        config = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.06,
            timeframe="1d",
            is_realtime=False,
        )
        assert config.volume_ratio == pytest.approx(VOLUME_RATIO_HIGH_VOL)

    def test_normal_volatility_keeps_volume_ratio(self):
        """中波动率应保持 volume_ratio = 1.5。"""
        config = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.02,
            timeframe="1d",
            is_realtime=False,
        )
        assert config.volume_ratio == pytest.approx(VOLUME_RATIO_NORMAL)

    def test_timeframe_adjusts_hold_days(self):
        """不同周期应映射不同 hold_days。"""
        config_1h = AdaptiveConfig.from_atr_ratio(0.01, "1h", False)
        config_4h = AdaptiveConfig.from_atr_ratio(0.01, "4h", False)
        config_1d = AdaptiveConfig.from_atr_ratio(0.01, "1d", False)
        config_1w = AdaptiveConfig.from_atr_ratio(0.01, "1w", False)
        # 1h 需更多根确认（3），1w 只需 1 根
        assert config_1h.hold_days == 3
        assert config_4h.hold_days == 2
        assert config_1d.hold_days == 1
        assert config_1w.hold_days == 1
        # 单调不增
        assert config_1h.hold_days >= config_4h.hold_days >= config_1d.hold_days

    def test_unknown_timeframe_defaults_to_3(self):
        """未知周期默认 hold_days=3。"""
        config = AdaptiveConfig.from_atr_ratio(0.01, "2h", False)
        assert config.hold_days == 3

    def test_magnitude_pct_scales_with_atr(self):
        """突破幅度阈值随 ATR 缩放，下限 1%。"""
        # 低波动：取下限 1%
        config_low = AdaptiveConfig.from_atr_ratio(0.005, "1d", False)
        assert config_low.magnitude_pct == pytest.approx(0.01)
        # 高波动：0.04 * 0.8 = 0.032
        config_high = AdaptiveConfig.from_atr_ratio(0.04, "1d", False)
        assert config_high.magnitude_pct == pytest.approx(0.032)

    def test_negative_atr_ratio_raises(self):
        """负 atr_ratio 应抛 ValueError。"""
        with pytest.raises(ValueError, match="不能为负"):
            AdaptiveConfig.from_atr_ratio(-0.01, "1d", False)

    def test_zero_atr_ratio_uses_strictest_defaults(self):
        """atr_ratio=0 使用最严默认值（1% 突破幅度、1.5 倍量能）。"""
        config = AdaptiveConfig.from_atr_ratio(0.0, "1d", False)
        assert config.magnitude_pct == pytest.approx(0.01)
        assert config.volume_ratio == pytest.approx(VOLUME_RATIO_NORMAL)

    def test_is_realtime_field_preserved(self):
        """is_realtime 字段被保留。"""
        config_rt = AdaptiveConfig.from_atr_ratio(0.02, "1d", True)
        config_hist = AdaptiveConfig.from_atr_ratio(0.02, "1d", False)
        assert config_rt.is_realtime is True
        assert config_hist.is_realtime is False

    def test_diagnostic_fields_preserved(self):
        """诊断字段（atr_ratio / timeframe）被保留。"""
        config = AdaptiveConfig.from_atr_ratio(0.025, "4h", False)
        assert config.atr_ratio == pytest.approx(0.025)
        assert config.timeframe == "4h"


# ---------------------------------------------------------------------------
# to_breakout_params 测试
# ---------------------------------------------------------------------------


class TestToBreakoutParams:
    def test_returns_three_tuple(self):
        """to_breakout_params 返回 (magnitude_pct, hold_days, volume_ratio) 三元组。"""
        config = AdaptiveConfig.from_atr_ratio(0.02, "1d", False)
        params = config.to_breakout_params()
        assert isinstance(params, tuple)
        assert len(params) == 3
        assert params[0] == config.magnitude_pct
        assert params[1] == config.hold_days
        assert params[2] == config.volume_ratio

    def test_params_can_inject_breakout_confirmator(self):
        """返回的参数可直接注入 BreakoutConfirmator。"""
        from kline_analysis.signals.breakout import BreakoutConfirmator

        config = AdaptiveConfig.from_atr_ratio(0.04, "1d", False)
        magnitude, hold_days, volume_ratio = config.to_breakout_params()
        confirmator = BreakoutConfirmator(
            magnitude_pct=magnitude,
            hold_days=hold_days,
            volume_ratio=volume_ratio,
        )
        # 验证构造成功（无异常即通过）
        assert confirmator is not None


# ---------------------------------------------------------------------------
# compute_atr_ratio 测试
# ---------------------------------------------------------------------------


class TestComputeAtrRatio:
    def test_normal_case(self):
        """正常情况下返回最后一个 ATR / 最后一个 close。"""
        atr_values = [float("nan")] * 13 + [1.0, 2.0, 3.0]
        closes = [100.0] * 16
        ratio = compute_atr_ratio(atr_values, closes)
        assert ratio == pytest.approx(3.0 / 100.0)

    def test_empty_atr_returns_zero(self):
        """空 ATR 序列返回 0。"""
        assert compute_atr_ratio([], [100.0]) == 0.0

    def test_empty_closes_returns_zero(self):
        """空 closes 序列返回 0。"""
        assert compute_atr_ratio([1.0], []) == 0.0

    def test_all_nan_atr_returns_zero(self):
        """全 NaN 的 ATR 序列返回 0。"""
        atr_values = [float("nan")] * 5
        closes = [100.0] * 5
        assert compute_atr_ratio(atr_values, closes) == 0.0

    def test_zero_close_returns_zero(self):
        """close=0 返回 0（避免除零）。"""
        atr_values = [1.0, 2.0]
        closes = [100.0, 0.0]
        assert compute_atr_ratio(atr_values, closes) == 0.0

    def test_none_atr_returns_zero(self):
        """None ATR 序列返回 0。"""
        assert compute_atr_ratio(None, [100.0]) == 0.0

    def test_picks_last_valid_atr(self):
        """应取最后一个非 NaN 的 ATR 值。"""
        atr_values = [1.0, 2.0, float("nan")]  # 最后一个是 NaN
        closes = [100.0, 100.0, 100.0]
        # 应取 2.0，而非 NaN
        ratio = compute_atr_ratio(atr_values, closes)
        assert ratio == pytest.approx(2.0 / 100.0)
