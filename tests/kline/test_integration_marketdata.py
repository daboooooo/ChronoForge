"""marketdata 端到端集成 smoke 测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from kline_analysis.marketdata.adjustment import CorporateAction, adjust_bars_forward
from kline_analysis.marketdata.aggregator import aggregate_bars
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.cache import DataCache
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.merger import merge_bars
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.marketdata.validator import BarValidator


def _make_synthetic_bars(n: int = 20) -> list[Bar]:
    """构造合成 K 线序列。"""
    base = datetime(2026, 1, 5, tzinfo=UTC)
    bars: list[Bar] = []
    price = 100.0
    for i in range(n):
        osc = 3.0 * ((-1) ** (i % 3))
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=price,
                high=price + abs(osc) + 2,
                low=price - abs(osc) - 2,
                close=price + osc,
                volume=1000 + i * 10,
                symbol="BTC/USDT",
                timeframe=Timeframe.H1,
            )
        )
        price = price + osc
    return bars


class TestIntegration:
    def test_full_pipeline(self):
        """端到端：构造 → 校验 → 合并 → 聚合 → 复权 → 缓存。"""
        # 1. 构造合成 K 线
        bars = _make_synthetic_bars(20)
        bar_array = BarArray.from_bars(bars)
        assert len(bar_array) == 20

        # 2. 校验
        profile = MarketProfile.for_market(Market.CRYPTO)
        validator = BarValidator()
        result = validator.validate(bar_array, profile)
        assert result.valid is True

        # 3. 合并（包含处理）
        merged = merge_bars(list(bar_array))
        merged_array = bar_array.with_merged_bars(merged)

        # 4. 聚合到 H4
        aggregated = aggregate_bars(merged_array, Timeframe.H4)
        assert len(aggregated) > 0

        # 5. 复权（CRYPTO 无公司行为，应原样返回）
        actions: list[CorporateAction] = []
        adjusted = adjust_bars_forward(aggregated, actions)
        assert len(adjusted) == len(aggregated)

        # 6. 缓存
        cache = DataCache(":memory:")
        key = DataCache.make_key(
            "BTC/USDT",
            Timeframe.H4,
            datetime(2026, 1, 5, tzinfo=UTC),
            datetime(2026, 1, 6, tzinfo=UTC),
        )
        cache.set(
            key,
            adjusted,
            ttl=timedelta(hours=1),
            symbol="BTC/USDT",
            timeframe=Timeframe.H4,
            start=datetime(2026, 1, 5, tzinfo=UTC),
            end=datetime(2026, 1, 6, tzinfo=UTC),
        )
        cached = cache.get(key)
        assert cached is not None
        assert len(cached) == len(adjusted)
        # 验证缓存内容一致
        assert cached[0].open == adjusted[0].open
        assert cached[-1].close == adjusted[-1].close

    def test_invalid_data_detected(self):
        """校验不通过的数据应给出 valid=False。"""
        # Bar.__post_init__ 已拒绝 high<low，这里测试 validator 检测 high<open
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 5, tzinfo=UTC),
                open=100,
                high=99,
                low=95,
                close=97,
                volume=10,  # high<open
            )
        ]
        bar_array = BarArray.from_bars(bars)
        validator = BarValidator()
        result = validator.validate(bar_array, MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is False
