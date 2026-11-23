"""信号回测引擎测试。

覆盖 P6-1 数据加载器、P6-2 固定持有期、P6-3 SL/TP 触发、P6-4 统计聚合。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from kline_analysis.signals.backtest import (
    BacktestBar,
    BacktestResult,
    BacktestSignal,
    aggregate_by_pattern_type,
    aggregate_by_score_tier,
    aggregate_stats,
    backtest_fixed_hold,
    backtest_sl_tp,
    load_backtest_data,
)
from kline_analysis.signals.models import TRADABLE_THRESHOLD, VALID_THRESHOLD

# ---------------------------------------------------------------------------
# P6-1: 数据加载器
# ---------------------------------------------------------------------------


class TestLoadBacktestData:
    def test_load_valid_json(self, tmp_path: Path):
        """加载合法 JSON 文件，返回 BacktestSignal 列表与 BacktestBar 列表。"""
        data = {
            "symbol": "BTC_USDT",
            "period": "1h",
            "ohlc": [
                {
                    "time": 1700000000,
                    "open": 100,
                    "high": 105,
                    "low": 95,
                    "close": 102,
                    "volume": 1000,
                },
                {
                    "time": 1700003600,
                    "open": 102,
                    "high": 108,
                    "low": 101,
                    "close": 107,
                    "volume": 1200,
                },
                {
                    "time": 1700007200,
                    "open": 107,
                    "high": 110,
                    "low": 106,
                    "close": 109,
                    "volume": 900,
                },
            ],
            "signals": [
                {
                    "signal_id": "abc123",
                    "index": 0,
                    "timestamp": 1700000000,
                    "direction": "long",
                    "source": "pattern_breakout",
                    "score": 75.0,
                    "pattern_type": "double_bottom",
                    "entry_price": 100.0,
                    "stop_loss_hint": 95.0,
                    "target_hint": 110.0,
                    "is_valid": True,
                    "is_tradable": True,
                },
            ],
        }
        json_path = tmp_path / "test.json"
        json_path.write_text(json.dumps(data))

        signals, bars = load_backtest_data(json_path)

        assert len(signals) == 1
        assert signals[0].direction == "long"
        assert signals[0].entry_price == 100.0
        assert signals[0].score == 75.0
        assert len(bars) == 3
        assert bars[0].close == 102

    def test_load_empty_signals(self, tmp_path: Path):
        """无信号的 JSON 返回空列表。"""
        data = {"symbol": "X", "period": "1h", "ohlc": [], "signals": []}
        json_path = tmp_path / "empty.json"
        json_path.write_text(json.dumps(data))

        signals, bars = load_backtest_data(json_path)
        assert signals == []
        assert bars == []

    def test_load_missing_file_raises(self):
        """文件不存在抛 FileNotFoundError。"""
        with pytest.raises(FileNotFoundError):
            load_backtest_data(Path("/nonexistent/file.json"))

    def test_load_filters_neutral_and_missing_entry(self, tmp_path: Path):
        """neutral 信号与缺 entry_price 的信号应被过滤。"""
        data = {
            "ohlc": [{"time": 1, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}],
            "signals": [
                {
                    "signal_id": "n",
                    "index": 0,
                    "timestamp": 1,
                    "direction": "neutral",
                    "source": "",
                    "score": 0,
                    "entry_price": 1.0,
                },
                {
                    "signal_id": "m",
                    "index": 0,
                    "timestamp": 1,
                    "direction": "long",
                    "source": "",
                    "score": 0,
                    "entry_price": None,
                },
                {
                    "signal_id": "ok",
                    "index": 0,
                    "timestamp": 1,
                    "direction": "long",
                    "source": "",
                    "score": 0,
                    "entry_price": 1.0,
                },
            ],
        }
        json_path = tmp_path / "f.json"
        json_path.write_text(json.dumps(data))
        signals, _ = load_backtest_data(json_path)
        assert len(signals) == 1
        assert signals[0].signal_id == "ok"


# ---------------------------------------------------------------------------
# P6-2: 固定持有期回测
# ---------------------------------------------------------------------------


def _make_bars(start_price: float, step: float, n: int = 10) -> list[BacktestBar]:
    """生成 close 按 step 递增/递减的 K 线序列。"""
    return [
        BacktestBar(
            time=1700000000 + i * 3600,
            open=start_price + i * step,
            high=start_price + i * step + 5,
            low=start_price + i * step - 5,
            close=start_price + i * step,
            volume=1000,
        )
        for i in range(n)
    ]


def _make_signal(
    signal_id: str = "s1",
    direction: str = "long",
    entry_price: float = 100.0,
    score: float = 75.0,
    pattern_type: str = "",
    stop_loss: float | None = None,
    target: float | None = None,
    timestamp: float = 1700000000.0,
) -> BacktestSignal:
    return BacktestSignal(
        signal_id=signal_id,
        index=0,
        timestamp=timestamp,
        direction=direction,
        source="test",
        score=score,
        pattern_type=pattern_type,
        entry_price=entry_price,
        stop_loss_hint=stop_loss,
        target_hint=target,
        is_valid=True,
        is_tradable=True,
    )


class TestFixedHoldBacktest:
    def test_long_signal_profit(self):
        """LONG 信号，持有 5 根后收盘价上涨 → 正收益。"""
        bars = _make_bars(start_price=100, step=1)
        signal = _make_signal(direction="long", entry_price=100.0)
        result = backtest_fixed_hold(signal, bars, hold_bars=5)
        assert result is not None
        assert result.direction == "long"
        assert result.entry_price == 100.0
        assert result.exit_price == 105.0  # bars[5].close = 100 + 5
        assert result.pnl_pct == pytest.approx(0.05, rel=1e-4)
        assert result.is_win is True
        assert result.strategy == "fixed_hold"
        assert result.exit_reason == "hold_expired"

    def test_default_hold_bars_matches_production(self):
        """B4: backtest_fixed_hold 默认 hold_bars=10（生产默认值）行为验证。

        确保测试覆盖生产默认持有期，而非仅覆盖 hold_bars=5 的小数据集场景。
        """
        bars = _make_bars(start_price=100, step=1, n=15)
        signal = _make_signal(direction="long", entry_price=100.0)
        # 不传 hold_bars，使用默认值 10
        result = backtest_fixed_hold(signal, bars)
        assert result is not None
        assert result.hold_bars == 10
        assert result.exit_price == 110.0  # bars[10].close = 100 + 10
        assert result.exit_reason == "hold_expired"

    def test_short_signal_profit(self):
        """SHORT 信号，持有 5 根后收盘价下跌 → 正收益。"""
        bars = _make_bars(start_price=100, step=-1)
        signal = _make_signal(
            signal_id="t2", direction="short", entry_price=100.0, pattern_type="double_top"
        )
        result = backtest_fixed_hold(signal, bars, hold_bars=5)
        assert result is not None
        assert result.direction == "short"
        assert result.exit_price == 95.0  # bars[5].close = 100 - 5
        assert result.pnl_pct == pytest.approx(0.05, rel=1e-4)
        assert result.is_win is True

    def test_insufficient_bars_returns_none(self):
        """K 线不足以持有 hold_bars 根 → 返回 None。"""
        bars = [BacktestBar(time=1700000000, open=100, high=105, low=95, close=100, volume=1000)]
        signal = _make_signal()
        result = backtest_fixed_hold(signal, bars, hold_bars=5)
        assert result is None

    def test_first_seen_out_of_range_raises_valueerror(self):
        """P1-14: first_seen_timestamp 超出 K 线范围 → 抛 ValueError（非 None）。

        覆盖 backtest_fixed_hold 与 backtest_sl_tp 两个入口（同源 _find_start_idx）。
        """
        bars = _make_bars(start_price=100, step=1, n=10)  # time: 1700000000..1700000324
        # first_seen_timestamp 晚于最后一根 K 线
        signal = _make_signal(timestamp=1800000000.0)
        signal = BacktestSignal(
            signal_id=signal.signal_id,
            index=signal.index,
            timestamp=signal.timestamp,
            direction=signal.direction,
            source=signal.source,
            score=signal.score,
            pattern_type=signal.pattern_type,
            entry_price=signal.entry_price,
            stop_loss_hint=signal.stop_loss_hint,
            target_hint=signal.target_hint,
            is_valid=signal.is_valid,
            is_tradable=signal.is_tradable,
            first_seen_timestamp=1800000000.0,
        )
        # backtest_fixed_hold 入口
        with pytest.raises(ValueError, match="超出 K 线范围"):
            backtest_fixed_hold(signal, bars, hold_bars=5)
        # backtest_sl_tp 入口（同源 _find_start_idx，P1-6 补充覆盖）
        with pytest.raises(ValueError, match="超出 K 线范围"):
            backtest_sl_tp(signal, bars, max_hold=20)

    def test_first_seen_defaults_to_timestamp_no_lookahead(self):
        """B2: BacktestSignal 不传 first_seen_timestamp 时回退到 timestamp。

        避免默认 0.0 导致 _find_start_idx 命中数据集起点（look-ahead bias）。
        信号 timestamp 对应 bars[3]，回测应从 bars[3] 起算而非 bars[0]。
        """
        bars = _make_bars(start_price=100, step=1, n=10)
        # bars[3].time = 1700000000 + 3*3600 = 17000010800
        ts = float(bars[3].time)
        signal = BacktestSignal(
            signal_id="s1",
            index=3,
            timestamp=ts,
            direction="long",
            source="test",
            score=75.0,
            pattern_type="",
            entry_price=103.0,
            stop_loss_hint=None,
            target_hint=None,
            is_valid=True,
            is_tradable=True,
            # 不传 first_seen_timestamp，应回退到 timestamp
        )
        # 回退生效
        assert signal.first_seen_timestamp == ts
        # 回测从 bars[3] 起算（start_idx=3, exit_idx=8）
        result = backtest_fixed_hold(signal, bars, hold_bars=5)
        assert result is not None
        assert result.exit_price == bars[8].close  # 108.0，非 bars[5].close=105.0


# ---------------------------------------------------------------------------
# P6-3: SL/TP 触发回测
# ---------------------------------------------------------------------------


class TestSlTpBacktest:
    def test_long_stop_loss_triggered(self):
        """LONG 信号，价格跌破 stop_loss → 止损退出。"""
        # close 恒为 100，low 持续下探：99, 98, 97, 96, 95(<=SL)
        bars = [
            BacktestBar(
                time=1700000000 + i * 3600, open=100, high=102, low=99 - i, close=99, volume=1000
            )
            for i in range(5)
        ]
        signal = _make_signal(direction="long", entry_price=100.0, stop_loss=95.0, target=110.0)
        result = backtest_sl_tp(signal, bars, max_hold=20)
        assert result is not None
        assert result.exit_reason == "stop_loss"
        assert result.is_win is False
        assert result.exit_price == 95.0

    def test_long_take_profit_triggered(self):
        """LONG 信号，价格涨破 target → 止盈退出。"""
        # high 持续上探：105,107,109,111(>=TP=110)
        bars = [
            BacktestBar(
                time=1700000000 + i * 3600,
                open=100,
                high=105 + i * 2,
                low=99,
                close=104 + i * 2,
                volume=1000,
            )
            for i in range(5)
        ]
        signal = _make_signal(direction="long", entry_price=100.0, stop_loss=95.0, target=110.0)
        result = backtest_sl_tp(signal, bars, max_hold=20)
        assert result is not None
        assert result.exit_reason == "take_profit"
        assert result.is_win is True
        assert result.exit_price == 110.0

    def test_no_sl_tp_falls_back_to_max_hold(self):
        """无 stop_loss/target_hint 时，持有到 max_hold 后平仓。"""
        bars = _make_bars(start_price=100, step=0, n=15)
        signal = _make_signal(entry_price=100.0, stop_loss=None, target=None)
        result = backtest_sl_tp(signal, bars, max_hold=10)
        assert result is not None
        assert result.exit_reason == "hold_expired"
        assert result.hold_bars == 10

    def test_short_stop_loss_triggered(self):
        """SHORT 信号，价格涨破 stop_loss → 止损退出。"""
        # high 持续上探：105,107,109,111(>=SL=110)
        bars = [
            BacktestBar(
                time=1700000000 + i * 3600,
                open=100,
                high=105 + i * 2,
                low=99,
                close=100,
                volume=1000,
            )
            for i in range(5)
        ]
        signal = _make_signal(
            signal_id="ssl", direction="short", entry_price=100.0, stop_loss=110.0, target=90.0
        )
        result = backtest_sl_tp(signal, bars, max_hold=20)
        assert result is not None
        assert result.exit_reason == "stop_loss"
        assert result.is_win is False
        assert result.exit_price == 110.0


# ---------------------------------------------------------------------------
# P6-4: 统计聚合
# ---------------------------------------------------------------------------


class TestAggregateStats:
    def test_basic_aggregation(self):
        """基本聚合：胜率/平均收益/盈亏比/期望值。"""
        results = [
            BacktestResult("s1", "long", 100, 110, 0.10, True, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s2", "long", 100, 95, -0.05, False, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s3", "long", 100, 120, 0.20, True, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s4", "long", 100, 90, -0.10, False, 5, "fixed_hold", "hold_expired"),
        ]
        stats = aggregate_stats(results)
        assert stats.total == 4
        assert stats.wins == 2
        assert stats.losses == 2
        assert stats.win_rate == 0.5
        assert stats.avg_pnl_pct == pytest.approx(0.0375, rel=1e-4)
        assert stats.avg_win_pct == pytest.approx(0.15, rel=1e-4)
        assert stats.avg_loss_pct == pytest.approx(-0.075, rel=1e-4)
        # profit_loss_ratio = avg_win / |avg_loss| = 0.15 / 0.075 = 2.0
        assert stats.profit_loss_ratio == pytest.approx(2.0, rel=1e-2)

    def test_empty_results_returns_zeros(self):
        """空结果列表返回全零统计。"""
        stats = aggregate_stats([])
        assert stats.total == 0
        assert stats.win_rate == 0.0
        assert stats.profit_loss_ratio == 0.0

    def test_all_wins_pl_ratio_inf(self):
        """全部盈利时 profit_loss_ratio 为 inf。"""
        results = [
            BacktestResult("s1", "long", 100, 110, 0.10, True, 5, "fixed_hold", "hold_expired"),
        ]
        stats = aggregate_stats(results)
        assert stats.profit_loss_ratio == float("inf")

    def test_aggregate_by_score_tier(self):
        """按 score 分层统计（>=VALID valid / TRADABLE-VALID tradable / <TRADABLE weak）。

        tier 名称由 VALID_THRESHOLD/TRADABLE_THRESHOLD 动态生成，避免硬编码 70/50。
        """
        valid_key = f"valid(>={VALID_THRESHOLD:g})"
        tradable_key = f"tradable({TRADABLE_THRESHOLD:g}-{VALID_THRESHOLD:g})"
        weak_key = f"weak(<{TRADABLE_THRESHOLD:g})"
        signals = [
            _make_signal(signal_id="s1", score=80),
            _make_signal(signal_id="s2", score=60),
            _make_signal(signal_id="s3", score=40),
        ]
        results = [
            BacktestResult("s1", "long", 100, 110, 0.10, True, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s2", "long", 100, 95, -0.05, False, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s3", "long", 100, 105, 0.05, True, 5, "fixed_hold", "hold_expired"),
        ]
        tiers = aggregate_by_score_tier(results, signals)
        assert valid_key in tiers
        assert tradable_key in tiers
        assert weak_key in tiers
        assert tiers[valid_key].total == 1
        assert tiers[valid_key].wins == 1
        assert tiers[tradable_key].total == 1
        assert tiers[weak_key].total == 1

    def test_aggregate_by_pattern_type(self):
        """按 pattern_type 分组统计。"""
        signals = [
            _make_signal(signal_id="s1", pattern_type="double_bottom"),
            _make_signal(signal_id="s2", pattern_type="double_bottom"),
            _make_signal(signal_id="s3", pattern_type="head_shoulder_bottom"),
        ]
        results = [
            BacktestResult("s1", "long", 100, 110, 0.10, True, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s2", "long", 100, 95, -0.05, False, 5, "fixed_hold", "hold_expired"),
            BacktestResult("s3", "long", 100, 120, 0.20, True, 5, "fixed_hold", "hold_expired"),
        ]
        by_type = aggregate_by_pattern_type(results, signals)
        assert "double_bottom" in by_type
        assert "head_shoulder_bottom" in by_type
        assert by_type["double_bottom"].total == 2
        assert by_type["head_shoulder_bottom"].wins == 1

    def test_aggregate_by_pattern_type_unknown_signal_skipped(self):
        """results 中的 signal_id 在 signals 中找不到时跳过。"""
        signals = [_make_signal(signal_id="s1")]
        results = [
            BacktestResult("sX", "long", 100, 110, 0.10, True, 5, "fixed_hold", "hold_expired"),
        ]
        by_type = aggregate_by_pattern_type(results, signals)
        assert by_type == {}
