"""analyzer.cli 测试。

依据 analysis-engine plan §Task 22 验收标准：
- 使用标准库 argparse，支持 --symbol / --timeframe / --start / --end 参数。
- 构造 AnalysisPipeline 并调用 run，输出 AnalysisResult 摘要。
- 不引入 Click/Typer。

测试覆盖：
- format_result 输出格式
- _parse_args 参数解析
- _parse_datetime 日期时间解析
- main 成功/失败路径
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from kline_analysis.analyzer.cli import (
    _parse_args,
    _parse_datetime,
    create_default_pipeline,
    format_result,
    main,
)
from kline_analysis.analyzer.pipeline import AnalysisPipeline
from kline_analysis.analyzer.result import AnalysisResult
from kline_analysis.exceptions import ConfigError
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Market, Timeframe

# ---------------------------------------------------------------------------
# 内存数据源（与 test_pipeline.py 一致）
# ---------------------------------------------------------------------------


class _InMemoryDataSource:
    """内存数据源：预存 K 线列表，按时间区间切片返回。"""

    def __init__(self, bars: list[Bar]) -> None:
        self._bars = bars

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        filtered = [b for b in self._bars if start <= b.timestamp < end]
        return BarArray.from_bars(filtered)

    def list_symbols(self, market: Market) -> list[str]:
        return ["TEST"]

    def fetch_corporate_actions(self, symbol: str, start: datetime, end: datetime) -> list:
        return []


def _make_synthetic_bars(n: int = 60, base_price: float = 100.0) -> list[Bar]:
    """构造 n 根合成 K 线（与 test_pipeline.py 一致）。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        osc = 10.0 * (i % 20 - 10) / 10.0
        close = base_price + osc
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=close + 2.0,
                low=close - 2.0,
                close=close,
                volume=1000.0 + i * 10,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


# ---------------------------------------------------------------------------
# format_result 测试
# ---------------------------------------------------------------------------


class TestFormatResult:
    def test_format_result_contains_key_sections(self):
        """format_result 输出包含关键段落。"""
        bars = BarArray.from_bars(_make_synthetic_bars(10))
        result = AnalysisResult(
            bars=bars,
            indicators=None,
            reversal_points=[],
            segments=[],
            envelopes=[],
            patterns=[],
            signals=[],
        )
        output = format_result(result)
        assert "Kline Analysis Result" in output
        assert "Bars:" in output
        assert "Reversal Points:" in output
        assert "Segments:" in output
        assert "Envelopes:" in output
        assert "Patterns:" in output
        assert "Signals:" in output

    def test_format_result_counts_correct(self):
        """format_result 输出的计数值正确。"""
        bars = BarArray.from_bars(_make_synthetic_bars(30))
        result = AnalysisResult(
            bars=bars,
            indicators=None,
            reversal_points=[],
            segments=[],
            envelopes=[],
            patterns=[],
            signals=[],
        )
        output = format_result(result)
        assert "Bars:            30" in output
        assert "Reversal Points: 0" in output
        assert "Patterns:        0" in output
        assert "Signals:         0" in output

    def test_format_result_empty_result(self):
        """空 AnalysisResult 也能格式化输出。"""
        bars = BarArray.from_bars([])
        result = AnalysisResult(
            bars=bars,
            indicators=None,
            reversal_points=[],
            segments=[],
            envelopes=[],
            patterns=[],
            signals=[],
        )
        output = format_result(result)
        assert "Bars:            0" in output


# ---------------------------------------------------------------------------
# _parse_args 测试
# ---------------------------------------------------------------------------


class TestParseArgs:
    def test_default_values(self):
        """默认参数：symbol=BTCUSDT, timeframe=1h。"""
        args = _parse_args([])
        assert args.symbol == "BTCUSDT"
        assert args.timeframe == "1h"
        assert args.start is None
        assert args.end is None
        assert args.realtime is False

    def test_custom_symbol(self):
        """--symbol 参数解析。"""
        args = _parse_args(["--symbol", "ETHUSDT"])
        assert args.symbol == "ETHUSDT"

    def test_custom_timeframe(self):
        """--timeframe 参数解析。"""
        args = _parse_args(["--timeframe", "4h"])
        assert args.timeframe == "4h"

    def test_start_end(self):
        """--start / --end 参数解析。"""
        args = _parse_args(
            [
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ]
        )
        assert args.start == "2026-01-01"
        assert args.end == "2026-01-31"

    def test_realtime_flag(self):
        """--realtime 标志解析。"""
        args = _parse_args(["--realtime"])
        assert args.realtime is True

    def test_no_realtime_flag_default_false(self):
        """未指定 --realtime 时默认为 False。"""
        args = _parse_args([])
        assert args.realtime is False

    def test_multi_timeframe_flag(self):
        """--multi-timeframe 标志解析。"""
        args = _parse_args(["--multi-timeframe"])
        assert args.multi_timeframe is True

    def test_no_multi_timeframe_flag_default_false(self):
        """未指定 --multi-timeframe 时默认为 False。"""
        args = _parse_args([])
        assert args.multi_timeframe is False

    def test_pattern_type_filter(self):
        """--pattern-type 参数应解析为字符串。"""
        args = _parse_args(["--symbol", "BTCUSDT", "--pattern-type", "head_shoulder_top"])
        assert args.pattern_type == "head_shoulder_top"

    def test_min_score_filter(self):
        """--min-score 参数应解析为 float。"""
        args = _parse_args(["--symbol", "BTCUSDT", "--min-score", "0.7"])
        assert args.min_score == 0.7

    def test_filters_default_none(self):
        """过滤参数默认为 None（不过滤）。"""
        args = _parse_args(["--symbol", "BTCUSDT"])
        assert args.pattern_type is None
        assert args.min_score is None

    def test_replay_flag(self):
        """--replay 标志解析为 True。"""
        args = _parse_args(["--replay"])
        assert args.replay is True

    def test_replay_default_false(self):
        """未指定 --replay 时默认为 False。"""
        args = _parse_args([])
        assert args.replay is False

    def test_store_parameter(self):
        """--store 参数解析为字符串路径。"""
        args = _parse_args(["--store", "/tmp/test.db"])
        assert args.store == "/tmp/test.db"

    def test_store_default_none(self):
        """未指定 --store 时默认为 None。"""
        args = _parse_args([])
        assert args.store is None

    def test_orders_parameter(self):
        """--orders 参数解析为整数列表。"""
        args = _parse_args(["--orders", "5", "9", "13"])
        assert args.orders == [5, 9, 13]

    def test_orders_default(self):
        """--orders 默认为 [5, 9, 13]。"""
        args = _parse_args([])
        assert args.orders == [5, 9, 13]


# ---------------------------------------------------------------------------
# _parse_datetime 测试
# ---------------------------------------------------------------------------


class TestParseDatetime:
    def test_parse_date_only(self):
        """YYYY-MM-DD 格式解析，返回 UTC 时区感知 datetime。"""
        dt = _parse_datetime("2026-01-15")
        assert dt == datetime(2026, 1, 15, tzinfo=UTC)
        assert dt.tzinfo is not None

    def test_parse_datetime_full(self):
        """YYYY-MM-DDTHH:MM:SS 格式解析，返回 UTC 时区感知 datetime。"""
        dt = _parse_datetime("2026-01-15T10:30:00")
        assert dt == datetime(2026, 1, 15, 10, 30, 0, tzinfo=UTC)
        assert dt.tzinfo is not None

    def test_parse_none_with_default(self):
        """None 输入返回 default。"""
        default = datetime(2026, 1, 1, tzinfo=UTC)
        dt = _parse_datetime(None, default=default)
        assert dt == default

    def test_parse_none_without_default_raises(self):
        """None 输入且无 default 抛 ConfigError。"""
        with pytest.raises(ConfigError):
            _parse_datetime(None)

    def test_parse_invalid_format_raises(self):
        """非法格式抛 ConfigError。"""
        with pytest.raises(ConfigError):
            _parse_datetime("2026/01/15")

    def test_parse_invalid_date_raises(self):
        """非法日期抛 ConfigError。"""
        with pytest.raises(ConfigError):
            _parse_datetime("2026-13-45")


# ---------------------------------------------------------------------------
# main 测试
# ---------------------------------------------------------------------------


class TestMainSuccess:
    def test_main_returns_zero_on_success(self, capsys):
        """成功分析返回 0。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        # 用 create_default_pipeline 作为工厂（注入 marketdata）
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ],
            marketdata=marketdata,
        )
        assert rc == 0

    def test_main_prints_summary_on_success(self, capsys):
        """成功分析输出摘要。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ],
            marketdata=marketdata,
        )
        captured = capsys.readouterr()
        assert rc == 0
        assert "Kline Analysis Result" in captured.out
        assert "Bars:" in captured.out

    def test_main_with_realtime_flag(self, capsys):
        """--realtime 标志可启用实时模式。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--realtime",
            ],
            marketdata=marketdata,
        )
        assert rc == 0


class TestMainFailure:
    def test_main_no_marketdata_returns_one(self, capsys):
        """未提供数据源返回 1。"""
        rc = main(
            ["--symbol", "TEST", "--timeframe", "1h"],
            marketdata=None,
        )
        assert rc == 1
        captured = capsys.readouterr()
        assert "no data source" in captured.err

    def test_main_invalid_timeframe_returns_one(self, capsys):
        """非法 timeframe 返回 1。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "invalid",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ],
            marketdata=marketdata,
        )
        assert rc == 1
        captured = capsys.readouterr()
        assert "invalid timeframe" in captured.err

    def test_main_analysis_failure_returns_one(self, capsys):
        """业务异常（KlineAnalysisError）返回 1 并打印 'analysis failed'。"""
        from kline_analysis.exceptions import ConfigError

        def failing_factory(marketdata, is_realtime=False):
            class _FailingPipeline:
                def run(self, *args, **kwargs):
                    raise ConfigError("simulated business failure")

            return _FailingPipeline()

        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ],
            marketdata=marketdata,
            pipeline_factory=failing_factory,
        )
        assert rc == 1
        captured = capsys.readouterr()
        assert "analysis failed" in captured.err

    def test_main_unexpected_failure_returns_one(self, capsys):
        """未预期异常（非 KlineAnalysisError）返回 1 并打印 'unexpected failure'。"""

        def failing_factory(marketdata, is_realtime=False):
            class _FailingPipeline:
                def run(self, *args, **kwargs):
                    raise RuntimeError("simulated runtime failure")

            return _FailingPipeline()

        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
            ],
            marketdata=marketdata,
            pipeline_factory=failing_factory,
        )
        assert rc == 1
        captured = capsys.readouterr()
        assert "unexpected failure" in captured.err


class TestCreateDefaultPipeline:
    def test_create_default_pipeline_returns_pipeline(self):
        """create_default_pipeline 返回 AnalysisPipeline 实例。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        assert isinstance(pipeline, AnalysisPipeline)

    def test_create_default_pipeline_realtime(self):
        """create_default_pipeline 支持 realtime 标志。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=True)
        assert isinstance(pipeline, AnalysisPipeline)
        # 实时模式标志应传递到下游组件（scanner / config）
        assert pipeline._scanner.is_realtime is True
        assert pipeline._config.is_realtime is True

    # ------------------------------------------------------------------
    # P0-A1 / T14: 运行时验证 Phase 2 组件注入（替代纯源码文本检查）
    # ------------------------------------------------------------------

    def test_pipeline_injects_vegas_generator(self):
        """A1: create_default_pipeline 必须注入 vegas_generator。

        运行时验证 SignalGenerator._vegas_generator 非 None，
        避免 Vegas A/B/C 信号无法生成。
        """
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        assert pipeline._signal_generator._vegas_generator is not None, (
            "create_default_pipeline 应注入 VegasSignalGenerator，否则 Vegas A/B/C 信号无法生成"
        )

    def test_pipeline_injects_state_manager(self):
        """M11 运行时验证: state_manager 非 None。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        assert pipeline._signal_generator._state_manager is not None, (
            "create_default_pipeline 应注入 PatternStateManager"
        )

    def test_pipeline_injects_false_breakout_detector(self):
        """M11 运行时验证: false_breakout_detector 非 None。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        assert pipeline._signal_generator._false_breakout_detector is not None, (
            "create_default_pipeline 应注入 FalseBreakoutDetector"
        )


# ---------------------------------------------------------------------------
# Task 8: --replay / --store / --orders 集成测试
# ---------------------------------------------------------------------------


class TestCliReplayStoreIntegration:
    """Task 8: 回放 + SQLite 持久化 CLI 集成。"""

    def test_main_replay_mode_prints_replay_summary(self, capsys, tmp_path):
        """--replay 启用回放模式，输出 "Replay Result" 摘要。"""
        # 用 200 根 K 线保证 scanner 能识别反转点（order=5 需 n>=11）
        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--replay",
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        captured = capsys.readouterr()
        assert "Replay Result" in captured.out
        assert "Patterns:" in captured.out

    def test_main_store_mode_creates_sqlite_file(self, capsys, tmp_path):
        """--store PATH 隐含 --replay，创建 SQLite 文件并写入形态。"""
        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        db_path = tmp_path / "test_patterns.db"
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--store",
                str(db_path),
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        assert db_path.exists()
        captured = capsys.readouterr()
        assert "Stored" in captured.out
        assert "patterns" in captured.out

    def test_main_store_mode_data_queryable(self, capsys, tmp_path):
        """--store 写入的数据可通过 PatternStore 查询。"""
        from kline_analysis.analyzer.storage import PatternStore

        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        db_path = tmp_path / "test_patterns.db"
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--store",
                str(db_path),
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0

        # 重新打开数据库查询
        with PatternStore(db_path) as store:
            patterns = store.query_patterns(symbol="TEST", timeframe="1h")
            assert len(patterns) > 0
            # 所有形态应带 first_seen_index（>= end_index + order）
            for row in patterns:
                assert row["first_seen_index"] >= 0
                assert row["symbol"] == "TEST"
                assert row["timeframe"] == "1h"
            # runs 表应有元数据
            runs = store.query_runs(symbol="TEST", timeframe="1h")
            assert len(runs) == 1
            assert runs[0]["bar_count"] == 200

    def test_main_replay_with_pattern_type_filter(self, capsys, tmp_path):
        """--replay + --pattern-type 过滤回放结果。"""
        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--replay",
                "--orders",
                "5",
                "--pattern-type",
                "nonexistent_type",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        captured = capsys.readouterr()
        # 过滤后无匹配，应输出 0 个形态
        assert "Patterns:        0" in captured.out

    def test_main_store_with_min_score_filter(self, capsys, tmp_path):
        """--store + --min-score 仅持久化高分形态。"""
        from kline_analysis.analyzer.storage import PatternStore

        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        db_path = tmp_path / "test_patterns.db"

        # 先无过滤写入
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--store",
                str(db_path),
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        with PatternStore(db_path) as store:
            total_patterns = store.count_patterns("TEST", "1h")
        assert total_patterns > 0

        # 用极高 min-score 写入另一数据库，应只有少量或无形态
        db_path_high = tmp_path / "test_patterns_high.db"
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--store",
                str(db_path_high),
                "--orders",
                "5",
                "--min-score",
                "0.99",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        with PatternStore(db_path_high) as store:
            high_patterns = store.count_patterns("TEST", "1h")
        assert high_patterns <= total_patterns

    def test_pipeline_properties_expose_replay_deps(self):
        """AnalysisPipeline 只读属性暴露 scanner/dispatcher/config/profile 供 ReplayEngine 复用。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        # 只读属性应可访问
        assert pipeline.scanner is pipeline._scanner
        assert pipeline.dispatcher is pipeline._dispatcher
        assert pipeline.config is pipeline._config
        assert pipeline.market_profile is pipeline._market_profile
        # bars 属性在 run 之前为 None
        assert pipeline.bars is None


# ---------------------------------------------------------------------------
# Task 10: --adaptive CLI 集成测试
# ---------------------------------------------------------------------------


class TestAdaptiveFlagParsing:
    """--adaptive 参数解析。"""

    def test_adaptive_flag_default_false(self):
        """未指定 --adaptive 时默认为 False。"""
        args = _parse_args([])
        assert args.adaptive is False

    def test_adaptive_flag_true(self):
        """--adaptive 标志解析为 True。"""
        args = _parse_args(["--adaptive"])
        assert args.adaptive is True

    def test_adaptive_with_other_flags(self):
        """--adaptive 与其他标志组合解析正确。"""
        args = _parse_args(
            [
                "--symbol",
                "BTCUSDT",
                "--timeframe",
                "1d",
                "--adaptive",
                "--replay",
            ]
        )
        assert args.adaptive is True
        assert args.replay is True
        assert args.symbol == "BTCUSDT"
        assert args.timeframe == "1d"


class TestCreateDefaultPipelineAdaptive:
    """create_default_pipeline 接受 adaptive_config 参数。"""

    def test_adaptive_config_none_uses_default(self):
        """adaptive_config=None 时使用默认 PatternConfig。"""
        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        pipeline = create_default_pipeline(marketdata, is_realtime=False)
        # 默认历史模式 hs_max_time_span = 500
        assert pipeline.config.hs_max_time_span == 500
        assert pipeline.config.is_realtime is False

    def test_adaptive_config_uses_historical_pattern_config(self):
        """提供 adaptive_config 时按 is_realtime 选择 historical PatternConfig。"""
        from kline_analysis.patterns.adaptive import AdaptiveConfig
        from kline_analysis.patterns.context import PatternConfig

        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        adaptive_cfg = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.04,
            timeframe="1d",
            is_realtime=False,
        )
        pipeline = create_default_pipeline(
            marketdata,
            is_realtime=False,
            adaptive_config=adaptive_cfg,
        )
        # PatternConfig 与 historical base 完全一致（自适应仅影响突破确认参数）
        assert pipeline.config == PatternConfig.historical()

    def test_adaptive_config_injects_breakout_params(self):
        """提供 adaptive_config 时注入 BreakoutConfirmator 自适应参数。"""
        from kline_analysis.patterns.adaptive import AdaptiveConfig

        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        adaptive_cfg = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.06,
            timeframe="1h",
            is_realtime=False,
        )
        pipeline = create_default_pipeline(
            marketdata,
            is_realtime=False,
            adaptive_config=adaptive_cfg,
        )
        # BreakoutConfirmator 内部参数应为自适应值
        confirmator = pipeline._signal_generator._confirmator
        assert confirmator._magnitude_pct == pytest.approx(adaptive_cfg.magnitude_pct)
        assert confirmator._hold_days == adaptive_cfg.hold_days
        assert confirmator._volume_ratio == pytest.approx(adaptive_cfg.volume_ratio)

    def test_adaptive_config_realtime_mode(self):
        """adaptive_config.is_realtime=True 时 pipeline 为实时模式。"""
        from kline_analysis.patterns.adaptive import AdaptiveConfig

        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        adaptive_cfg = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.02,
            timeframe="1h",
            is_realtime=True,
        )
        pipeline = create_default_pipeline(
            marketdata,
            is_realtime=False,
            adaptive_config=adaptive_cfg,
        )
        # adaptive_config.is_realtime 覆盖传入的 is_realtime
        assert pipeline.config.is_realtime is True
        assert pipeline.scanner.is_realtime is True

    def test_adaptive_config_preserves_base_hs_fields(self):
        """adaptive_config 不覆盖 base PatternConfig 的 hs_* 字段。"""
        from kline_analysis.patterns.adaptive import AdaptiveConfig
        from kline_analysis.patterns.context import PatternConfig

        bars = _make_synthetic_bars(10)
        marketdata = _InMemoryDataSource(bars)
        adaptive_cfg = AdaptiveConfig.from_atr_ratio(
            atr_ratio=0.04,
            timeframe="1d",
            is_realtime=False,
        )
        pipeline = create_default_pipeline(
            marketdata,
            is_realtime=False,
            adaptive_config=adaptive_cfg,
        )
        base = PatternConfig.historical()
        # hs_* 字段应保留 base 值
        assert pipeline.config.hs_max_time_span == base.hs_max_time_span
        assert pipeline.config.hs_pole_order == base.hs_pole_order
        assert pipeline.config.dt_max_time_span == base.dt_max_time_span


class TestCliAdaptiveIntegration:
    """--adaptive CLI 端到端集成。"""

    def test_main_adaptive_returns_zero(self, capsys):
        """--adaptive 模式成功分析返回 0。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--adaptive",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        captured = capsys.readouterr()
        assert "Kline Analysis Result" in captured.out

    def test_main_adaptive_prints_summary(self, capsys):
        """--adaptive 模式输出标准摘要。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--adaptive",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        captured = capsys.readouterr()
        assert "Bars:" in captured.out
        assert "Patterns:" in captured.out

    def test_main_adaptive_with_replay(self, capsys):
        """--adaptive + --replay 组合模式工作正常。"""
        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--adaptive",
                "--replay",
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        captured = capsys.readouterr()
        assert "Replay Result" in captured.out

    def test_main_adaptive_with_store(self, capsys, tmp_path):
        """--adaptive + --store 组合模式持久化自适应识别结果。"""

        bars = _make_synthetic_bars(200)
        marketdata = _InMemoryDataSource(bars)
        db_path = tmp_path / "adaptive_patterns.db"
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-02-15",
                "--adaptive",
                "--store",
                str(db_path),
                "--orders",
                "5",
            ],
            marketdata=marketdata,
        )
        assert rc == 0
        assert db_path.exists()
        captured = capsys.readouterr()
        assert "Stored" in captured.out

    def test_main_adaptive_realtime_mode(self, capsys):
        """--adaptive + --realtime 组合模式工作正常。"""
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--adaptive",
                "--realtime",
            ],
            marketdata=marketdata,
        )
        assert rc == 0

    def test_main_adaptive_empty_data_fallback(self, capsys):
        """--adaptive 模式下数据为空时 fallback 到 0.0 波动率（最严阈值）。"""
        # 空数据源：fetch_bars 返回空 BarArray
        marketdata = _InMemoryDataSource([])
        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--adaptive",
            ],
            marketdata=marketdata,
        )
        # 空数据应正常返回 0（不崩溃），输出空结果摘要
        assert rc == 0
        captured = capsys.readouterr()
        assert "Bars:            0" in captured.out

    def test_adaptive_does_not_break_pipeline_factory_injection(self, capsys):
        """--adaptive 不影响 pipeline_factory 测试注入（adaptive 仅在无注入时生效）。"""
        # 提供自定义 pipeline_factory 时，--adaptive 应被忽略（不预扫描 ATR）
        bars = _make_synthetic_bars(60)
        marketdata = _InMemoryDataSource(bars)

        factory_called = [False]

        def tracking_factory(md, is_realtime=False):
            factory_called[0] = True
            return create_default_pipeline(md, is_realtime=is_realtime)

        rc = main(
            [
                "--symbol",
                "TEST",
                "--timeframe",
                "1h",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-31",
                "--adaptive",
            ],
            marketdata=marketdata,
            pipeline_factory=tracking_factory,
        )
        assert rc == 0
        assert factory_called[0] is True
