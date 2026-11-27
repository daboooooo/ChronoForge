"""CLI 入口：argparse 解析参数 → 构造 AnalysisPipeline → run → 输出摘要。

依据 architecture.md §4.6 与 analysis-engine plan §5.6 / Task 22。

使用标准库 ``argparse``，不引入 Click/Typer（v3.1 基础设施最小化）。
支持 ``--symbol`` / ``--timeframe`` / ``--start`` / ``--end`` 参数。
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..marketdata.models import Timeframe
    from ..marketdata.source import DataSource
    from ..patterns.adaptive import AdaptiveConfig
    from ..patterns.context import PatternConfig
    from .pipeline import AnalysisPipeline
    from .replay import ReplayPattern
    from .result import AnalysisResult


# ---------------------------------------------------------------------------
# 结果格式化
# ---------------------------------------------------------------------------


def _apply_filters(result: AnalysisResult, args: argparse.Namespace) -> AnalysisResult:
    """按 CLI 参数（``--pattern-type`` / ``--min-score``）过滤形态与信号。

    Args:
        result: 原始分析结果。
        args: 已解析的 CLI 参数。

    Returns:
        过滤后的 ``AnalysisResult``（frozen dataclass，用 ``replace`` 构造新实例）。
        若无过滤参数则原样返回。
    """
    if not args.pattern_type and args.min_score is None:
        return result
    from dataclasses import replace

    patterns = result.patterns
    if args.pattern_type:
        patterns = [p for p in patterns if p.type == args.pattern_type]
    if args.min_score is not None:
        patterns = [p for p in patterns if p.total_score >= args.min_score]
    # 信号与形态关联：过滤掉无对应形态的信号
    pattern_types = {p.type for p in patterns}
    signals = (
        [s for s in result.signals if s.pattern_type in pattern_types]
        if args.pattern_type
        else result.signals
    )
    return replace(result, patterns=patterns, signals=signals)


def format_result(result: AnalysisResult) -> str:
    """将 ``AnalysisResult`` 格式化为人类可读摘要。

    输出包含：K 线数、反转点数、形态数（按方向）、信号数（按方向）。
    """

    n_bars = len(result.bars)
    n_reversals = len(result.reversal_points)
    n_segments = len(result.segments)
    n_envelopes = len(result.envelopes)
    n_patterns = len(result.patterns)
    n_signals = len(result.signals)

    # 按方向统计形态
    patterns_by_dir = {"LONG": 0, "SHORT": 0, "NEUTRAL": 0}
    for p in result.patterns:
        key = p.direction.value.upper()
        patterns_by_dir[key] = patterns_by_dir.get(key, 0) + 1

    # 按方向统计信号
    signals_by_dir = {"LONG": 0, "SHORT": 0, "NEUTRAL": 0}
    for s in result.signals:
        key = s.direction.value.upper()
        signals_by_dir[key] = signals_by_dir.get(key, 0) + 1

    lines = [
        "=" * 50,
        "Kline Analysis Result",
        "=" * 50,
        f"Bars:            {n_bars}",
        f"Reversal Points: {n_reversals}",
        f"Segments:        {n_segments}",
        f"Envelopes:       {n_envelopes}",
        f"Patterns:        {n_patterns} "
        f"(LONG={patterns_by_dir['LONG']}, "
        f"SHORT={patterns_by_dir['SHORT']}, "
        f"NEUTRAL={patterns_by_dir['NEUTRAL']})",
        f"Signals:         {n_signals} "
        f"(LONG={signals_by_dir['LONG']}, "
        f"SHORT={signals_by_dir['SHORT']}, "
        f"NEUTRAL={signals_by_dir['NEUTRAL']})",
        "=" * 50,
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 默认 Pipeline 工厂
# ---------------------------------------------------------------------------


def create_default_pipeline(
    marketdata: DataSource,
    is_realtime: bool = False,
    *,
    adaptive_config: AdaptiveConfig | None = None,
) -> AnalysisPipeline:
    """用默认依赖构造 ``AnalysisPipeline``。

    Args:
        marketdata: 数据源（由调用方提供，实现 ``DataSource`` Protocol）。
        is_realtime: 实时模式标志。
        adaptive_config: 可选的 ATR 自适应配置。提供时：
            - 按 ``adaptive_config.is_realtime`` 选择 ``PatternConfig`` 工厂
            - 用 ``adaptive_config.to_breakout_params()`` 构造 ``BreakoutConfirmator``
            未提供时使用默认固定参数（``PatternConfig.historical/realtime``）。

    Returns:
        配置好全部依赖的 ``AnalysisPipeline`` 实例。
    """
    from ..constants import (
        DEFAULT_ATR_MULTIPLIER,
        DEFAULT_ATR_PERIOD,
        DEFAULT_EMA_FAST_PERIOD,
        DEFAULT_EMA_SLOW_PERIOD,
    )
    from ..indicators.atr import ATR
    from ..indicators.ema import EMA
    from ..indicators.vegas import MultiVegasChannel, VegasChannel
    from ..marketdata.market_profile import MarketProfile
    from ..marketdata.models import Market
    from ..patterns.context import PatternConfig
    from ..patterns.dispatcher import ZigZagDispatcher
    from ..patterns.registry import create_default_registry
    from ..signals.breakout import BreakoutConfirmator, FalseBreakoutDetector
    from ..signals.combiner import SignalCombiner
    from ..signals.generator import SignalGenerator
    from ..signals.state import PatternStateManager
    from ..signals.vegas import VegasSignalGenerator
    from ..structure.envelope import EnvelopeFitter
    from ..structure.scanner import ZigZagScanner
    from ..structure.segment import SegmentBuilder
    from .pipeline import AnalysisPipeline

    market_profile = MarketProfile.for_market(Market.CRYPTO)

    # 自适应模式：is_realtime 以 AdaptiveConfig 为准，突破参数由其生成
    if adaptive_config is not None:
        is_realtime = adaptive_config.is_realtime
        config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()
        magnitude_pct, hold_days, volume_ratio = adaptive_config.to_breakout_params()
        confirmator = BreakoutConfirmator(
            magnitude_pct=magnitude_pct,
            hold_days=hold_days,
            volume_ratio=volume_ratio,
            adaptive_mode=True,
        )
    else:
        config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()
        confirmator = BreakoutConfirmator()

    ema_144 = EMA(period=DEFAULT_EMA_FAST_PERIOD)
    ema_169 = EMA(period=DEFAULT_EMA_SLOW_PERIOD)
    scanner = ZigZagScanner(is_realtime=is_realtime)
    return AnalysisPipeline(
        marketdata=marketdata,
        atr=ATR(period=DEFAULT_ATR_PERIOD, multiplier=DEFAULT_ATR_MULTIPLIER),
        ema_144=ema_144,
        ema_169=ema_169,
        vegas=VegasChannel(fast_ema=ema_144, slow_ema=ema_169),
        vegas_multi=MultiVegasChannel(),
        scanner=scanner,
        segment_builder=SegmentBuilder(),
        envelope_fitter=EnvelopeFitter(),
        dispatcher=ZigZagDispatcher(
            scanner=scanner,
            registry=create_default_registry(),
        ),
        signal_generator=SignalGenerator(
            confirmator=confirmator,
            combiner=SignalCombiner(),
            false_breakout_detector=FalseBreakoutDetector(),
            vegas_generator=VegasSignalGenerator(),
            state_manager=PatternStateManager(),
        ),
        market_profile=market_profile,
        config=config,
    )


# ---------------------------------------------------------------------------
# CLI 主入口
# ---------------------------------------------------------------------------


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    """解析命令行参数。"""
    parser = argparse.ArgumentParser(
        prog="kline-analysis",
        description="Kline analysis engine: indicators → structure → patterns → signals",
    )
    parser.add_argument(
        "--symbol",
        default="BTCUSDT",
        help="交易标的符号（默认: BTCUSDT）",
    )
    parser.add_argument(
        "--timeframe",
        default="1h",
        help="K 线周期（如 5m/15m/1h/4h/1d，默认: 1h）",
    )
    parser.add_argument(
        "--start",
        required=False,
        help="起始时间（UTC，格式: YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS）",
    )
    parser.add_argument(
        "--end",
        required=False,
        help="结束时间（UTC，格式: YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS）",
    )
    parser.add_argument(
        "--realtime",
        action="store_true",
        help="启用实时模式（末段反转点标记为 TENTATIVE）",
    )
    parser.add_argument(
        "--multi-timeframe",
        action="store_true",
        help="启用多周期共振模式（周/日/4H 三周期联合分析）",
    )
    parser.add_argument(
        "--pattern-type",
        type=str,
        default=None,
        help="按形态类型过滤输出（如 head_shoulder_top / double_bottom）",
    )
    parser.add_argument(
        "--min-score",
        type=float,
        default=None,
        help="按 total_score 下限过滤输出（0.0-1.0）",
    )
    parser.add_argument(
        "--replay",
        action="store_true",
        help=(
            "启用滚动回放模式（消除未来信息泄露，按反转点确认事件驱动重算）。"
            "回放产出的形态带 first_seen_index，回测/信号仅在此时刻之后生成。"
        ),
    )
    parser.add_argument(
        "--store",
        type=str,
        default=None,
        help=(
            "SQLite 数据库路径（如 /tmp/patterns.db）。"
            "指定后将回放识别结果持久化到 SQLite，支持后续按类型/评分/index 查询。"
            "隐含 --replay 模式。"
        ),
    )
    parser.add_argument(
        "--orders",
        type=int,
        nargs="+",
        default=[5, 9, 13],
        help="ZigZag 扫描窗口层级（默认 5 9 13）",
    )
    parser.add_argument(
        "--adaptive",
        action="store_true",
        default=False,
        help=(
            "启用 ATR 自适应参数（按 ATR(14)/close 波动率动态调整突破确认参数）。"
            "高波动品种放宽量能倍数，突破幅度与 ATR 联动。"
            "启用后先预扫描 K 线计算 ATR 归一化值，再注入 AdaptiveConfig 构造 pipeline。"
        ),
    )
    return parser.parse_args(argv)


def _parse_datetime(s: str | None, default: datetime | None = None) -> datetime:
    """解析日期时间字符串，支持 ``YYYY-MM-DD`` 和 ``YYYY-MM-DDTHH:MM:SS``。

    返回的 datetime 统一带 UTC 时区信息（``tzinfo=timezone.utc``），
    与 ``Bar.timestamp`` 对齐，避免 naive vs aware 比较错误。
    """
    from ..exceptions import ConfigError

    if s is None:
        if default is not None:
            return default
        raise ConfigError("datetime string is required")
    # 尝试完整 ISO 格式
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(s, fmt)
            return dt.replace(tzinfo=UTC)
        except ValueError:
            continue
    raise ConfigError(f"Cannot parse datetime: {s} (expected YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS)")


def _compute_atr_ratio(
    marketdata: DataSource,
    symbol: str,
    timeframe: Timeframe,
    start: datetime,
    end: datetime,
) -> float:
    """预扫描 K 线计算 ATR(14)/close 归一化波动率（用于 --adaptive 模式）。

    在构造 pipeline 前先拉取 K 线、计算 ATR，用 ``compute_atr_ratio`` 归一化，
    然后注入 ``AdaptiveConfig.from_atr_ratio`` 生成自适应参数。

    Args:
        marketdata: 数据源。
        symbol: 标的符号。
        timeframe: K 线周期。
        start: 起始时间。
        end: 结束时间。

    Returns:
        ATR(14) / close 归一化值。空数据或异常时返回 0.0（最严阈值），
        不阻断主流程（主分析仍会用默认参数或最严自适应参数）。
    """
    from ..constants import DEFAULT_ATR_MULTIPLIER, DEFAULT_ATR_PERIOD
    from ..indicators.atr import ATR
    from ..patterns.adaptive import compute_atr_ratio

    try:
        bars = marketdata.fetch_bars(symbol, timeframe, start, end)
        if len(bars) == 0:
            return 0.0
        atr = ATR(period=DEFAULT_ATR_PERIOD, multiplier=DEFAULT_ATR_MULTIPLIER)
        atr_result = atr.compute(bars)
        # 用 atr_raw（未乘 multiplier）更接近真实波动率
        atr_raw = atr_result.metadata.get("atr_raw", atr_result.values)
        atr_values = [float(v) for v in atr_raw]
        _, _, _, closes_arr, _, _ = bars.to_struct_arrays()
        closes = [float(c) for c in closes_arr]
        return compute_atr_ratio(atr_values, closes)
    except Exception:
        # 预扫描失败不阻断主流程，返回 0.0 使用最严阈值
        return 0.0


def main(
    argv: Sequence[str] | None = None,
    *,
    pipeline_factory: Callable[[DataSource, bool], AnalysisPipeline] | None = None,
    marketdata: DataSource | None = None,
) -> int:
    """CLI 主入口。

    Args:
        argv: 命令行参数（``None`` 则读取 ``sys.argv``）。
        pipeline_factory: 可选的 pipeline 工厂函数（用于测试注入）。
        marketdata: 可选的数据源（用于测试注入；``None`` 时报错提示需提供）。

    Returns:
        退出码：``0`` 成功，``1`` 失败。
    """
    from ..marketdata.models import Timeframe

    args = _parse_args(argv)

    # 解析时间范围（统一使用 UTC 时区感知 datetime，与 Bar.timestamp 对齐）
    now = datetime.now(UTC)
    start = _parse_datetime(args.start, default=now.replace(hour=0, minute=0, second=0))
    end = _parse_datetime(args.end, default=now)

    # 解析 timeframe
    try:
        timeframe = Timeframe(args.timeframe)
    except ValueError:
        print(f"Error: invalid timeframe '{args.timeframe}'", file=sys.stderr)
        return 1

    # 数据源
    if marketdata is None:
        print(
            "Error: no data source provided. Use marketdata parameter or configure a data adapter.",
            file=sys.stderr,
        )
        return 1

    # 构造 pipeline
    # --adaptive 模式：预扫描 K 线计算 ATR 归一化值，用闭包工厂注入 AdaptiveConfig。
    # 闭包内按 is_realtime 参数构建 AdaptiveConfig，保证 scanner/config 模式一致。
    factory: Callable[[DataSource, bool], AnalysisPipeline]
    if args.adaptive and pipeline_factory is None:
        atr_ratio = _compute_atr_ratio(marketdata, args.symbol, timeframe, start, end)

        def _adaptive_factory(md: DataSource, rt: bool) -> AnalysisPipeline:
            from ..patterns.adaptive import AdaptiveConfig

            adaptive_cfg = AdaptiveConfig.from_atr_ratio(
                atr_ratio=atr_ratio,
                timeframe=args.timeframe,
                is_realtime=rt,
            )
            return create_default_pipeline(md, rt, adaptive_config=adaptive_cfg)

        factory = _adaptive_factory
    else:
        factory = pipeline_factory or create_default_pipeline
    pipeline = factory(marketdata, args.realtime)

    # 执行分析
    from ..exceptions import KlineAnalysisError

    # --store 隐含 --replay 模式
    use_replay = args.replay or args.store is not None

    # 多周期共振模式：周/日/4H 三周期联合分析
    if args.multi_timeframe:
        from .multi_tf import MultiTimeframeAnalyzer

        pipeline_w1 = factory(marketdata, args.realtime)
        pipeline_d1 = factory(marketdata, args.realtime)
        pipeline_h4 = factory(marketdata, args.realtime)
        mta = MultiTimeframeAnalyzer(pipeline_w1, pipeline_d1, pipeline_h4)
        try:
            mtf_result = mta.run(args.symbol, start, end)
        except KlineAnalysisError as e:
            print(f"Error: analysis failed: {e}", file=sys.stderr)
            return 1
        except Exception as e:
            print(f"Error: unexpected failure: {e}", file=sys.stderr)
            return 1

        # 输出 H4 主周期结果 + 共振信息
        print(format_result(mtf_result.h4_result))
        print(
            f"\nResonance: {mtf_result.resonance_result.level.value} "
            f"(score_boost={mtf_result.resonance_result.score_boost:.2f})"
        )
        return 0

    try:
        result = pipeline.run(args.symbol, timeframe, start, end)
    except KlineAnalysisError as e:
        # 业务异常：配置错误、数据校验、形态识别等已知失败
        print(f"Error: analysis failed: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        # 兜底：未预期的运行时异常（如 numpy 内部错误）
        print(f"Error: unexpected failure: {e}", file=sys.stderr)
        return 1

    # 回放模式：用 ReplayEngine 重算并（可选）持久化
    if use_replay:
        return _run_replay_mode(pipeline, result, args)

    # 应用 CLI 过滤参数（--pattern-type / --min-score）
    result = _apply_filters(result, args)

    # 输出摘要
    print(format_result(result))
    return 0


def _run_replay_mode(
    pipeline: AnalysisPipeline,
    result: AnalysisResult,
    args: argparse.Namespace,
) -> int:
    """回放模式：用 ReplayEngine 重算形态（无未来信息泄露），可选持久化到 SQLite。

    Args:
        pipeline: 已执行 ``run`` 的 pipeline（复用其 scanner/dispatcher/config/profile）。
        result: pipeline ``run`` 返回的结果（提供 bars / indicators）。
        args: CLI 参数（需含 ``symbol`` / ``timeframe`` / ``orders`` / ``store``）。

    Returns:
        退出码：0 成功，1 失败。
    """
    from ..exceptions import KlineAnalysisError
    from .replay import ReplayEngine
    from .storage import PatternStore

    if result.indicators is None:
        print("Error: pipeline result has no indicators (empty data?)", file=sys.stderr)
        return 1

    engine = ReplayEngine(
        scanner=pipeline.scanner,
        dispatcher=pipeline.dispatcher,
        indicators=result.indicators,
        config=pipeline.config,
        market_profile=pipeline.market_profile,
    )
    orders = tuple(args.orders)
    try:
        replay_results = engine.run(result.bars, orders=orders)
    except KlineAnalysisError as e:
        print(f"Error: replay failed: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        print(f"Error: unexpected replay failure: {e}", file=sys.stderr)
        return 1

    # 应用 --pattern-type / --min-score 过滤
    filtered = replay_results
    if args.pattern_type:
        filtered = [r for r in filtered if r.pattern.type == args.pattern_type]
    if args.min_score is not None:
        filtered = [r for r in filtered if r.pattern.total_score >= args.min_score]

    # 持久化到 SQLite
    if args.store:
        try:
            with PatternStore(args.store) as store:
                n = store.store_replay_results(
                    symbol=args.symbol,
                    timeframe=args.timeframe,
                    results=filtered,
                    bar_count=len(result.bars),
                    config_hash=_compute_config_hash(pipeline.config),
                )
                # 同步批量写入信号（从 result.signals 过滤后写入）
                # 使用 store_signals 批量方法保证事务原子性
                filtered_signals = [
                    sig
                    for sig in result.signals
                    if not (args.pattern_type and sig.pattern_type != args.pattern_type)
                ]
                sig_count = store.store_signals(args.symbol, args.timeframe, filtered_signals)
            print(
                f"Stored {n} patterns + {sig_count} signals to {args.store} "
                f"(symbol={args.symbol}, timeframe={args.timeframe})"
            )
        except Exception as e:
            print(f"Error: storage failed: {e}", file=sys.stderr)
            return 1
        return 0

    # 仅回放打印（无 --store）
    print(_format_replay_summary(filtered, args.symbol, args.timeframe))
    return 0


def _format_replay_summary(
    results: list[ReplayPattern],
    symbol: str,
    timeframe: str,
) -> str:
    """格式化回放结果为人类可读摘要。"""
    n = len(results)
    by_type: dict[str, int] = {}
    by_dir = {"LONG": 0, "SHORT": 0, "NEUTRAL": 0}
    for r in results:
        by_type[r.pattern.type] = by_type.get(r.pattern.type, 0) + 1
        key = r.pattern.direction.value.upper()
        by_dir[key] = by_dir.get(key, 0) + 1

    lines = [
        "=" * 50,
        "Replay Result (no look-ahead)",
        "=" * 50,
        f"Symbol:          {symbol}",
        f"Timeframe:       {timeframe}",
        f"Patterns:        {n} "
        f"(LONG={by_dir['LONG']}, SHORT={by_dir['SHORT']}, NEUTRAL={by_dir['NEUTRAL']})",
    ]
    if by_type:
        top_types = sorted(by_type.items(), key=lambda x: -x[1])[:5]
        lines.append("Top pattern types:")
        for ptype, cnt in top_types:
            lines.append(f"  {ptype:<30} {cnt}")
    # 列出评分最高的前 5 个形态
    if results:
        top_by_score = sorted(results, key=lambda r: -r.pattern.total_score)[:5]
        lines.append("Top 5 by score:")
        for r in top_by_score:
            lines.append(
                f"  [first_seen={r.first_seen_index:>4}] "
                f"{r.pattern.type:<24} score={r.pattern.total_score:.3f} "
                f"dir={r.pattern.direction.value}"
            )
    lines.append("=" * 50)
    return "\n".join(lines)


def _compute_config_hash(config: PatternConfig) -> str:
    """生成 PatternConfig 的简短哈希（用于 runs 表去重）。"""
    import hashlib

    try:
        # PatternConfig 是 frozen dataclass，asdict 提取所有字段
        from dataclasses import asdict

        raw = repr(asdict(config)).encode("utf-8")
    except Exception:
        raw = repr(config).encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]


if __name__ == "__main__":
    sys.exit(main())
