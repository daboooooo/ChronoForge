"""循环导入与依赖方向防护测试。

依据 analysis-engine plan §9.1.4:确保 marketdata / indicators / structure /
patterns / signals / analyzer 之间无循环依赖,依赖方向严格单向无环:
``marketdata → indicators → structure → patterns → signals → analyzer``。
"""

from __future__ import annotations

import importlib
import sys

# 各模块的全部子模块清单
MODULE_GROUPS: dict[str, list[str]] = {
    "marketdata": [
        "kline_analysis.exceptions",
        "kline_analysis.marketdata.models",
        "kline_analysis.marketdata.market_profile",
        "kline_analysis.marketdata.bar_array",
        "kline_analysis.marketdata.validator",
        "kline_analysis.marketdata.merger",
        "kline_analysis.marketdata.aggregator",
        "kline_analysis.marketdata.adjustment",
        "kline_analysis.marketdata.source",
        "kline_analysis.marketdata.adapters.crypto",
        "kline_analysis.marketdata.cache",
    ],
    "indicators": [
        "kline_analysis.indicators.base",
        "kline_analysis.indicators._numba",
        "kline_analysis.indicators.atr",
        "kline_analysis.indicators.ema",
        "kline_analysis.indicators.vegas",
    ],
    "structure": [
        "kline_analysis.structure.models",
        "kline_analysis.structure.protocols",
        "kline_analysis.structure._numba",
        "kline_analysis.structure.scanner",
        "kline_analysis.structure.segment",
        "kline_analysis.structure.envelope",
    ],
    "patterns": [
        "kline_analysis.patterns.models",
        "kline_analysis.patterns.context",
        "kline_analysis.patterns.registry",
        "kline_analysis.patterns.dispatcher",
        "kline_analysis.patterns.candle",
        "kline_analysis.patterns._common",
        # ZigZag 子模块
        "kline_analysis.patterns.zigzag._common",
        "kline_analysis.patterns.zigzag.head_shoulder",
        "kline_analysis.patterns.zigzag.double_top_bottom",
        "kline_analysis.patterns.zigzag.dow_reversal",
        "kline_analysis.patterns.zigzag.envelope_convergence",
        "kline_analysis.patterns.zigzag.envelope_breakout",
        "kline_analysis.patterns.zigzag.envelope_divergence",
    ],
    "signals": [
        "kline_analysis.signals.models",
        "kline_analysis.signals.protocols",
        "kline_analysis.signals.state",
        "kline_analysis.signals.breakout",
        "kline_analysis.signals.combiner",
        "kline_analysis.signals.generator",
        "kline_analysis.signals.resonance",
        "kline_analysis.signals.vegas",
    ],
    "analyzer": [
        "kline_analysis.analyzer.result",
        "kline_analysis.analyzer.pipeline",
        "kline_analysis.analyzer.cli",
    ],
}

# 依赖方向:每组只能依赖自身或前面的组(单向无环)
# marketdata → indicators → structure → patterns → signals → analyzer
GROUP_ORDER = ["marketdata", "indicators", "structure", "patterns", "signals", "analyzer"]


def _group_of(module_name: str) -> str | None:
    """返回模块所属的组名。"""
    for group, mods in MODULE_GROUPS.items():
        if module_name in mods:
            return group
    return None


def test_all_modules_import_clean():
    """所有 v3 模块可独立导入,无循环依赖。"""
    for _group, modules in MODULE_GROUPS.items():
        for name in modules:
            importlib.import_module(name)


def test_no_reverse_dependency():
    """依赖方向严格单向:marketdata → indicators → structure → patterns。

    每个模块只能依赖自身组或更靠前的组,不能反向依赖后面的组。
    """
    # 收集所有已加载的 v3 模块
    for mod_name in list(sys.modules.keys()):
        if not mod_name.startswith("kline_analysis."):
            continue
        mod = sys.modules.get(mod_name)
        if mod is None:
            continue

        current_group = _group_of(mod_name)
        if current_group is None:
            continue
        current_idx = GROUP_ORDER.index(current_group)

        # 检查模块 globals 中引用的其他 v3 模块
        for attr_name in dir(mod):
            attr = getattr(mod, attr_name)
            dep = getattr(attr, "__module__", None)
            if dep is None or not dep.startswith("kline_analysis."):
                continue

            dep_group = _group_of(dep)
            if dep_group is None:
                continue

            dep_idx = GROUP_ORDER.index(dep_group)
            # 允许依赖自身组或更靠前的组,禁止反向依赖
            assert dep_idx <= current_idx, (
                f"{mod_name} (group={current_group}) 反向依赖 {dep} (group={dep_group});"
                f"依赖方向应为 {' → '.join(GROUP_ORDER)}"
            )


def test_marketdata_no_upper_dependency():
    """marketdata 不应依赖 indicators/structure/patterns/signals/analyzer。"""
    _assert_no_dependency_beyond("marketdata", "marketdata")


def test_indicators_no_upper_dependency():
    """indicators 不应依赖 structure/patterns/signals/analyzer。"""
    _assert_no_dependency_beyond("indicators", "indicators")


def test_structure_no_upper_dependency():
    """structure 不应依赖 patterns/signals/analyzer。"""
    _assert_no_dependency_beyond("structure", "structure")


def test_patterns_no_upper_dependency():
    """patterns 不应依赖 signals/analyzer。"""
    _assert_no_dependency_beyond("patterns", "patterns")


def test_signals_no_upper_dependency():
    """signals 不应依赖 analyzer。"""
    _assert_no_dependency_beyond("signals", "signals")


def _assert_no_dependency_beyond(group: str, max_group: str) -> None:
    """断言 group 中的模块不依赖 max_group 之后的组。"""
    max_idx = GROUP_ORDER.index(max_group)
    forbidden = GROUP_ORDER[max_idx + 1:]

    for mod_name in MODULE_GROUPS.get(group, []):
        mod = sys.modules.get(mod_name)
        if mod is None:
            continue
        for attr_name in dir(mod):
            attr = getattr(mod, attr_name)
            dep = getattr(attr, "__module__", None)
            if dep is None or not dep.startswith("kline_analysis."):
                continue
            dep_group = _group_of(dep)
            if dep_group is None:
                continue
            assert dep_group not in forbidden, (
                f"{mod_name} (group={group}) 依赖了 {dep} (group={dep_group}),"
                f"禁止依赖 {forbidden}"
            )
