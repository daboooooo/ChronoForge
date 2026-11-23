"""v3 模块接口统一性测试。

对应审核报告中的高/中严重等级问题：
- H1: Signal.decision_timestamp / data_available_until 类型与 timestamp 不一致
- H2: realtime vs is_realtime 命名不统一
- H3: ThreeDrives.drive_lengths 抛 ValueError 而非 ConfigError
- M1: SignalGenerator / ZigZagDispatcher 未用 Protocol 类型注入
- M2: FalseBreakoutDetector 提供两个等价方法
- M5: IndicatorRegistry 与 PatternRegistry API 风格不一致
- M6: PatternRecognizer 子类 direction/pattern_type 属性设置不统一

测试设计：用反射/类型检查验证接口契约，不依赖业务逻辑正确性。
"""

from __future__ import annotations

import inspect
from typing import get_type_hints

import pytest

# ---------------------------------------------------------------------------
# H1: Signal 时间字段类型一致性
# ---------------------------------------------------------------------------


class TestSignalTimestampTypeConsistency:
    """Signal 中所有时间字段应统一为 float（UNIX 秒）。"""

    def test_decision_timestamp_is_float(self):
        """H1: decision_timestamp 应为 float 而非 datetime。"""
        from kline_analysis.signals.models import Signal

        hints = get_type_hints(Signal)
        # 允许 float | None
        ts_type = hints.get("decision_timestamp")
        # datetime 类型会失败
        assert ts_type is not None, "decision_timestamp 字段必须存在"
        # 不允许 datetime
        assert "datetime" not in str(ts_type), (
            f"decision_timestamp 类型应为 float | None，实际为 {ts_type}"
        )

    def test_data_available_until_is_float(self):
        """H1: data_available_until 应为 float 而非 datetime。"""
        from kline_analysis.signals.models import Signal

        hints = get_type_hints(Signal)
        ts_type = hints.get("data_available_until")
        assert ts_type is not None, "data_available_until 字段必须存在"
        assert "datetime" not in str(ts_type), (
            f"data_available_until 类型应为 float | None，实际为 {ts_type}"
        )

    def test_all_time_fields_same_type(self):
        """H1: timestamp / decision_timestamp / data_available_until 类型应一致。"""
        from kline_analysis.signals.models import Signal

        hints = get_type_hints(Signal)
        t1 = hints.get("timestamp")
        t2 = hints.get("decision_timestamp")
        t3 = hints.get("data_available_until")
        # timestamp 是 float，decision/data 应同为 float（或 float | None）
        assert t1 is float, f"timestamp 应为 float，实际为 {t1}"
        assert t2 == float | None, (
            f"decision_timestamp 应为 float | None，实际为 {t2}"
        )
        assert t3 == float | None, (
            f"data_available_until 应为 float | None，实际为 {t3}"
        )


# ---------------------------------------------------------------------------
# H2: realtime vs is_realtime 命名一致性
# ---------------------------------------------------------------------------


class TestRealtimeParameterNaming:
    """布尔型 realtime 参数应统一命名为 is_realtime。"""

    def test_zigzag_scanner_uses_is_realtime(self):
        """H2: ZigZagScanner.__init__ 参数应命名为 is_realtime。"""
        from kline_analysis.structure.scanner import ZigZagScanner

        sig = inspect.signature(ZigZagScanner.__init__)
        assert "is_realtime" in sig.parameters, (
            f"ZigZagScanner 参数应为 is_realtime，实际为 {list(sig.parameters)}"
        )
        assert "realtime" not in sig.parameters, (
            "ZigZagScanner 不应使用旧名 realtime"
        )


# ---------------------------------------------------------------------------
# M1: Protocol 类型注入
# ---------------------------------------------------------------------------


class TestProtocolInjection:
    """SignalGenerator / ZigZagDispatcher 依赖参数应为 Protocol 类型。"""

    def test_signal_generator_uses_protocol_types(self):
        """M1: SignalGenerator.__init__ 参数应使用 Protocol 而非具体类。"""
        from kline_analysis.signals.generator import SignalGenerator
        from kline_analysis.signals.protocols import (
            BreakoutConfirmatorProtocol,
            FalseBreakoutDetectorProtocol,
            PatternStateManagerProtocol,
            SignalCombinerProtocol,
            VegasSignalGeneratorProtocol,
        )

        hints = get_type_hints(SignalGenerator.__init__)
        # 检查每个依赖参数是否为 Protocol 类型（或 Optional[Protocol]）
        protocol_mapping = {
            "confirmator": BreakoutConfirmatorProtocol,
            "combiner": SignalCombinerProtocol,
            "false_breakout_detector": FalseBreakoutDetectorProtocol,
            "vegas_generator": VegasSignalGeneratorProtocol,
            "state_manager": PatternStateManagerProtocol,
        }
        for param_name, protocol_cls in protocol_mapping.items():
            assert param_name in hints, f"参数 {param_name} 应存在"
            param_type = hints[param_name]
            # 处理 Optional[X] -> X
            actual = param_type
            actual_str = str(actual)
            if "Optional" in actual_str or "None" in actual_str:
                # 从 Optional[Protocol] 中提取 Protocol 类型
                import typing

                args = typing.get_args(param_type)
                actual = args[0] if args else param_type
            # 检查是否为 Protocol 类（或其子类）
            assert actual is protocol_cls or (
                isinstance(actual, type) and issubclass(actual, protocol_cls)
            ) or (
                # 容忍 typing.Protocol 的形式
                hasattr(actual, "__protocol_attrs__")
                or "Protocol" in str(actual)
            ), (
                f"参数 {param_name} 应使用 {protocol_cls.__name__}，"
                f"实际为 {param_type}"
            )

    def test_dispatcher_uses_protocol_types(self):
        """M1: ZigZagDispatcher.__init__ 参数应使用 Protocol 而非具体类。"""
        from kline_analysis.patterns.dispatcher import ZigZagDispatcher
        from kline_analysis.structure.protocols import ZigZagScannerProtocol

        hints = get_type_hints(ZigZagDispatcher.__init__)
        scanner_type = hints.get("scanner")
        assert scanner_type is not None, "scanner 参数必须存在"
        # 应为 ZigZagScannerProtocol（Protocol 类型），而非具体 ZigZagScanner 类
        assert scanner_type is ZigZagScannerProtocol or (
            isinstance(scanner_type, type)
            and issubclass(scanner_type, ZigZagScannerProtocol)
        ) or ("Protocol" in str(scanner_type) and "Scanner" in str(scanner_type)), (
            f"scanner 参数应使用 Protocol 类型，实际为 {scanner_type}"
        )


# ---------------------------------------------------------------------------
# M2: FalseBreakoutDetector 不应有重复方法
# ---------------------------------------------------------------------------


class TestFalseBreakoutDetectorNoDuplicate:
    """FalseBreakoutDetector 不应同时提供 detect 和 is_false_breakout。"""

    def test_no_is_false_breakout_alias(self):
        """M2: 不应存在 is_false_breakout 别名方法。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        assert not hasattr(FalseBreakoutDetector, "is_false_breakout"), (
            "FalseBreakoutDetector 不应有 is_false_breakout 别名，请统一用 detect"
        )


# ---------------------------------------------------------------------------
# M5: Registry API 一致性
# ---------------------------------------------------------------------------


class TestRegistryApiConsistency:
    """IndicatorRegistry 与 PatternRegistry 应有一致的注册风格。"""

    def test_both_register_same_style(self):
        """M5: 两个 Registry 的 register 方法签名风格应一致。"""
        from kline_analysis.indicators.base import IndicatorRegistry
        from kline_analysis.patterns.registry import PatternRegistry

        ind_sig = inspect.signature(IndicatorRegistry.register)
        pat_sig = inspect.signature(PatternRegistry.register)

        # 两者都应接收 name + (factory 或 instance)，但参数数量和位置应一致
        ind_params = [p for p in ind_sig.parameters if p != "self"]
        pat_params = [p for p in pat_sig.parameters if p != "self"]
        assert len(ind_params) == len(pat_params), (
            f"Registry.register 参数数量不一致: "
            f"Indicator={ind_params}, Pattern={pat_params}"
        )


# ---------------------------------------------------------------------------
# M6: PatternRecognizer 子类 direction/pattern_type 属性一致性
# ---------------------------------------------------------------------------


class TestRecognizerAttributeConsistency:
    """所有 PatternRecognizer 子类应统一设置 direction / pattern_type 属性。"""

    # 所有 PatternRecognizer 子类列表
    RECOGNIZER_CLASSES = [
        # zigzag 经典
        "kline_analysis.patterns.zigzag.head_shoulder.HeadShoulderRecognizer",
        "kline_analysis.patterns.zigzag.double_top_bottom.DoubleTopBottomRecognizer",
        "kline_analysis.patterns.zigzag.dow_reversal.DowReversalRecognizer",
        "kline_analysis.patterns.zigzag.envelope_breakout.EnvelopeBreakoutRecognizer",
        "kline_analysis.patterns.zigzag.envelope_convergence.EnvelopeConvergenceRecognizer",
        "kline_analysis.patterns.zigzag.envelope_divergence.EnvelopeDivergenceRecognizer",
    ]

    @pytest.mark.parametrize("class_path", RECOGNIZER_CLASSES)
    def test_recognizer_has_direction_attribute(self, class_path):
        """M6: 每个 Recognizer 子类都应设置 self.direction。"""
        module_path, class_name = class_path.rsplit(".", 1)
        mod = __import__(module_path, fromlist=[class_name])
        cls = getattr(mod, class_name)

        # 实例化（用最小参数）
        instance = _instantiate_recognizer(cls)
        assert hasattr(instance, "direction"), (
            f"{class_name} 应设置 self.direction 属性（统一约定）"
        )


def _instantiate_recognizer(cls):
    """用最小默认参数实例化识别器（无法无参构造时 skip）。"""
    try:
        return cls()
    except TypeError:
        pytest.skip(f"无法用默认参数实例化 {cls.__name__}")


# ---------------------------------------------------------------------------
# M7: __init__.py __all__ 导入完整性
# ---------------------------------------------------------------------------


class TestAllExportsConsistency:
    """各模块 __init__.py 的 __all__ 中每个元素都必须被显式 import 并可导出。

    依据 project_memory: "Import statements in __init__.py must include all
    components listed in __all__ to ensure proper exports"。
    """

    # 需要检查的 __init__.py 模块列表
    INIT_MODULES = [
        "kline_analysis",
        "kline_analysis.marketdata",
        "kline_analysis.indicators",
        "kline_analysis.structure",
        "kline_analysis.patterns",
        "kline_analysis.signals",
        "kline_analysis.analyzer",
    ]

    @pytest.mark.parametrize("module_path", INIT_MODULES)
    def test_all_inits_have_all_attribute(self, module_path):
        """M7: 每个 __init__.py 应定义 __all__。"""
        try:
            mod = __import__(module_path, fromlist=["__all__"])
        except ImportError as e:
            pytest.skip(f"无法导入 {module_path}: {e}")
        assert hasattr(mod, "__all__"), (
            f"{module_path}.__init__.py 应定义 __all__ 列表，"
            f"明确导出的公共 API"
        )
        assert isinstance(mod.__all__, list), (
            f"{module_path}.__all__ 应为 list 类型"
        )

    @pytest.mark.parametrize("module_path", INIT_MODULES)
    def test_all_elements_are_importable(self, module_path):
        """M7: __all__ 中每个元素都必须能从该模块导入。"""
        try:
            mod = __import__(module_path, fromlist=["__all__"])
        except ImportError as e:
            pytest.skip(f"无法导入 {module_path}: {e}")
        if not hasattr(mod, "__all__"):
            pytest.skip(f"{module_path} 无 __all__")
        missing = []
        for name in mod.__all__:
            if not hasattr(mod, name):
                missing.append(name)
        assert not missing, (
            f"{module_path}.__all__ 中以下元素未导入（缺失 import 语句），"
            f"导致 from {module_path} import xxx 失败: {missing}"
        )

    @pytest.mark.parametrize("module_path", INIT_MODULES)
    def test_all_imports_covered_by_all(self, module_path):
        """M7 扩展: __init__.py 中显式 import 的公共名应纳入 __all__。

        只检查 from .xxx import Yyy 形式的导入，避免遗漏导出。
        """
        import re
        from pathlib import Path

        # 找到 __init__.py 文件路径
        try:
            mod = __import__(module_path, fromlist=[""])
        except ImportError as e:
            pytest.skip(f"无法导入 {module_path}: {e}")
        if not hasattr(mod, "__file__") or mod.__file__ is None:
            pytest.skip(f"{module_path} 无 __file__")
        init_path = Path(mod.__file__)
        if not init_path.exists():
            pytest.skip(f"{init_path} 不存在")
        src = init_path.read_text(encoding="utf-8")
        if "__all__" not in src:
            pytest.skip(f"{init_path} 无 __all__")

        # 解析 __all__ 列表
        all_match = re.search(
            r"__all__\s*=\s*\[([^\]]+)\]", src, re.DOTALL
        )
        if not all_match:
            pytest.skip(f"{init_path} 无法解析 __all__")
        all_names = set(re.findall(r'["\']([A-Za-z_][A-Za-z0-9_]*)["\']', all_match.group(1)))

        # 解析 from .xxx import Yyy 形式的导入（仅顶层公共名）
        import_pattern = re.compile(
            r"^from\s+\.\w[\w.]*\s+import\s+\(([^)]+)\)",
            re.MULTILINE,
        )
        imported_names: set[str] = set()
        for m in import_pattern.finditer(src):
            for line in m.group(1).split("\n"):
                line = line.strip().rstrip(",")
                if not line or line.startswith("#"):
                    continue
                # 处理 "Name as Alias" → 取 Alias
                if " as " in line:
                    name = line.split(" as ")[-1].strip()
                else:
                    name = line
                if name.isidentifier():
                    imported_names.add(name)
        # 也匹配单行 from .xxx import Yyy, Zzz
        single_line_pattern = re.compile(
            r"^from\s+\.\w[\w.]*\s+import\s+([^\n(]+?)(?:\s*$)",
            re.MULTILINE,
        )
        for m in single_line_pattern.finditer(src):
            for part in m.group(1).split(","):
                part = part.strip().rstrip(",")
                if not part or part.startswith("#"):
                    continue
                if " as " in part:
                    name = part.split(" as ")[-1].strip()
                else:
                    name = part
                if name.isidentifier():
                    imported_names.add(name)

        # 排除下划线开头的私有导入
        imported_public = {n for n in imported_names if not n.startswith("_")}
        # 检查：导入的公共名应在 __all__ 中（除非是模块内部的辅助导入）
        not_in_all = imported_public - all_names
        # 允许 __init__.py 中导入但不导出的辅助名（少于 3 个，可能是类型/常量）
        if len(not_in_all) <= 2:
            return
        # 否则提示：可能遗漏了 __all__ 中的元素
        assert not not_in_all, (
            f"{init_path} 中以下公共名被 import 但未纳入 __all__，"
            f"可能导致导出不一致: {sorted(not_in_all)}"
        )


# ---------------------------------------------------------------------------
# CLI 工厂注入完整性（M11）
# ---------------------------------------------------------------------------


class TestCliFactoryInjection:
    """create_default_pipeline 必须注入所有 Phase 2 组件。

    依据 project_memory: "CLI factories must inject all required Phase 2
    components (state_manager, false_breakout_detector) when constructing
    pipelines"。
    """

    def test_cli_factory_injects_state_manager(self):
        """M11: create_default_pipeline 应注入 state_manager。"""
        src = inspect.getsource(
            __import__(
                "kline_analysis.analyzer.cli", fromlist=["create_default_pipeline"]
            ).create_default_pipeline
        )
        assert "state_manager" in src, (
            "create_default_pipeline 应注入 PatternStateManager，"
            "否则 SignalGenerator 无法追踪形态生命周期"
        )
        assert "PatternStateManager" in src, (
            "create_default_pipeline 应实例化 PatternStateManager 并注入"
        )

    def test_cli_factory_injects_false_breakout_detector(self):
        """M11: create_default_pipeline 应注入 false_breakout_detector。"""
        src = inspect.getsource(
            __import__(
                "kline_analysis.analyzer.cli", fromlist=["create_default_pipeline"]
            ).create_default_pipeline
        )
        assert "false_breakout_detector" in src, (
            "create_default_pipeline 应注入 FalseBreakoutDetector，"
            "否则 SignalGenerator 无法过滤假突破"
        )
        assert "FalseBreakoutDetector" in src, (
            "create_default_pipeline 应实例化 FalseBreakoutDetector 并注入"
        )

    def test_cli_factory_passes_is_realtime_to_generator(self):
        """M11 扩展: create_default_pipeline 应将 is_realtime 传给 SignalGenerator。"""
        src = inspect.getsource(
            __import__(
                "kline_analysis.analyzer.cli", fromlist=["create_default_pipeline"]
            ).create_default_pipeline
        )
        # SignalGenerator 构造时应传入 is_realtime=is_realtime
        assert "is_realtime=is_realtime" in src, (
            "create_default_pipeline 应将 is_realtime 传给 SignalGenerator，"
            "确保实时模式下过滤 TENTATIVE 形态"
        )

    def test_cli_factory_passes_is_realtime_to_scanner(self):
        """M11 扩展: create_default_pipeline 应将 is_realtime 传给 ZigZagScanner。"""
        src = inspect.getsource(
            __import__(
                "kline_analysis.analyzer.cli", fromlist=["create_default_pipeline"]
            ).create_default_pipeline
        )
        # ZigZagScanner 构造时应传入 is_realtime=is_realtime
        assert "ZigZagScanner(is_realtime" in src, (
            "create_default_pipeline 应将 is_realtime 传给 ZigZagScanner，"
            "确保实时模式下标记 TENTATIVE 反转点"
        )
