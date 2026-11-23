"""重复代码集中化测试：验证辅助方法、常量已抽取到公共模块。

对应审核报告中的问题：
- M3: _bar_timestamp 辅助方法在 3 个 envelope 识别器中重复定义，签名不统一
- M4: _deduplicate 静态方法重复定义
- L14: AVG_VOLUME_WINDOW 常量在 3 处重复定义
- L15: DEFAULT_TOUCH_TOLERANCE 常量集中定义（包络线算法替换后沿用）

测试设计：通过源码扫描统计定义次数，验证重复代码已抽取到公共模块。
"""

from __future__ import annotations

import importlib
import inspect
import re
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
SRC_ROOT = PROJECT_ROOT / "src"
PATTERNS_DIR = SRC_ROOT / "kline_analysis" / "patterns"


# ---------------------------------------------------------------------------
# M3: _bar_timestamp 辅助方法集中化
# ---------------------------------------------------------------------------


class TestBarTimestampDeduplication:
    """_bar_timestamp 辅助方法应抽取到公共模块，避免多处重复定义。"""

    # 含有 _bar_timestamp 定义的文件列表
    FILES_WITH_BAR_TIMESTAMP = [
        "kline_analysis/patterns/zigzag/envelope_breakout.py",
        "kline_analysis/patterns/zigzag/envelope_convergence.py",
        "kline_analysis/patterns/zigzag/envelope_divergence.py",
    ]

    def test_common_module_exports_bar_timestamp(self):
        """M3: patterns/_common.py 应导出 bar_timestamp 函数。"""
        try:
            mod = importlib.import_module("kline_analysis.patterns._common")
        except ImportError:
            pytest.fail(
                "应创建 kline_analysis/patterns/_common.py 模块，"
                "集中存放 bar_timestamp、deduplicate_patterns 等公共辅助函数"
            )
        assert hasattr(mod, "bar_timestamp"), (
            "_common.py 应导出 bar_timestamp 函数"
        )
        assert callable(mod.bar_timestamp), "bar_timestamp 应为可调用函数"

    @pytest.mark.parametrize("file_rel", FILES_WITH_BAR_TIMESTAMP)
    def test_no_local_bar_timestamp_definition(self, file_rel):
        """M3: 各识别器文件不应再本地定义 _bar_timestamp。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        # 匹配 def _bar_timestamp（不算 import）
        matches = re.findall(r"^\s*def\s+_bar_timestamp\s*\(", src, re.MULTILINE)
        assert len(matches) == 0, (
            f"{file_rel} 仍本地定义 _bar_timestamp（{len(matches)} 处），"
            f"应改为从 patterns._common 导入 bar_timestamp"
        )

    def test_bar_timestamp_unified_signature(self):
        """M3: 公共 bar_timestamp 函数签名应统一为 (bars, index) -> float。"""
        try:
            mod = importlib.import_module("kline_analysis.patterns._common")
        except ImportError:
            pytest.skip("_common.py 尚未创建")
        sig = inspect.signature(mod.bar_timestamp)
        params = list(sig.parameters.keys())
        # 应至少包含 bars 和 index
        assert "bars" in params, (
            f"bar_timestamp 签名应包含 bars 参数，实际: {params}"
        )
        assert "index" in params, (
            f"bar_timestamp 签名应包含 index 参数，实际: {params}"
        )


# ---------------------------------------------------------------------------
# M4: _deduplicate 静态方法集中化
# ---------------------------------------------------------------------------


class TestDeduplicateDeduplication:
    """_deduplicate 静态方法应抽取到公共模块。"""

    FILES_WITH_DEDUPLICATE = [
        "kline_analysis/patterns/dispatcher.py",
    ]

    def test_common_module_exports_deduplicate(self):
        """M4: patterns/_common.py 应导出 deduplicate_patterns 函数。"""
        try:
            mod = importlib.import_module("kline_analysis.patterns._common")
        except ImportError:
            pytest.fail("应创建 kline_analysis/patterns/_common.py 模块")
        assert hasattr(mod, "deduplicate_patterns"), (
            "_common.py 应导出 deduplicate_patterns 函数"
        )

    @pytest.mark.parametrize("file_rel", FILES_WITH_DEDUPLICATE)
    def test_no_local_deduplicate_definition(self, file_rel):
        """M4: 各文件不应再本地定义 _deduplicate。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        # 匹配 def _deduplicate
        matches = re.findall(r"^\s*def\s+_deduplicate\s*\(", src, re.MULTILINE)
        assert len(matches) == 0, (
            f"{file_rel} 仍本地定义 _deduplicate（{len(matches)} 处），"
            f"应改为从 patterns._common 导入 deduplicate_patterns"
        )


# ---------------------------------------------------------------------------
# L14: AVG_VOLUME_WINDOW 常量集中化
# ---------------------------------------------------------------------------


class TestAvgVolumeWindowDeduplication:
    """AVG_VOLUME_WINDOW 常量应集中定义，避免多处重复。"""

    # 任何模块都不应本地定义此常量，必须从 kline_analysis.constants 导入
    FILES_WITH_AVG_VOLUME_WINDOW = [
        "kline_analysis/patterns/candle.py",
        "kline_analysis/patterns/_common.py",  # 公共模块也不应重复定义
        "kline_analysis/signals/breakout.py",
        "kline_analysis/signals/vegas.py",
    ]

    def test_constant_defined_in_constants_module(self):
        """L14: kline_analysis.constants 应导出 AVG_VOLUME_WINDOW。"""
        try:
            mod = importlib.import_module("kline_analysis.constants")
        except ImportError:
            pytest.fail(
                "应创建 kline_analysis/constants.py 模块，"
                "集中定义 AVG_VOLUME_WINDOW 等跨模块常量"
            )
        assert hasattr(mod, "AVG_VOLUME_WINDOW"), (
            "kline_analysis.constants 应导出 AVG_VOLUME_WINDOW 常量"
        )
        assert isinstance(mod.AVG_VOLUME_WINDOW, int), (
            "AVG_VOLUME_WINDOW 应为 int 类型"
        )
        assert mod.AVG_VOLUME_WINDOW > 0, "AVG_VOLUME_WINDOW 应为正整数"

    @pytest.mark.parametrize("file_rel", FILES_WITH_AVG_VOLUME_WINDOW)
    def test_no_local_avg_volume_window_definition(self, file_rel):
        """L14: 各文件不应再本地定义 AVG_VOLUME_WINDOW 或 DEFAULT_VOLUME_AVG_WINDOW。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        # 查找本地定义（赋值语句，兼容带类型注解的形式）
        # 形如：AVG_VOLUME_WINDOW = 20 或 AVG_VOLUME_WINDOW: int = 20
        patterns = [
            r"^\s*AVG_VOLUME_WINDOW\s*(?::\s*\w+\s*)?=",
            r"^\s*DEFAULT_VOLUME_AVG_WINDOW\s*(?::\s*\w+\s*)?=",
        ]
        for pat in patterns:
            matches = re.findall(pat, src, re.MULTILINE)
            assert len(matches) == 0, (
                f"{file_rel} 仍本地定义成交量窗口常量（{len(matches)} 处），"
                f"应改为从 kline_analysis.constants 导入"
            )


# ---------------------------------------------------------------------------
# L15: DEFAULT_TOUCH_TOLERANCE 常量集中化
# ---------------------------------------------------------------------------


class TestDefaultTouchToleranceDeduplication:
    """DEFAULT_TOUCH_TOLERANCE 常量应集中定义。"""

    FILES_WITH_DEFAULT_TOUCH_TOLERANCE = [
        "kline_analysis/patterns/dispatcher.py",
        "kline_analysis/analyzer/pipeline.py",
    ]

    def test_constant_defined_in_envelope_module(self):
        """L15: structure/envelope.py 应导出 DEFAULT_TOUCH_TOLERANCE。"""
        try:
            mod = importlib.import_module("kline_analysis.structure.envelope")
        except ImportError:
            pytest.fail("无法导入 structure.envelope 模块")
        assert hasattr(mod, "DEFAULT_TOUCH_TOLERANCE"), (
            "DEFAULT_TOUCH_TOLERANCE 应在 structure/envelope.py 中定义并导出"
        )

    @pytest.mark.parametrize("file_rel", FILES_WITH_DEFAULT_TOUCH_TOLERANCE)
    def test_no_local_default_touch_tolerance_definition(self, file_rel):
        """L15: 各文件不应再本地定义 DEFAULT_TOUCH_TOLERANCE。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(
            r"^\s*DEFAULT_TOUCH_TOLERANCE\s*=", src, re.MULTILINE
        )
        assert len(matches) == 0, (
            f"{file_rel} 仍本地定义 DEFAULT_TOUCH_TOLERANCE（{len(matches)} 处），"
            f"应改为从 structure.envelope 导入"
        )


# ---------------------------------------------------------------------------
# P0-7: clamp01 统一（NaN 语义）
# ---------------------------------------------------------------------------


class TestClamp01Deduplication:
    """clamp01 应统一定义在 kline_analysis.utils，避免多处重复实现。

    问题：
    - patterns/zigzag/_common.py 本地定义 clamp01（带 NaN 防护）
    - signals/vegas.py 本地定义 _clamp01（无 NaN 防护，行为不一致）
    - signals/combiner.py / patterns/candle.py 内联 max(0.0, min(1.0, x))
    """

    def test_utils_module_exports_clamp01(self):
        """P0-7: kline_analysis.utils 应导出 clamp01 函数。"""
        mod = importlib.import_module("kline_analysis.utils")
        assert hasattr(mod, "clamp01"), "utils.py 应导出 clamp01 函数"
        assert callable(mod.clamp01), "clamp01 应为可调用函数"

    def test_clamp01_nan_returns_zero(self):
        """P0-7: clamp01(NaN) 应返回 0.0（统一 NaN 语义）。"""
        from kline_analysis.utils import clamp01

        assert clamp01(float("nan")) == 0.0

    def test_zigzag_common_no_local_clamp01_definition(self):
        """P0-7: patterns/zigzag/_common.py 不应本地定义 clamp01，应从 utils 导入。"""
        file_path = SRC_ROOT / "kline_analysis" / "patterns" / "zigzag" / "_common.py"
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"^\s*def\s+clamp01\s*\(", src, re.MULTILINE)
        assert len(matches) == 0, (
            "patterns/zigzag/_common.py 仍本地定义 clamp01，"
            "应改为 from ...utils import clamp01"
        )

    def test_vegas_no_local_clamp01_definition(self):
        """P0-7: signals/vegas.py 不应本地定义 _clamp01，应从 utils 导入 clamp01。"""
        file_path = SRC_ROOT / "kline_analysis" / "signals" / "vegas.py"
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"^\s*def\s+_clamp01\s*\(", src, re.MULTILINE)
        assert len(matches) == 0, (
            "signals/vegas.py 仍本地定义 _clamp01，"
            "应改为 from ..utils import clamp01"
        )

    def test_combiner_no_inline_clamp(self):
        """P0-7: signals/combiner.py 不应内联 max(0.0, min(1.0, ...))，应使用 clamp01。"""
        file_path = SRC_ROOT / "kline_analysis" / "signals" / "combiner.py"
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"max\(0\.0,\s*min\(1\.0,", src)
        assert len(matches) == 0, (
            "signals/combiner.py 仍内联 max(0.0, min(1.0, ...))，"
            "应改为使用 clamp01"
        )

    def test_candle_no_inline_clamp(self):
        """P0-7: patterns/candle.py 不应内联 max(0.0, min(1.0, ...))，应使用 clamp01。"""
        file_path = SRC_ROOT / "kline_analysis" / "patterns" / "candle.py"
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"max\(0\.0,\s*min\(1\.0,", src)
        assert len(matches) == 0, (
            "patterns/candle.py 仍内联 max(0.0, min(1.0, ...))，"
            "应改为使用 clamp01"
        )


# ---------------------------------------------------------------------------
# P0-6: filter_confirmed / split_peaks_valleys / is_peak / is_valley 提取
# ---------------------------------------------------------------------------


class TestReversalPointUtilsDeduplication:
    """反转点工具函数应统一定义在 structure/_common.py，避免多处重复。

    问题：
    - is_peak / is_valley 在 zigzag/dow_reversal.py 重复定义
    - split_peaks_valleys 在 structure/envelope.py、zigzag/_common.py 内联
    - filter_confirmed_points 在 head_shoulder.py、double_top_bottom.py 内联
    - filter_confirmed_envelopes 在 zigzag/envelope_*.py 内联
    """

    def test_structure_common_exports_is_peak(self):
        """P0-6: structure/_common.py 应导出 is_peak 函数。"""
        mod = importlib.import_module("kline_analysis.structure._common")
        assert hasattr(mod, "is_peak"), "structure/_common.py 应导出 is_peak"

    def test_structure_common_exports_is_valley(self):
        """P0-6: structure/_common.py 应导出 is_valley 函数。"""
        mod = importlib.import_module("kline_analysis.structure._common")
        assert hasattr(mod, "is_valley"), "structure/_common.py 应导出 is_valley"

    def test_structure_common_exports_split_peaks_valleys(self):
        """P0-6: structure/_common.py 应导出 split_peaks_valleys 函数。"""
        mod = importlib.import_module("kline_analysis.structure._common")
        assert hasattr(mod, "split_peaks_valleys"), (
            "structure/_common.py 应导出 split_peaks_valleys"
        )

    def test_structure_common_exports_filter_confirmed_points(self):
        """P0-6: structure/_common.py 应导出 filter_confirmed_points 函数。"""
        mod = importlib.import_module("kline_analysis.structure._common")
        assert hasattr(mod, "filter_confirmed_points"), (
            "structure/_common.py 应导出 filter_confirmed_points"
        )

    def test_zigzag_common_exports_filter_confirmed_envelopes(self):
        """P0-6: patterns/zigzag/_common.py 应导出 filter_confirmed_envelopes。"""
        mod = importlib.import_module("kline_analysis.patterns.zigzag._common")
        assert hasattr(mod, "filter_confirmed_envelopes"), (
            "patterns/zigzag/_common.py 应导出 filter_confirmed_envelopes"
        )

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/patterns/zigzag/dow_reversal.py",
        ],
    )
    def test_no_local_is_peak_definition(self, file_rel):
        """P0-6: 各文件不应本地定义 _is_peak / _is_valley。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        for name in ("_is_peak", "_is_valley"):
            matches = re.findall(rf"^\s*def\s+{name}\s*\(", src, re.MULTILINE)
            assert len(matches) == 0, (
                f"{file_rel} 仍本地定义 {name}，应改为从 structure._common 导入"
            )

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/structure/envelope.py",
        ],
    )
    def test_envelope_no_inline_split(self, file_rel):
        """P0-6: structure/envelope.py 不应内联 pole_type 拆分，应使用 split_peaks_valleys。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"pole_type in \(PoleType\.HH", src)
        assert len(matches) == 0, (
            f"{file_rel} 仍内联 pole_type 拆分，应改为使用 split_peaks_valleys"
        )

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/patterns/zigzag/head_shoulder.py",
            "kline_analysis/patterns/zigzag/double_top_bottom.py",
        ],
    )
    def test_no_inline_filter_confirmed_points(self, file_rel):
        """P0-6: 各识别器不应内联 TENTATIVE 过滤，应使用 filter_confirmed_points。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(
            r"\[p for p in \w+ if p\.status != PointStatus\.TENTATIVE\]", src
        )
        assert len(matches) == 0, (
            f"{file_rel} 仍内联 TENTATIVE 过滤，应改为使用 filter_confirmed_points"
        )

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/patterns/zigzag/envelope_breakout.py",
            "kline_analysis/patterns/zigzag/envelope_convergence.py",
            "kline_analysis/patterns/zigzag/envelope_divergence.py",
        ],
    )
    def test_no_inline_filter_confirmed_envelopes(self, file_rel):
        """P0-6: 各 envelope 识别器不应内联 TENTATIVE 过滤，应使用 filter_confirmed_envelopes。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        # 匹配 envelope 过滤的内联实现
        matches = re.findall(
            r"start_point\.status != PointStatus\.TENTATIVE", src
        )
        assert len(matches) == 0, (
            f"{file_rel} 仍内联 envelope TENTATIVE 过滤，"
            f"应改为使用 filter_confirmed_envelopes"
        )


# ---------------------------------------------------------------------------
# P0-5: avg_volume 统一（除零保护）
# ---------------------------------------------------------------------------


class TestAvgVolumeDeduplication:
    """avg_volume 应统一定义在 kline_analysis.utils，避免多处重复实现。

    问题：
    - patterns/candle.py 本地定义 _avg_volume 静态方法
    - signals/vegas.py 本地定义 _avg_volume 实例方法
    - signals/breakout.py 内联均量计算（2 处）
    各实现除零保护策略不一致（返回 0.0 / False / 1.0）。
    """

    def test_utils_exports_avg_volume(self):
        """P0-5: kline_analysis.utils 应导出 avg_volume 函数。"""
        from kline_analysis.utils import avg_volume

        assert callable(avg_volume)

    def test_avg_volume_empty_window_returns_zero(self):
        """P0-5: 空窗口应返回 0.0（统一除零保护）。"""
        from kline_analysis.marketdata.bar_array import BarArray
        from kline_analysis.utils import avg_volume

        bars = BarArray.from_bars([])
        assert avg_volume(bars, 0, 20) == 0.0

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/patterns/candle.py",
            "kline_analysis/signals/vegas.py",
        ],
    )
    def test_no_local_avg_volume_definition(self, file_rel):
        """P0-5: 各文件不应本地定义 _avg_volume，应从 utils 导入。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        matches = re.findall(r"^\s*def\s+_avg_volume\s*\(", src, re.MULTILINE)
        assert len(matches) == 0, (
            f"{file_rel} 仍本地定义 _avg_volume，应改为从 ..utils 导入 avg_volume"
        )

    @pytest.mark.parametrize(
        "file_rel",
        [
            "kline_analysis/signals/breakout.py",
        ],
    )
    def test_no_inline_avg_volume_loop(self, file_rel):
        """P0-5: 各文件不应内联 for 循环计算均量，应使用 avg_volume。"""
        file_path = SRC_ROOT / file_rel
        src = file_path.read_text(encoding="utf-8")
        # 匹配 for 循环累加 volume 的内联模式
        matches = re.findall(r"for i in range\([^)]+\):\s*\n\s*total \+= float\(bars\[i\]\.volume\)", src)
        assert len(matches) == 0, (
            f"{file_rel} 仍内联 for 循环计算均量，应改为使用 avg_volume"
        )


# ---------------------------------------------------------------------------
# PatternRecognizer Protocol 实例属性一致性（补充 M6）
# ---------------------------------------------------------------------------


class TestRecognizerProtocolAttributeConsistency:
    """所有 PatternRecognizer 子类应在 __init__ 中设置 direction 属性。"""

    RECOGNIZER_MODULES = [
        "kline_analysis.patterns.zigzag.head_shoulder",
        "kline_analysis.patterns.zigzag.double_top_bottom",
        "kline_analysis.patterns.zigzag.dow_reversal",
        "kline_analysis.patterns.zigzag.envelope_breakout",
        "kline_analysis.patterns.zigzag.envelope_convergence",
        "kline_analysis.patterns.zigzag.envelope_divergence",
    ]

    @pytest.mark.parametrize("module_path", RECOGNIZER_MODULES)
    def test_recognizer_class_has_direction_init(self, module_path):
        """M6: 每个 Recognizer 类的 __init__ 应设置 self.direction。"""
        try:
            mod = importlib.import_module(module_path)
        except ImportError as e:
            pytest.skip(f"无法导入 {module_path}: {e}")

        # 找到 Recognizer 类
        recognizer_classes = [
            cls
            for name, cls in inspect.getmembers(mod, inspect.isclass)
            if name.endswith("Recognizer") and cls.__module__ == module_path
        ]
        if not recognizer_classes:
            pytest.skip(f"{module_path} 无 Recognizer 类")
        cls = recognizer_classes[0]

        # 读取 __init__ 源码，检查是否设置 self.direction
        try:
            init_src = inspect.getsource(cls.__init__)
        except (OSError, TypeError):
            pytest.skip(f"{cls.__name__} 无自定义 __init__")

        assert "self.direction" in init_src or "self._direction" in init_src, (
            f"{cls.__name__}.__init__ 应设置 self.direction 属性（统一约定）。"
            f"动态方向者可设为 PatternDirection.NEUTRAL。"
        )
