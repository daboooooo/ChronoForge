"""numba 回退路径等价性测试（P0-T1）。

依据 project_memory 硬约束：
"numba JIT acceleration is optional; must fall back to pure Python execution
when numba is unavailable"
"All numba-accelerated functions must maintain behavior equivalence with
original Python implementations, including tie-breaking and realtime
TENTATIVE markers"

测试策略：
- 不依赖 numba 是否安装（CI 环境差异）
- 通过 patch.dict 临时清除 sys.modules 中 numba 相关条目，
  并用 patch 替换 builtins.__import__ 阻止 numba 导入，
  触发 except ImportError 回退分支，获取纯 Python 实现
- 与 HAS_NUMBA=True（若可用）的 JIT 实现对比行为等价性
- 若 numba 不可用，仅验证回退路径自身的行为正确性（基于文档语义构造期望值）

覆盖热路径：
- indicators/_numba.py: _compute_tr, _compute_atr_wilder, _compute_ema
- structure/_numba.py: _scan_extrema（含 tie-breaking 与 realtime TENTATIVE）
"""

from __future__ import annotations

import builtins
import importlib
import sys
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest

# ---------------------------------------------------------------------------
# 辅助：在 HAS_NUMBA=False 下重新加载 _numba 模块，获取纯 Python 回退实现
# ---------------------------------------------------------------------------


def _load_fallback_module(module_name: str) -> Any:
    """强制以 HAS_NUMBA=False 重新加载 _numba 模块。

    使用 ``patch.dict`` 保存/恢复 ``sys.modules`` 状态，
    并用 ``patch`` 替换 ``builtins.__import__`` 阻止 numba 导入，
    触发 ``except ImportError`` 回退分支，获取纯 Python 实现。

    ``with`` 退出时自动恢复 ``sys.modules`` 和 ``__import__``，无需手动 finally。

    返回的模块对象中所有 ``@_njit_cached`` 装饰的函数都是未 JIT 的纯 Python 版本。
    """
    original_import = builtins.__import__

    def _blocked_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "numba" or name.startswith("numba."):
            raise ImportError(f"blocked for fallback test: {name}")
        return original_import(name, *args, **kwargs)

    # 需要从 sys.modules 移除的模块（强制重新导入以触发回退）
    keys_to_remove = [
        "numba",
        "kline_analysis.indicators._numba",
        "kline_analysis.structure._numba",
        module_name,
    ]

    # patch.dict 保存 sys.modules 快照，退出时自动恢复；
    # patch 替换 __import__，退出时自动恢复。
    with patch.dict(sys.modules, {}, clear=False), \
         patch("builtins.__import__", _blocked_import):
        for key in keys_to_remove:
            sys.modules.pop(key, None)
        module = importlib.import_module(module_name)
        module = importlib.reload(module)
        assert module.HAS_NUMBA is False, (
            f"{module_name} 回退加载后 HAS_NUMBA 应为 False，"
            f"实际为 {module.HAS_NUMBA}"
        )
        return module


@pytest.fixture
def indicators_fallback():
    """获取 indicators._numba 的纯 Python 回退实现。"""
    return _load_fallback_module("kline_analysis.indicators._numba")


@pytest.fixture
def structure_fallback():
    """获取 structure._numba 的纯 Python 回退实现。"""
    return _load_fallback_module("kline_analysis.structure._numba")


# ---------------------------------------------------------------------------
# HAS_NUMBA 标志验证
# ---------------------------------------------------------------------------


class TestHasNumbaFlag:
    """HAS_NUMBA 标志在回退模式下应为 False。"""

    def test_indicators_fallback_has_numba_false(self, indicators_fallback):
        """indicators/_numba.py 回退加载后 HAS_NUMBA=False。"""
        assert indicators_fallback.HAS_NUMBA is False

    def test_structure_fallback_has_numba_false(self, structure_fallback):
        """structure/_numba.py 回退加载后 HAS_NUMBA=False。"""
        assert structure_fallback.HAS_NUMBA is False


# ---------------------------------------------------------------------------
# _compute_tr 回退等价性
# ---------------------------------------------------------------------------


class TestComputeTrFallback:
    """_compute_tr 纯 Python 回退实现的行为正确性。"""

    def test_tr_empty_input(self, indicators_fallback):
        """空输入返回空数组。"""
        result = indicators_fallback._compute_tr(
            np.array([], dtype=np.float64),
            np.array([], dtype=np.float64),
            np.array([], dtype=np.float64),
        )
        assert len(result) == 0

    def test_tr_single_bar(self, indicators_fallback):
        """单根 K 线：TR[0] = H[0] - L[0]（无前收盘）。"""
        result = indicators_fallback._compute_tr(
            np.array([110.0]),
            np.array([90.0]),
            np.array([100.0]),
        )
        assert len(result) == 1
        assert result[0] == pytest.approx(20.0)

    def test_tr_normal_case(self, indicators_fallback):
        """正常多根 K 线 TR 计算正确。"""
        highs = np.array([110.0, 115.0, 108.0])
        lows = np.array([90.0, 95.0, 88.0])
        closes = np.array([100.0, 105.0, 98.0])
        result = indicators_fallback._compute_tr(highs, lows, closes)
        # TR[0] = 110 - 90 = 20
        assert result[0] == pytest.approx(20.0)
        # TR[1] = max(115-95, |115-100|, |95-100|) = max(20, 15, 5) = 20
        assert result[1] == pytest.approx(20.0)
        # TR[2] = max(108-88, |108-105|, |88-105|) = max(20, 3, 17) = 20
        assert result[2] == pytest.approx(20.0)

    def test_tr_equal_high_low(self, indicators_fallback):
        """H==L 时 TR 仅取决于前收盘缺口。"""
        highs = np.array([100.0, 100.0])
        lows = np.array([100.0, 100.0])
        closes = np.array([105.0, 100.0])
        result = indicators_fallback._compute_tr(highs, lows, closes)
        # TR[0] = 100 - 100 = 0
        assert result[0] == pytest.approx(0.0)
        # TR[1] = max(0, |100-105|, |100-105|) = 5
        assert result[1] == pytest.approx(5.0)


# ---------------------------------------------------------------------------
# _compute_atr_wilder 回退等价性
# ---------------------------------------------------------------------------


class TestComputeAtrWilderFallback:
    """_compute_atr_wilder 纯 Python 回退实现的行为正确性。"""

    def test_atr_empty_input(self, indicators_fallback):
        """空输入返回空数组。"""
        result = indicators_fallback._compute_atr_wilder(
            np.array([], dtype=np.float64), period=14
        )
        assert len(result) == 0

    def test_atr_insufficient_data(self, indicators_fallback):
        """数据量不足 period 时全 nan。"""
        tr = np.array([1.0, 2.0, 3.0])
        result = indicators_fallback._compute_atr_wilder(tr, period=14)
        assert len(result) == 3
        assert np.all(np.isnan(result))

    def test_atr_first_value_is_sma(self, indicators_fallback):
        """首个 ATR = 前 period 个 TR 的 SMA。"""
        tr = np.array([10.0, 20.0, 30.0, 40.0], dtype=np.float64)
        period = 3
        result = indicators_fallback._compute_atr_wilder(tr, period)
        # 前 period-1=2 位为 nan
        assert np.isnan(result[0])
        assert np.isnan(result[1])
        # ATR[2] = mean(10, 20, 30) = 20
        assert result[2] == pytest.approx(20.0)

    def test_atr_wilder_recursion(self, indicators_fallback):
        """Wilder 递归平滑公式正确。"""
        tr = np.array([10.0, 20.0, 30.0, 40.0, 50.0], dtype=np.float64)
        period = 3
        result = indicators_fallback._compute_atr_wilder(tr, period)
        # ATR[2] = mean(10,20,30) = 20
        # ATR[3] = (20 * 2 + 40) / 3 = 80/3 ≈ 26.667
        # ATR[4] = (80/3 * 2 + 50) / 3 = (160/3 + 50) / 3 = 310/9 ≈ 34.444
        assert result[2] == pytest.approx(20.0)
        assert result[3] == pytest.approx(80.0 / 3.0)
        assert result[4] == pytest.approx(310.0 / 9.0)

    def test_atr_period_one(self, indicators_fallback):
        """period=1 边界：ATR[i] = TR[i]。"""
        tr = np.array([5.0, 10.0, 15.0])
        result = indicators_fallback._compute_atr_wilder(tr, period=1)
        # period=1 时无 nan，ATR[i] = TR[i]
        assert result[0] == pytest.approx(5.0)
        assert result[1] == pytest.approx(10.0)
        assert result[2] == pytest.approx(15.0)


# ---------------------------------------------------------------------------
# _compute_ema 回退等价性
# ---------------------------------------------------------------------------


class TestComputeEmaFallback:
    """_compute_ema 纯 Python 回退实现的行为正确性。"""

    def test_ema_empty_input(self, indicators_fallback):
        """空输入返回空数组。"""
        result = indicators_fallback._compute_ema(
            np.array([], dtype=np.float64), period=5, alpha=0.5
        )
        assert len(result) == 0

    def test_ema_insufficient_data(self, indicators_fallback):
        """数据量不足 period 时全 nan。"""
        closes = np.array([1.0, 2.0])
        result = indicators_fallback._compute_ema(closes, period=5, alpha=0.5)
        assert len(result) == 2
        assert np.all(np.isnan(result))

    def test_ema_first_value_is_sma(self, indicators_fallback):
        """首根 EMA = 前 period 根收盘价 SMA。"""
        closes = np.array([10.0, 20.0, 30.0, 40.0], dtype=np.float64)
        period = 3
        alpha = 2.0 / (period + 1)  # ≈ 0.5
        result = indicators_fallback._compute_ema(closes, period, alpha)
        # 前 period-1=2 位为 nan
        assert np.isnan(result[0])
        assert np.isnan(result[1])
        # EMA[2] = mean(10, 20, 30) = 20
        assert result[2] == pytest.approx(20.0)

    def test_ema_recursion(self, indicators_fallback):
        """EMA 递归公式正确。"""
        closes = np.array([10.0, 20.0, 30.0, 40.0], dtype=np.float64)
        period = 3
        alpha = 0.5
        result = indicators_fallback._compute_ema(closes, period, alpha)
        # EMA[2] = 20
        # EMA[3] = 0.5 * 40 + 0.5 * 20 = 30
        assert result[2] == pytest.approx(20.0)
        assert result[3] == pytest.approx(30.0)

    def test_ema_period_one(self, indicators_fallback):
        """period=1 边界：EMA[i] = closes[i]（alpha=1）。"""
        closes = np.array([5.0, 10.0, 15.0])
        # period=1 时 alpha = 2/(1+1) = 1.0
        result = indicators_fallback._compute_ema(closes, period=1, alpha=1.0)
        assert result[0] == pytest.approx(5.0)
        assert result[1] == pytest.approx(10.0)
        assert result[2] == pytest.approx(15.0)


# ---------------------------------------------------------------------------
# _scan_extrema 回退等价性（含 tie-breaking 与 realtime TENTATIVE）
# ---------------------------------------------------------------------------


class TestScanExtremaFallback:
    """_scan_extrema 纯 Python 回退实现的行为正确性。

    重点验证：
    - tie-breaking：窗口内等值最值时首个胜出
    - realtime 标志：True 时末段 order 根内极点仍扫描
    """

    def test_scan_empty_input(self, structure_fallback):
        """空输入返回三个空数组。"""
        idx, price, is_peak = structure_fallback._scan_extrema(
            np.array([], dtype=np.float64),
            np.array([], dtype=np.float64),
            order=2,
            realtime=False,
        )
        assert len(idx) == 0
        assert len(price) == 0
        assert len(is_peak) == 0

    def test_scan_insufficient_bars(self, structure_fallback):
        """K 线数 ≤ order 时无极点（i 从 order 开始）。"""
        highs = np.array([10.0, 20.0])
        lows = np.array([5.0, 15.0])
        idx, price, is_peak = structure_fallback._scan_extrema(
            highs, lows, order=5, realtime=False
        )
        assert len(idx) == 0

    def test_scan_single_peak(self, structure_fallback):
        """单峰识别正确。"""
        # 构造：i=2 是 [0,4] 窗口内的唯一最高点
        highs = np.array([10.0, 12.0, 20.0, 12.0, 10.0])
        lows = np.array([5.0, 7.0, 15.0, 7.0, 5.0])
        idx, price, is_peak = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=False
        )
        # i=2: 峰（窗口 [0,5) 内 highs[2]=20 最大且 argmax 在 center=2）
        # i=4: 谷（末段窗口 [2,5) 右侧截断，lows[4]=5 最小且 argmin 在 center=2）
        assert len(idx) == 2
        assert idx[0] == 2
        assert price[0] == pytest.approx(20.0)
        assert is_peak[0] == True  # noqa: E712
        assert idx[1] == 4
        assert is_peak[1] == False  # noqa: E712

    def test_scan_single_valley(self, structure_fallback):
        """单谷识别正确。"""
        # 构造：i=2 是 [0,4] 窗口内的唯一最低点
        highs = np.array([20.0, 22.0, 10.0, 22.0, 20.0])
        lows = np.array([15.0, 17.0, 5.0, 17.0, 15.0])
        idx, price, is_peak = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=False
        )
        assert len(idx) == 1
        assert idx[0] == 2
        assert price[0] == pytest.approx(5.0)
        assert is_peak[0] == False  # noqa: E712

    def test_scan_tie_breaking_first_occurrence(self, structure_fallback):
        """tie-breaking：窗口内等值最值时首个出现者胜出。

        构造：i=2 和 i=3 的 high 都是 20.0（窗口最大值），
        argmax 应返回首个（rel=2，即中心 i=2），故 i=2 胜出，
        i=3 因 argmax 不在中心被跳过。
        """
        highs = np.array([10.0, 12.0, 20.0, 20.0, 12.0, 10.0])
        lows = np.array([5.0, 7.0, 15.0, 15.0, 7.0, 5.0])
        # order=2，i 从 2 开始
        idx, price, is_peak = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=False
        )
        # i=2: 窗口 [0,5]，highs[2]=20 是最大值，argmax 首个落在 center=2 → 峰
        # i=3: 窗口 [1,6)，highs[3]=20，但 argmax 首个在 rel=1（i=2），不在 center=2 → 跳过
        # i=5: 末段窗口 [3,6) 右侧截断，lows[5]=5 最小且 argmin 在 center=2 → 谷
        assert len(idx) == 2
        assert idx[0] == 2
        assert is_peak[0] == True  # noqa: E712
        assert idx[1] == 5
        assert is_peak[1] == False  # noqa: E712

    def test_scan_realtime_includes_tail_extrema(self, structure_fallback):
        """历史与实时模式均扫描末段 order 根内极点。

        构造：i=3 在末段 order=2 内（i+order >= n=5），
        两种模式均扫描（窗口右侧截断），结果一致。
        """
        # n=5, order=2, i=3 时 i+order=5 >= n=5 → 末段
        highs = np.array([10.0, 12.0, 15.0, 20.0, 12.0])
        lows = np.array([5.0, 7.0, 10.0, 15.0, 7.0])
        # 历史模式：i=3 扫描（末段右侧截断）
        idx_hist, _, _ = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=False
        )
        # 实时模式：i=3 扫描（窗口右侧截断，上层标记 TENTATIVE）
        idx_rt, _, _ = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=True
        )
        # 两种模式扫描结果一致
        assert len(idx_rt) == len(idx_hist)

    def test_scan_realtime_marks_tail(self, structure_fallback):
        """realtime=True 时末段极点确实被识别（验证 TENTATIVE 标记前提）。"""
        # 构造末段明显峰值
        highs = np.array([10.0, 12.0, 15.0, 25.0, 12.0])
        lows = np.array([5.0, 7.0, 10.0, 20.0, 7.0])
        # n=5, order=2
        # i=2: 窗口[0,5], highs[2]=15, 但 highs[3]=25 更高 → 非峰
        # i=3: 末段（3+2>=5），realtime=True 时窗口[1,5), highs[3]=25 最大且 argmax 在 center=2 → 峰
        idx_rt, price_rt, is_peak_rt = structure_fallback._scan_extrema(
            highs, lows, order=2, realtime=True
        )
        # 应识别出 i=3 为峰
        assert 3 in idx_rt
        idx_3_pos = list(idx_rt).index(3)
        assert is_peak_rt[idx_3_pos] == True  # noqa: E712
        assert price_rt[idx_3_pos] == pytest.approx(25.0)

    def test_scan_alternating_peak_valley(self, structure_fallback):
        """交替峰谷序列识别正确。"""
        # 经典 ZigZag：峰谷交替
        highs = np.array([5.0, 20.0, 5.0, 20.0, 5.0])
        lows = np.array([2.0, 17.0, 2.0, 17.0, 2.0])
        # order=1, i 从 1 开始
        idx, price, is_peak = structure_fallback._scan_extrema(
            highs, lows, order=1, realtime=False
        )
        # i=1: 窗口[0,3), highs[1]=20 最大 → 峰
        # i=2: 窗口[1,4), lows[2]=2 最小 → 谷
        # i=3: 窗口[2,5), highs[3]=20 最大 → 峰
        # i=4: 窗口[3,5), lows[4]=2 最小 → 谷（末段右侧截断，仍扫描）
        assert len(idx) == 4
        assert list(idx) == [1, 2, 3, 4]
        assert is_peak[0] == True  # noqa: E712
        assert is_peak[1] == False  # noqa: E712
        assert is_peak[2] == True  # noqa: E712
        assert is_peak[3] == False  # noqa: E712


# ---------------------------------------------------------------------------
# JIT 与回退等价性对比（仅 numba 可用时运行）
# ---------------------------------------------------------------------------


class TestJitFallbackEquivalence:
    """JIT 实现与纯 Python 回退实现的行为等价性。

    仅当 numba 可用时运行。验证两条路径在相同输入下产出相同结果，
    含 NaN 位置、tie-breaking 顺序、realtime TENTATIVE 标记。
    """

    @pytest.fixture
    def jit_module(self):
        """获取 JIT 版本模块（numba 不可用时 skip）。"""
        from kline_analysis.indicators import _numba as indicators_numba
        if not indicators_numba.HAS_NUMBA:
            pytest.skip("numba 不可用，跳过 JIT vs 回退等价性对比")
        return indicators_numba

    @pytest.fixture
    def jit_structure(self):
        """获取 JIT 版本 structure._numba。"""
        from kline_analysis.structure import _numba as structure_numba
        if not structure_numba.HAS_NUMBA:
            pytest.skip("numba 不可用，跳过 JIT vs 回退等价性对比")
        return structure_numba

    def test_tr_equivalence(self, jit_module, indicators_fallback):
        """_compute_tr JIT 与回退结果一致。"""
        rng = np.random.default_rng(42)
        highs = rng.uniform(100, 110, size=50)
        lows = rng.uniform(90, 100, size=50)
        closes = rng.uniform(95, 105, size=50)

        jit_result = jit_module._compute_tr(highs, lows, closes)
        fallback_result = indicators_fallback._compute_tr(highs, lows, closes)
        np.testing.assert_array_equal(jit_result, fallback_result)

    def test_atr_equivalence(self, jit_module, indicators_fallback):
        """_compute_atr_wilder JIT 与回退结果一致（含 nan 位置）。"""
        rng = np.random.default_rng(42)
        tr = rng.uniform(5, 15, size=50)
        period = 14

        jit_result = jit_module._compute_atr_wilder(tr, period)
        fallback_result = indicators_fallback._compute_atr_wilder(tr, period)
        np.testing.assert_array_equal(jit_result, fallback_result)

    def test_ema_equivalence(self, jit_module, indicators_fallback):
        """_compute_ema JIT 与回退结果一致（含 nan 位置）。"""
        rng = np.random.default_rng(42)
        closes = rng.uniform(100, 200, size=50)
        period = 10
        alpha = 2.0 / (period + 1)

        jit_result = jit_module._compute_ema(closes, period, alpha)
        fallback_result = indicators_fallback._compute_ema(closes, period, alpha)
        np.testing.assert_array_equal(jit_result, fallback_result)

    def test_scan_extrema_equivalence(self, jit_structure, structure_fallback):
        """_scan_extrema JIT 与回退结果一致（含 tie-breaking）。"""
        rng = np.random.default_rng(42)
        highs = rng.uniform(100, 110, size=30)
        lows = rng.uniform(90, 100, size=30)
        order = 3

        # 历史模式
        jit_idx, jit_price, jit_peak = jit_structure._scan_extrema(
            highs, lows, order, realtime=False
        )
        fb_idx, fb_price, fb_peak = structure_fallback._scan_extrema(
            highs, lows, order, realtime=False
        )
        np.testing.assert_array_equal(jit_idx, fb_idx)
        np.testing.assert_array_equal(jit_price, fb_price)
        np.testing.assert_array_equal(jit_peak, fb_peak)

    def test_scan_extrema_realtime_equivalence(
        self, jit_structure, structure_fallback
    ):
        """_scan_extrema realtime=True 时 JIT 与回退一致（TENTATIVE 标记前提）。"""
        rng = np.random.default_rng(42)
        highs = rng.uniform(100, 110, size=30)
        lows = rng.uniform(90, 100, size=30)
        order = 3

        jit_idx, jit_price, jit_peak = jit_structure._scan_extrema(
            highs, lows, order, realtime=True
        )
        fb_idx, fb_price, fb_peak = structure_fallback._scan_extrema(
            highs, lows, order, realtime=True
        )
        np.testing.assert_array_equal(jit_idx, fb_idx)
        np.testing.assert_array_equal(jit_price, fb_price)
        np.testing.assert_array_equal(jit_peak, fb_peak)

    def test_scan_extrema_tie_breaking_equivalence(
        self, jit_structure, structure_fallback
    ):
        """tie-breaking 场景下 JIT 与回退一致。"""
        # 构造含等值最值的序列
        highs = np.array([10.0, 20.0, 20.0, 10.0, 20.0, 20.0, 10.0])
        lows = np.array([5.0, 15.0, 15.0, 5.0, 15.0, 15.0, 5.0])
        order = 2

        jit_idx, jit_price, jit_peak = jit_structure._scan_extrema(
            highs, lows, order, realtime=False
        )
        fb_idx, fb_price, fb_peak = structure_fallback._scan_extrema(
            highs, lows, order, realtime=False
        )
        np.testing.assert_array_equal(jit_idx, fb_idx)
        np.testing.assert_array_equal(jit_price, fb_price)
        np.testing.assert_array_equal(jit_peak, fb_peak)
