"""structure 子系统共享工具函数。

集中存放基于 ``ReversalPoint`` / ``Envelope`` 模型的纯函数，
被 ``structure`` 子系统内部及下游 ``patterns`` / ``signals`` 子系统复用。

依据 architecture.md §6.4 依赖方向：本模块仅依赖 ``structure.models``，
不依赖下游子系统，避免循环导入。
"""

from __future__ import annotations

from .models import PointStatus, PoleType, ReversalPoint

# ---------------------------------------------------------------------------
# 极点判定
# ---------------------------------------------------------------------------


def is_peak(p: ReversalPoint) -> bool:
    """``p`` 是否为峰（HH 或 LH）。"""
    return p.pole_type in (PoleType.HH, PoleType.LH)


def is_valley(p: ReversalPoint) -> bool:
    """``p`` 是否为谷（HL 或 LL）。"""
    return p.pole_type in (PoleType.HL, PoleType.LL)


# ---------------------------------------------------------------------------
# 峰谷拆分
# ---------------------------------------------------------------------------


def split_peaks_valleys(
    points: list[ReversalPoint],
) -> tuple[list[ReversalPoint], list[ReversalPoint]]:
    """将反转点列表按 ``pole_type`` 拆分为 ``(peaks, valleys)``。

    与 ``pole_peaks_valleys`` 的区别：本函数为**纯拆分**，不做显著性筛选，
    保留所有同类极点。适用于包络线拟合等需要全部极点的场景。

    Args:
        points: 反转点列表（按 index 升序）。

    Returns:
        ``(peaks, valleys)`` 元组，各自按原始顺序保留。
    """
    peaks = [p for p in points if is_peak(p)]
    valleys = [p for p in points if is_valley(p)]
    return peaks, valleys


# ---------------------------------------------------------------------------
# TENTATIVE 过滤（look-ahead 防护）
# ---------------------------------------------------------------------------


def filter_confirmed_points(points: list[ReversalPoint]) -> list[ReversalPoint]:
    """过滤反转点列表，排除 ``TENTATIVE`` 状态的点。

    用于形态识别入口处的 look-ahead 防护：实时模式下末段
    ``effective_order = max(1, order - 1)`` 根 K 线内的极点为 ``TENTATIVE``，
    可能随新 K 线变化，需在识别前排除。

    Args:
        points: 原始反转点列表。

    Returns:
        仅含 ``CONFIRMED`` 状态反转点的列表。
    """
    return [p for p in points if p.status != PointStatus.TENTATIVE]
