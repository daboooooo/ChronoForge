"""ZigZag 形态识别器共享工具。

依据 chart_patterns_reference.md 各形态"代码实现"小节中的通用操作：
- 评分聚合（``clamp01`` / ``weighted_score``）
- 几何工具（直线参数、点线相对位置）
- 极点过滤（``pole_peaks_valleys``：在同类极点中按 ``order`` 取显著极值）
- 反转点对齐 / 时间跨度 / 状态判定
- 段量能提取
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from ...structure._common import split_peaks_valleys  # noqa: F401  re-export
from ...structure.models import Envelope, PointStatus, ReversalPoint
from ...utils import clamp01 as clamp01  # noqa: F401  re-export 供 zigzag 识别器统一引用

if TYPE_CHECKING:
    from ...marketdata.bar_array import BarArray


# ---------------------------------------------------------------------------
# 评分工具
# ---------------------------------------------------------------------------

# 点线相对位置判定的绝对误差下限，避免 line_val 接近 0 时相对阈值跳变
# （仅用于防止数值噪声与零点附近行为不稳定，不参与正常价格量级判定）
ABS_ERROR_FLOOR = 1e-9


def weighted_score(sub_scores: dict[str, float], weights: dict[str, float]) -> float:
    """按权重加权求和，结果截断到 ``[0, 1]``。

    ``weights`` 各项之和应为 1.0（参见 chart_patterns_reference.md 各形态评分表）。
    缺失的子项以 0 计入。
    """
    total = 0.0
    for key, w in weights.items():
        total += clamp01(sub_scores.get(key, 0.0)) * w
    return clamp01(total)


# ---------------------------------------------------------------------------
# 几何工具
# ---------------------------------------------------------------------------


def line_through(a: ReversalPoint, b: ReversalPoint) -> tuple[float, float]:
    """过两反转点的直线 ``y = k * index + b``，返回 ``(k, b)``。"""
    dx = b.index - a.index
    if dx == 0:
        return 0.0, a.pole
    k = (b.pole - a.pole) / dx
    b_ = a.pole - k * a.index
    return float(k), float(b_)


def line_value_at(k: float, b: float, index: float) -> float:
    """直线 ``y = k * x + b`` 在 ``index`` 处的取值。"""
    return k * index + b


def point_above_line(p: ReversalPoint, k: float, b: float, error_rate: float = 0.0) -> bool:
    """判定 ``p`` 是否在直线 ``y = k*x + b`` 上方（含容差）。

    ``p.pole > line_value + max(|line_value| * error_rate, ABS_ERROR_FLOOR)``。

    使用"相对容差 + 绝对下限"避免 ``line_val`` 接近 0 时阈值跳变。
    """
    line_val = line_value_at(k, b, p.index)
    threshold = max(abs(line_val) * error_rate, ABS_ERROR_FLOOR)
    return p.pole > line_val + threshold


def point_below_line(p: ReversalPoint, k: float, b: float, error_rate: float = 0.0) -> bool:
    """判定 ``p`` 是否在直线下方（含容差）。"""
    line_val = line_value_at(k, b, p.index)
    threshold = max(abs(line_val) * error_rate, ABS_ERROR_FLOOR)
    return p.pole < line_val - threshold


# ---------------------------------------------------------------------------
# 极点筛选
# ---------------------------------------------------------------------------


def pole_peaks_valleys(
    points: list[ReversalPoint],
    order: int,
    side: Literal["peak", "valley"] | None = None,
) -> list[ReversalPoint]:
    """从反转点中筛选显著峰/谷。

    在同类极点（peaks 或 valleys）中，要求极点在前后各 ``order`` 个同类极点中为最值。
    不要求唯一性：双顶/双底的两个等高极点都应保留。

    用于头肩/双顶/双底识别中"头部"候选筛选（chart_patterns_reference.md §2.1/§2.3）。

    Args:
        points: 反转点列表（按 index 升序）。
        order: 显著性窗口；前后各 ``order`` 个同类极点中需为最值。
        side: ``"peak"`` 仅返回峰，``"valley"`` 仅返回谷，``None`` 返回两者合并（按 index 升序）。
    """
    peaks, valleys = split_peaks_valleys(points)

    def _filter(group: list[ReversalPoint], take_max: bool) -> list[ReversalPoint]:
        if not group:
            return []
        n = len(group)
        result: list[ReversalPoint] = []
        for i, p in enumerate(group):
            lo = max(0, i - order)
            hi = min(n, i + order + 1)
            window_vals = [group[j].pole for j in range(lo, hi)]
            if (
                take_max
                and p.pole == max(window_vals)
                or (not take_max)
                and p.pole == min(window_vals)
            ):
                result.append(p)
        return result

    out: list[ReversalPoint] = []
    if side in (None, "peak"):
        out.extend(_filter(peaks, take_max=True))
    if side in (None, "valley"):
        out.extend(_filter(valleys, take_max=False))
    out.sort(key=lambda rp: rp.index)
    return out


def filter_confirmed_envelopes(envelopes: list[Envelope]) -> list[Envelope]:
    """过滤包络线列表，排除起点的 ``TENTATIVE`` 状态包络。

    用于 envelope 形态识别入口处的 look-ahead 防护：包络线的起点为
    ``TENTATIVE`` 时，拟合参数可能不稳定，需排除。
    与 v1 行为一致：不过滤 ``TENTATIVE`` 终点（正在形成中的 envelope
    仍有参考价值，如突破信号）。

    Args:
        envelopes: 原始包络线列表。

    Returns:
        仅含起点为 ``CONFIRMED`` 状态的包络线列表（终点状态不限）。
    """
    return [e for e in envelopes if e.start_point.status != PointStatus.TENTATIVE]


# ---------------------------------------------------------------------------
# 反转点对齐与跨度
# ---------------------------------------------------------------------------


def _point_pole_body_range(p: ReversalPoint) -> tuple[float, float]:
    """反转点价格区间（对齐 v1_legacy ``_get_pole_body_range``）。

    peak（pole 为 high）：区间 ``(body, pole)``；valley（pole 为 low）：
    区间 ``(pole, body)``。``pole >= body`` 恒为 peak（high ≥ max(open, close)）。
    """
    if p.pole >= p.body:
        return (p.body, p.pole)
    return (p.pole, p.body)


def points_level_gap(a: ReversalPoint, b: ReversalPoint) -> float:
    """两个反转点价格区间的水平间隙（对齐 v1 ``_points_level_gap``）。

    若两区间重叠返回 0，否则返回区间之间的间隙距离。用于"等高对齐"判定：
    间隙越小，两点的"水平线"越接近。注意与单纯的 ``|a.pole - b.pole|``
    不同：仅当实体区间分离时才产生非零间隙（引线差忽略）。
    """
    low1, high1 = _point_pole_body_range(a)
    low2, high2 = _point_pole_body_range(b)
    if high1 < low2:
        return low2 - high1
    if high2 < low1:
        return low1 - high2
    return 0.0


def points_level_aligned(
    a: ReversalPoint,
    b: ReversalPoint,
    threshold: float,
) -> bool:
    """两点是否水平对齐（价格区间间隙 ≤ threshold）。"""
    return points_level_gap(a, b) <= threshold


def time_span(points: list[ReversalPoint]) -> int:
    """点列表首末 index 跨度。"""
    if not points:
        return 0
    return points[-1].index - points[0].index


def has_tentative(points: list[ReversalPoint]) -> bool:
    """是否存在 ``TENTATIVE`` 状态的反转点（look-ahead 防护）。"""
    return any(p.status == PointStatus.TENTATIVE for p in points)


def avg_amplitude(points: list[ReversalPoint]) -> float:
    """相邻反转点 pole 差的均值（用于自适应阈值）。"""
    if len(points) < 2:
        return 0.0
    total = 0.0
    for i in range(1, len(points)):
        total += abs(points[i].pole - points[i - 1].pole)
    return total / (len(points) - 1)


def compute_amplitudes(points: list[ReversalPoint]) -> list[float]:
    """相邻反转点 pole 差的绝对值序列。

    返回长度 ``len(points) - 1`` 的列表，``out[i] = |points[i+1].pole - points[i].pole|``。
    用于扩散/收敛等形态识别中扩散段与收敛段的振幅序列计算，
    避免在多个识别器中重复推导式构造。

    Args:
        points: 反转点列表（按 index 升序）。

    Returns:
        相邻反转点 pole 差的绝对值序列；``len(points) < 2`` 时返回空列表。
    """
    if len(points) < 2:
        return []
    return [abs(points[i].pole - points[i - 1].pole) for i in range(1, len(points))]


# ---------------------------------------------------------------------------
# 段量能 / 形态破坏判定
# ---------------------------------------------------------------------------


def segment_volume_sum(bars: BarArray, start_idx: int, end_idx: int) -> float:
    """``[start_idx, end_idx]`` 区间内 K 线成交量之和。"""
    if start_idx > end_idx:
        start_idx, end_idx = end_idx, start_idx
    start_idx = max(0, start_idx)
    end_idx = min(len(bars) - 1, end_idx)
    total = 0.0
    for i in range(start_idx, end_idx + 1):
        total += float(bars[i].volume)
    return total


def is_point_breaking_pattern(
    candidate: ReversalPoint,
    reference: ReversalPoint,
    is_peak_scenario: bool,
) -> bool:
    """形态破坏判定（chart_patterns_reference.md §2.1）。

    - 头肩顶（peak 场景）：candidate 实体 > reference.pole 才算破坏（仅引线刺破不算）。
    - 头肩底（valley 场景）：candidate 实体 < reference.pole 才算破坏。

    Args:
        candidate: 待检测的点。
        reference: 形态参照极值（如头部 pole）。
        is_peak_scenario: ``True`` 为顶形态（破坏 = 实体创新高），``False`` 为底形态。
    """
    if is_peak_scenario:
        return candidate.body > reference.pole
    return candidate.body < reference.pole


# ---------------------------------------------------------------------------
# Envelope 形态共享构造（envelope_convergence / envelope_divergence 共用）
# ---------------------------------------------------------------------------


def envelope_pair_extra_data(
    peak: Envelope,
    valley: Envelope,
    extra_fields: dict[str, float | int | bool],
) -> dict[str, object]:
    """构造 envelope 对形态的 ``extra_data`` 字典。

    集中 ``peak_envelope`` / ``valley_envelope`` 子字典构造逻辑，
    避免 envelope_convergence 与 envelope_divergence 重复编写。

    Args:
        peak: 峰包络线。
        valley: 谷包络线。
        extra_fields: 形态特有字段（如 ``overlap_ratio`` / ``convergence_degree`` /
            ``divergence_degree`` / ``apex_index`` / ``amplitude_expansion`` /
            ``index_span``），与 envelope 子字典合并到结果。

    Returns:
        合并后的 ``extra_data`` 字典。
    """
    data: dict[str, object] = {
        "peak_envelope": {
            "start_index": peak.start_point.index,
            "end_index": peak.end_point.index,
            "k": peak.k,
            "b": peak.b,
            "weight": peak.weight,
            "start_pole": peak.start_point.pole,
            "end_pole": peak.end_point.pole,
        },
        "valley_envelope": {
            "start_index": valley.start_point.index,
            "end_index": valley.end_point.index,
            "k": valley.k,
            "b": valley.b,
            "weight": valley.weight,
            "start_pole": valley.start_point.pole,
            "end_pole": valley.end_point.pole,
        },
    }
    data.update(extra_fields)
    return data


def envelope_pair_geometry(
    peak: Envelope,
    valley: Envelope,
) -> tuple[int, int, float]:
    """计算 envelope 对形态的公共几何字段。

    返回 ``(start_index, end_index, volatility)``：
    - ``start_index`` / ``end_index``：两条包络线 index 区间的并集
    - ``volatility``：``max(peak_span, valley_span) / |peak.start.pole|``

    Args:
        peak: 峰包络线。
        valley: 谷包络线。

    Returns:
        ``(start_index, end_index, volatility)``。
    """
    start_index = min(peak.start_point.index, valley.start_point.index)
    end_index = max(peak.end_point.index, valley.end_point.index)
    peak_span = abs(peak.end_point.pole - peak.start_point.pole)
    valley_span = abs(valley.end_point.pole - valley.start_point.pole)
    denom = peak.start_point.pole if peak.start_point.pole != 0 else 1.0
    volatility = max(peak_span, valley_span) / abs(denom)
    return start_index, end_index, volatility


def envelope_pair_involved_tentative(
    peak: Envelope,
    valley: Envelope,
) -> bool:
    """检查 envelope 对形态是否含 TENTATIVE 端点。

    Args:
        peak: 峰包络线。
        valley: 谷包络线。

    Returns:
        任意端点为 ``TENTATIVE`` 时返回 ``True``。
    """
    return has_tentative(
        [
            peak.start_point,
            peak.end_point,
            valley.start_point,
            valley.end_point,
        ]
    )
