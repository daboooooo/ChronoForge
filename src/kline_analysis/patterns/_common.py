"""形态识别器共享工具。

集中存放多个识别器重复使用的辅助函数：
- ``bar_timestamp``：从 K 线数组安全取时间戳（各识别器用于填充 Pattern.start/end_timestamp）
- ``deduplicate_patterns``：同 ``type``+``end_index`` 仅保留 ``total_score`` 最高者

常量 ``AVG_VOLUME_WINDOW`` 集中定义在 ``kline_analysis.constants`` 模块，
本模块 re-export 便于 patterns 子系统内统一引用。

依据 architecture.md §6.4 依赖方向：本模块位于 ``patterns`` 子系统内部，
不依赖 ``signals`` 等下游子系统，避免循环导入。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..constants import AVG_VOLUME_WINDOW  # noqa: F401  re-export 供 patterns 子系统使用

if TYPE_CHECKING:
    from ..marketdata.bar_array import BarArray
    from .models import Pattern


# ---------------------------------------------------------------------------
# 时间戳提取
# ---------------------------------------------------------------------------


def bar_timestamp(bars: BarArray, index: int) -> float:
    """从 K 线数组安全取时间戳。

    Args:
        bars: K 线数组。
        index: K 线在数组中的下标。

    Returns:
        ``bars[index].timestamp`` 对应的 UNIX 秒时间戳。
        ``index`` 越界时返回 ``0.0``（与历史实现保持一致，
        调用方可在越界场景下从反转点回退取值）。
    """
    if 0 <= index < len(bars):
        return bars[index].timestamp.timestamp()
    return 0.0


# ---------------------------------------------------------------------------
# 形态去重
# ---------------------------------------------------------------------------


def deduplicate_patterns(patterns: list[Pattern]) -> list[Pattern]:
    """形态去重。

    去重 key 按形态类型区分（对齐 V1 行为差异）：

    - ``double_top`` / ``double_bottom``：使用 ``(type, start_index, end_index)`` 为 key。
      V1 的 ``find_doubleheads`` 允许同一 end_index 对应多个不同 start_index
      的嵌套配对（同一 head1 可配多个 head2），因此需要 start_index 维度区分。
    - 其他所有类型：使用 ``(type, end_index)`` 为 key，同 ``type``+``end_index``
      仅保留 ``total_score`` 最高者（architecture.md §4.4 与
      chart_patterns_reference.md §9.3）。不同 order 层级或不同滑动窗口
      识别到的多个变体，保留评分最优的供下游信号使用。

    Args:
        patterns: 待去重的形态列表。

    Returns:
        去重后的形态列表（顺序不保证，调用方如需排序请自行处理）。
    """
    seen: dict[tuple[str, int] | tuple[str, int, int], Pattern] = {}
    for p in patterns:
        key: tuple[str, int] | tuple[str, int, int]
        if p.type in ("double_top", "double_bottom"):
            key = (p.type, p.start_index, p.end_index)
        else:
            key = (p.type, p.end_index)
        existing = seen.get(key)
        if existing is None or p.total_score > existing.total_score:
            seen[key] = p
    return list(seen.values())
