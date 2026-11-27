"""滚动回放引擎：按反转点确认事件驱动形态重算，消除未来信息泄露。

核心思路（P0-A，依据 docs/plans/2026-08-02-historical-pattern-precision.md）：

1. 全量扫描得到所有反转点（带 order 层级，历史模式 all CONFIRMED）
2. 按 ``confirm_index = point.index + effective_order`` 排序为事件序列，
   其中 ``effective_order = max(1, order - 1)``（与 scanner 扫描窗口半径一致）
3. 逐个激活反转点，用当前已确认子集（累积列表，不裁剪窗口）重新识别形态（``run``）
4. 每个形态记录 ``first_seen_index``（首次对回放可见的 K 线 index）

回放引擎只处理**已确认的历史数据**：注入的 scanner 应为
``is_realtime=False``，使所有反转点 ``status == CONFIRMED``，
再由 ``confirm_index`` 模拟"何时可见"。这样可在离线数据上严格复现
"逐根 K 线只用已收盘数据识别形态"的语义。

**复杂度说明**：``run`` 对每个事件用当前 order 的**全量已确认累积列表**
（不裁剪窗口）调用 ``recognize_with_points`` 重新识别形态。实际复杂度为
``O(events × active_points × recognizer_complexity)``，即对每个 order 层级
为 ``O(N_order² × R)``。这与早期文档描述的"区间重算"不同——当前实现为
全量子集重算以保证等式不变式，未做窗口裁剪优化。后续如需性能优化，
可在 ``active_by_order[order]`` 上按新点前后 ``max_window`` 个反转点裁剪。

**无 look-ahead 不变式**：对任意回放结果 ``r``，
``r.first_seen_index >= r.pattern.end_index + effective_order(r.pattern.order)``。
当 ``run`` 使用全量已确认反转点子集（不做窗口裁剪）时，若触发事件的
反转点恰为形态的末段反转点，进一步满足等式
``r.first_seen_index == r.pattern.end_index + effective_order``——
形态恰在其最后反转点确认时首次可见。
（注：信号层突破检查起点为 ``end_index + order + 1``，比回放可见时间
``end_index + order - 1`` 晚 2 根，属保守余量，见 ``signals/breakout.py``。）

依据 architecture.md §4.3 / §4.4 / §7.4（ZigZag 反转点确认延迟 =
``effective_order = max(1, order - 1)`` 根 K 线，与扫描窗口半径一致）。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from ..exceptions import ConfigError
from ..structure.models import ReversalPoint
from ..structure.protocols import ZigZagScannerProtocol

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..patterns.context import PatternConfig
    from ..patterns.dispatcher import ZigZagDispatcher
    from ..patterns.models import Pattern


@dataclass(frozen=True)
class ReplayEvent:
    """反转点确认事件。

    - ``point``：ZigZag 反转点。
    - ``order``：扫描窗口层级（反转点确认需 ``effective_order =
      max(1, order - 1)`` 根 K 线，与扫描窗口半径一致）。
    - ``confirm_index``：反转点确认时的 K 线索引 =
      ``min(point.index + effective_order, n - 1)``。
      回放时只有 ``confirm_index <= as_of`` 的事件视为"已可见"，
      早于该时刻的形态识别不得使用此反转点，避免未来信息泄露。
    """

    point: ReversalPoint
    order: int
    confirm_index: int


@dataclass(frozen=True)
class ReplayPattern:
    """回放识别结果：形态 + 首次可见时间。

    - ``pattern``：识别出的形态（已标记 ``order``）。
    - ``first_seen_index``：形态首次对回放可见的 K 线 index，
      等于触发事件的 ``confirm_index``。回测/信号只能在此时刻之后生成，
      确保 ``first_seen_index >= pattern.end_index + max(1, pattern.order - 1)``。
    """

    pattern: Pattern
    first_seen_index: int


class ReplayEngine:
    """滚动回放引擎。

    Args:
        scanner: ZigZag 反转点扫描器。必须为历史模式（``is_realtime=False``），
            使全量扫描返回 CONFIRMED 反转点，由 ``confirm_index`` 模拟确认时机。
            误传实时 scanner 会抛 ``ConfigError``（TENTATIVE 反转点破坏不变式）。
        dispatcher: 形态调度器，提供 ``recognize_with_points`` 单步识别能力。
            仅 ``run`` 需要；单独使用 ``build_event_sequence`` 可不传。
        indicators: 指标包。仅 ``run`` 需要。
        config: 形态识别配置。仅 ``run`` 需要。
        market_profile: 市场画像。仅 ``run`` 需要。

    Raises:
        ConfigError: ``scanner.is_realtime=True``（实时 scanner 不允许回放）。
    """

    def __init__(
        self,
        scanner: ZigZagScannerProtocol,
        *,
        dispatcher: ZigZagDispatcher | None = None,
        indicators: IndicatorBundle | None = None,
        config: PatternConfig | None = None,
        market_profile: MarketProfile | None = None,
    ) -> None:
        # P0-6: 回放引擎只处理已确认的历史数据，注入的 scanner 必须为
        # is_realtime=False，使全量扫描返回 CONFIRMED 反转点，
        # 再由 confirm_index 模拟"何时可见"。若误传实时 scanner，
        # 反转点 status=TENTATIVE 会破坏无 look-ahead 不变式。
        if scanner.is_realtime:
            raise ConfigError(
                "ReplayEngine 要求历史模式 scanner（is_realtime=False），"
                "实时 scanner 的 TENTATIVE 反转点会破坏无 look-ahead 不变式。"
                "请使用 ZigZagScanner(is_realtime=False) 构造。"
            )
        self._scanner = scanner
        self._dispatcher = dispatcher
        self._indicators = indicators
        self._config = config
        self._market_profile = market_profile

    @property
    def scanner(self) -> ZigZagScannerProtocol:
        """注入的反转点扫描器。"""
        return self._scanner

    def build_event_sequence(
        self,
        bars: BarArray,
        orders: Sequence[int] = (5, 9, 13),
    ) -> list[ReplayEvent]:
        """构建反转点确认事件序列，按 ``confirm_index`` 升序。

        对每个 ``order`` 层级独立扫描反转点，再合并为统一事件序列。
        反转点 ``index`` ∈ [effective_order, n-1]（末段 effective_order 根内
        右侧窗口截断但仍扫描），``confirm_index = min(index + effective_order, n-1)``，
        恒在数据范围内 [2*effective_order, n-1]。

        Args:
            bars: 完整 K 线序列（历史已收盘数据）。
            orders: ZigZag 扫描窗口层级，默认 (5, 9, 13)。

        Returns:
            按 ``(confirm_index, order)`` 升序稳定排列的 ``ReplayEvent`` 列表。
            同一确认时刻的事件按 order 升序（小窗口优先），便于 ``run``
            增量识别时按层级依次激活。
        """
        n = len(bars)
        events: list[ReplayEvent] = []
        for order in orders:
            # 对齐 scanner 语义：effective_order = max(1, order - 1)
            effective_order = max(1, order - 1)
            points = self._scanner.scan(bars, order)
            for p in points:
                events.append(
                    ReplayEvent(
                        point=p,
                        order=order,
                        confirm_index=min(p.index + effective_order, n - 1),
                    )
                )
        # 稳定排序：先按 confirm_index，再按 order（同确认时刻小窗口优先）
        events.sort(key=lambda e: (e.confirm_index, e.order))
        return events

    def run(
        self,
        bars: BarArray,
        orders: Sequence[int] = (5, 9, 13),
    ) -> list[ReplayPattern]:
        """执行完整滚动回放，返回所有历史可见形态（无未来信息泄露）。

        每当某 order 的反转点 ``E`` 被确认（``confirm_index =
        E.index + effective_order``，``effective_order = max(1, order - 1)``），
        用当前已确认反转点子集（``index <= E.index``）重新识别形态。
        新出现的形态 ``first_seen_index = E.index + effective_order``。

        实现采用全量已确认子集（不裁剪窗口），保证等式
        ``first_seen_index == pattern.end_index + effective_order`` 成立：
        形态恰在其最后反转点确认时首次可见，既不提前（look-ahead）也不漏检。

        Args:
            bars: 完整 K 线序列（历史已收盘数据）。
            orders: ZigZag 扫描窗口层级，默认 (5, 9, 13)。

        Returns:
            ``ReplayPattern`` 列表，按 ``first_seen_index`` 升序排列。
            同 ``(type, end_index)`` 仅保留 ``total_score`` 最高者（去重）；
            分数相同时保留首次可见者（``first_seen_index`` 更小）。

        Raises:
            ConfigError: 未注入识别依赖（dispatcher/indicators/config/market_profile）。
        """
        self._require_recognition_deps()
        # 类型收窄：_require_recognition_deps 已校验非 None，但 mypy 无法跨方法推断
        assert self._dispatcher is not None
        assert self._indicators is not None
        assert self._config is not None
        assert self._market_profile is not None

        events = self.build_event_sequence(bars, orders)
        if not events:
            return []

        n = len(bars)
        max_index = n - 1
        # P0-7: 去重 key 对齐 deduplicate_patterns（_common.py），保留 total_score 最高者。
        # double_top/double_bottom 使用 (type, start_index, end_index) 3 维 key，
        # 允许同一 end_index 对应多个不同 start_index 的嵌套配对；
        # 其他类型使用 (type, end_index) 2 维 key。
        # 遇到重复时保留高分形态；分数相同时保留 first_seen_index 更小者（更早可见）。
        best_by_key: dict[tuple[str, int] | tuple[str, int, int], ReplayPattern] = {}

        # P1-9: 按全局 confirm_index 顺序处理事件（events 已由
        # build_event_sequence 按 (confirm_index, order) 升序排列）。
        # 旧逻辑按 order 分组处理，导致 order=5 的 confirm_index=100 事件
        # 可能先于 order=9 的 confirm_index=95 事件处理，违反全局时间顺序。
        # 新逻辑为每个 order 维护独立的 active_points 列表，按全局事件序列
        # 依次激活，确保 first_seen_index 严格单调非降。
        active_by_order: dict[int, list[ReversalPoint]] = {order: [] for order in orders}

        for ev in events:
            order = ev.order
            active_by_order[order].append(ev.point)
            # 用该 order 当前已确认子集识别（全量子集，保证等式不变式）
            raw_patterns = self._dispatcher.recognize_with_points(
                bars,
                active_by_order[order],
                self._indicators,
                self._config,
                self._market_profile,
                max_index,
            )
            for p in raw_patterns:
                key: tuple[str, int] | tuple[str, int, int]
                if p.type in ("double_top", "double_bottom"):
                    key = (p.type, p.start_index, p.end_index)
                else:
                    key = (p.type, p.end_index)
                tagged = replace(p, order=order)
                candidate = ReplayPattern(
                    pattern=tagged,
                    first_seen_index=ev.confirm_index,
                )
                existing = best_by_key.get(key)
                # 保留高分；分数相同保留首次可见者（严格 > 不替换）
                if existing is None or tagged.total_score > existing.pattern.total_score:
                    best_by_key[key] = candidate

        # 按 first_seen_index 升序输出（稳定排序）
        results = sorted(best_by_key.values(), key=lambda r: r.first_seen_index)
        return results

    def _require_recognition_deps(self) -> None:
        """校验 ``run`` 所需的识别依赖已注入。"""
        missing = [
            name
            for name, dep in (
                ("dispatcher", self._dispatcher),
                ("indicators", self._indicators),
                ("config", self._config),
                ("market_profile", self._market_profile),
            )
            if dep is None
        ]
        if missing:
            raise ConfigError(
                f"ReplayEngine.run 缺少识别依赖: {missing}，"
                f"请在构造函数注入 dispatcher/indicators/config/market_profile"
            )
