"""EnvelopeFitter：ZigZag Pivot Wick 包络线拟合。

依据 docs/00 K线的包络线.md（ZigZag Pivot Wick Envelope 规范）。

算法原理（整体替换 v1_legacy ``peak_valley`` 的暴力窗口枚举）：

- 候选线：由两个同类拐点影线边界（body / pole）确定的直线，每对锚点
  4 种端点组合（影线边界即"是否接触 / 是否突破"状态变化的临界几何点）；
- 锚点约束：两锚点之间的同类拐点 pole 不得突破线段本体，否则候选无效；
- 延伸评分：从第二锚点向后延伸至第一个突破拐点（或序列末尾），
  统计影线接触点数（tolerance 内的贴近也计为接触，突破优先判定）；
- 触点间距约束（max_touch_gap）：延伸段中距上一接触点超过 max_touch_gap
  个同类拐点即视同突破（截断、从该拐点重启），防止远古拐点拟合的线
  在数学上"罩住"后续长期数据而永不终止（§15 未覆盖的失效情形）；
- 评分：接触点数最大优先，其次 closeness（线与扫描区间内拐点集合的
  平均相对距离，越小越贴近）；
- 终止与重启：突破即终止（end = 突破拐点的前一个拐点），保存的线
  下一轮搜索从突破拐点重新开始（§15）；被丢弃的线（接触数不足）不算
  覆盖，从下一个拐点逐点推进（§9）；无突破的有效线延伸至序列末尾并结束；
- 有效线：接触点数 >= min_points（默认 3，含两个锚点）。

镜像约定：valley 组拟合前将价格取负（pole' = -pole，body' = -body），
镜像后与 peak 完全同构；输出时将 k / b 反向还原。
"""

from __future__ import annotations

import numpy as np

from ..exceptions import ConfigError
from ._common import is_peak, split_peaks_valleys
from .models import Envelope, ReversalPoint
from .protocols import EnvelopeFitterProtocol

# 默认接触容忍度（规范 §7：epsilon = 0.5%）
DEFAULT_TOUCH_TOLERANCE: float = 0.005

# 默认相邻接触点最大拐点间隔（防止超长无接触延伸罩住后续全部数据）
DEFAULT_MAX_TOUCH_GAP: int = 40


class EnvelopeFitter(EnvelopeFitterProtocol):
    """ZigZag Pivot Wick 包络线拟合器。

    对 peak / valley 两组拐点独立拟合（valley 镜像为 peak 处理），
    输出按拐点序列自动分段的动态包络线列表。

    几何约束（上包络线，下包络线镜像）：
    - 后续同类拐点的 pole（High）不得超过包络线，违反即突破；
    - 接触 = 线在拐点影线内，或与 pole 的相对距离 <= touch_tolerance；
    - 突破判定优先于容忍度（BREAKOUT > TOUCH_TOLERANCE）。
    """

    def __init__(
        self,
        touch_tolerance: float = DEFAULT_TOUCH_TOLERANCE,
        max_touch_gap: int | None = DEFAULT_MAX_TOUCH_GAP,
    ) -> None:
        """初始化拟合器。

        Args:
            touch_tolerance: 接触容忍度（相对距离），处于线下方但与 pole
                相对距离 <= 该值的拐点计为接触。默认 0.005 (0.5%)。
            max_touch_gap: 相邻接触点最大拐点间隔（同类拐点个数）。
                延伸段中距上一接触点超过该间隔的拐点视同突破（截断、
                重启搜索）。None 表示不限制（规范 §15 字面语义）。
                默认 40。

        Raises:
            ConfigError: 参数不合法时抛出（对齐 architecture.md 异常约定）。
        """
        if not 0 <= touch_tolerance < 1:
            raise ConfigError(
                f"Touch tolerance must be in [0, 1), got {touch_tolerance}"
            )
        if max_touch_gap is not None and int(max_touch_gap) < 1:
            raise ConfigError(
                f"Max touch gap must be >= 1 or None, got {max_touch_gap}"
            )
        self.touch_tolerance = touch_tolerance
        self.max_touch_gap = (
            int(max_touch_gap) if max_touch_gap is not None else None
        )

    def fit(
        self,
        points: list[ReversalPoint],
        min_points: int = 3,
    ) -> list[Envelope]:
        """拟合包络线。

        Args:
            points: 反转点列表（含 TENTATIVE，由调用方决定过滤策略）。
            min_points: 最少接触点数（含两个锚点），低于 2 时按 2 处理。

        Returns:
            包络线列表（peak / valley 分组内各自按 start index 升序）。
        """
        min_touches = max(int(min_points), 2)
        if len(points) < min_touches:
            return []

        peaks, valleys = split_peaks_valleys(points)

        envelopes: list[Envelope] = []
        for group in (peaks, valleys):
            envelopes.extend(self._fit_group(group, min_touches))

        return envelopes

    def _fit_group(
        self,
        points: list[ReversalPoint],
        min_touches: int,
    ) -> list[Envelope]:
        """对同类拐点（peak 或 valley）拟合包络线（规范 §18 状态机）。"""
        n = len(points)
        if n < min_touches:
            return []

        points = sorted(points, key=lambda p: p.index)
        peak_group = is_peak(points[0])

        # 镜像坐标（规范 §21）：peak → (pole, body) = (High, BodyTop)；
        # valley → (-Low, -BodyBottom)，取负后与 peak 同构
        # （numpy 数组化供 _best_line_from 向量化扫描）
        xs = np.asarray([p.index for p in points], dtype=np.int64)
        pol = np.asarray(
            [p.pole if peak_group else -p.pole for p in points], dtype=np.float64
        )
        bod = np.asarray(
            [p.body if peak_group else -p.body for p in points], dtype=np.float64
        )

        envelopes: list[Envelope] = []
        s = 0
        while s < n:
            best = self._best_line_from(xs, pol, bod, s)
            if best is None:
                # 无有效候选线，从下一个拐点继续
                s += 1
                continue

            touches, _mean_dist, k, b, breakout, touch_idx = best
            end_i = breakout - 1 if breakout is not None else n - 1

            # movable_distance 对齐 v1 语义：触点上不违反接触约束的
            # 最大向上（镜像空间）平移余量——影线内接触为 pole - line，
            # tolerance 接触为 ε·|line| - (line - pole)，恒 >= 0；
            # valley 还原后取负（向下平移余量）
            tol = self.touch_tolerance
            shifts: list[float] = []
            for ti in touch_idx:
                e = k * xs[ti] + b
                if e <= pol[ti]:
                    # 影线内接触：平移至 pole 为止（v1 语义）
                    shifts.append(float(pol[ti] - e))
                else:
                    # tolerance 接触：剩余容忍余量
                    shifts.append(float(tol * abs(e) - (e - pol[ti])))
            max_shift = min(shifts)
            movable = max_shift if peak_group else -max_shift

            envelope = Envelope(
                start_point=points[s],
                end_point=points[end_i],
                k=float(k) if peak_group else float(-k),
                b=float(b) if peak_group else float(-b),
                weight=touches,
                movable_distance=movable,
                touch_pivots=tuple(points[ti] for ti in touch_idx),
                breakout_pivot=(
                    points[breakout] if breakout is not None else None
                ),
            )
            if touches >= min_touches:
                envelopes.append(envelope)
                if breakout is None:
                    # 有效线延伸至序列末尾，该组覆盖完成
                    break
                # 保存的线：突破拐点成为下一轮搜索起点（规范 §15）
                s = breakout
            else:
                # 丢弃的线不算覆盖：从下一个拐点逐点推进（规范 §9）
                s += 1

        return envelopes

    def _best_line_from(
        self,
        xs: np.ndarray,
        pol: np.ndarray,
        bod: np.ndarray,
        s: int,
    ) -> tuple[int, float, float, float, int | None, list[int]] | None:
        """从起点 s 搜索最优候选线（镜像坐标，规范 §10-§13）。

        枚举 (s, j) 锚点对的 4 种影线边界端点组合：
        - 两锚点之间的拐点 pole 越线 → 候选无效（线段被穿透）；
        - 第二锚点之后延伸至第一个突破拐点，统计接触数；
        - 最优 = 接触数最大，其次平均相对距离最小（先到先得保证确定性）。

        实现为 numpy 向量化扫描（mid 段穿透 any 检查 + 延伸段突破
        argmax 定位 + 接触点稀疏处理），逐点判定语义与标量循环一致。

        Returns:
            (touch_count, mean_dist, k, b, breakout, touch_indexes) 或 None。
        """
        n = len(xs)
        tol = self.touch_tolerance
        max_gap = self.max_touch_gap
        x0 = int(xs[s])
        y0_body = float(bod[s])
        y0_pole = float(pol[s])

        best: tuple[int, float, float, float, int | None, list[int]] | None = (
            None
        )
        best_touches = 0
        best_dist = 0.0

        for j in range(s + 1, n):
            dx = int(xs[j]) - x0
            if dx == 0:
                continue
            pj = float(pol[j])

            # 中段（s, j）与延伸段 (j, n) 的数组切片
            xs_mid = xs[s + 1 : j]
            pol_mid = pol[s + 1 : j]
            xs_ext = xs[j + 1 : n]
            pol_ext = pol[j + 1 : n]
            has_mid = xs_mid.size > 0
            has_ext = xs_ext.size > 0

            for y0 in (y0_body, y0_pole):
                for y1 in (float(bod[j]), pj):
                    k = (y1 - y0) / dx
                    b = y0 - k * x0

                    # --- 中段：穿透检查 + 接触统计 ---
                    if has_mid:
                        e_mid = k * xs_mid + b
                        # 锚点间穿透 → 线段无效（规范 §11）
                        if bool((pol_mid > e_mid).any()):
                            continue
                        abs_mid = np.abs(e_mid)
                        abs_mid = np.where(abs_mid == 0.0, 1.0, abs_mid)
                        touch_mid_mask = (e_mid - pol_mid) <= tol * abs_mid
                        mid = (np.nonzero(touch_mid_mask)[0] + (s + 1)).tolist()
                        # 锚点距离贡献计入 closeness（镜像价格可能为负，取绝对值）
                        dist_sum = (y0 - y0_pole) / (abs(y0) or 1.0) + (
                            (y1 - pj) / (abs(y1) or 1.0)
                        )
                        dist_sum += float(((e_mid - pol_mid) / abs_mid).sum())
                        count = 2 + xs_mid.size
                    else:
                        mid = []
                        dist_sum = (y0 - y0_pole) / (abs(y0) or 1.0) + (
                            (y1 - pj) / (abs(y1) or 1.0)
                        )
                        count = 2

                    # --- 延伸段：定位突破点 + 接触统计 ---
                    breakout: int | None = None
                    ext: list[int] = []
                    if has_ext:
                        e_ext = k * xs_ext + b
                        broke_mask = pol_ext > e_ext
                        if bool(broke_mask.any()):
                            # 第一个突破拐点（相对位置）
                            bo_rel = int(np.argmax(broke_mask))
                        else:
                            bo_rel = e_ext.size

                        # 有效前缀内接触判定
                        e_v = e_ext[:bo_rel]
                        pol_v = pol_ext[:bo_rel]
                        abs_v = np.abs(e_v)
                        abs_v = np.where(abs_v == 0.0, 1.0, abs_v)
                        touch_mask = (e_v - pol_v) <= tol * abs_v

                        # 触点间距约束：距上一接触点超过 max_gap 个拐点的
                        # 非接触点视同突破截断。接触点稀疏，顺序处理。
                        end_rel = bo_rel
                        if max_gap is not None:
                            touch_pos = np.nonzero(touch_mask)[0]
                            # last_touch 相对位置：j 对应 -1（ext 起点 j+1）
                            prev = -1
                            cut = None
                            for tp in touch_pos:
                                if prev + max_gap + 1 < int(tp):
                                    cut = prev + max_gap + 1
                                    break
                                prev = int(tp)
                            if cut is None and prev + max_gap + 1 < bo_rel:
                                cut = prev + max_gap + 1
                            if cut is not None:
                                end_rel = cut

                        if end_rel > 0:
                            ext = (
                                np.nonzero(touch_mask[:end_rel])[0] + (j + 1)
                            ).tolist()
                            dist_sum += float(
                                ((e_v[:end_rel] - pol_v[:end_rel]) / abs_v[:end_rel]).sum()
                            )
                            count += end_rel

                        # 终止点 = 突破与 gap 截断的先到者：
                        # end_rel <= bo_rel 恒成立（gap 截断只在突破前缀内
                        # 触发），故 end_rel 即有效终止位置；end_rel 到达
                        # 序列末尾（无突破且无截断）时无终止点
                        if end_rel < e_ext.size:
                            breakout = j + 1 + end_rel

                    touches = 2 + len(mid) + len(ext)
                    mean_dist = dist_sum / count
                    if (
                        best is None
                        or touches > best_touches
                        or (touches == best_touches and mean_dist < best_dist)
                    ):
                        best_touches = touches
                        best_dist = mean_dist
                        touch_idx = [s]
                        touch_idx.extend(mid)
                        touch_idx.append(j)
                        touch_idx.extend(ext)
                        best = (touches, mean_dist, k, b, breakout, touch_idx)

        return best
