"""V3 基准测试（快照对比）。

从 golden benchmark JSON 加载预期输出，重新执行 V3 全链路算法，
逐字段验证结果一致性。任何差异都会导致测试失败，
用于捕获重构/优化引入的回归。

测试覆盖：
  - TestReversalPoints: ZigZagScanner 输出的反转点 (orders 5/9/13)
  - TestEnvelopes: EnvelopeFitter 输出的包络线
    (3 种 touch_tolerance 参数组合 × 3 orders = 9 个子测试)
  - TestInputIntegrity: 输入数据哈希校验（防止测试数据被修改）

运行方式：
    python3 -m pytest tests/v3/structure/test_envelope_benchmark.py -v

更新 golden data：
    python3 tools/kline/generate_benchmark.py --tail 5000
    cp tests/fixtures/kline/benchmark_v3_btc_1h_*.json tests/fixtures/kline/golden_v3_btc_1h.json
"""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent.parent.parent
sys.path.insert(0, str(ROOT))

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.envelope import EnvelopeFitter

# ──────────────────────────────────────────────────────────
# 路径
# ──────────────────────────────────────────────────────────
DATA_FILE = ROOT / "tests" / "fixtures" / "kline" / "BTC_USDT-1h.feather"
GOLDEN_FILE = ROOT / "tests" / "fixtures" / "kline" / "golden_v3_btc_1h.json"


# ──────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def benchmark() -> dict:
    """加载 golden benchmark JSON。"""
    if not GOLDEN_FILE.exists():
        pytest.skip(
            f"Golden data not found at {GOLDEN_FILE}. "
            f"Run `python3 tools/kline/generate_benchmark.py --tail 5000` first."
        )
    with open(GOLDEN_FILE, encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture(scope="module")
def bars(benchmark: dict) -> BarArray:
    """从数据源重建 BarArray。"""
    n = benchmark["bar_count"]
    # 加载全部数据后截取相同的尾部
    df = pd.read_feather(str(DATA_FILE))

    col_map = {}
    for col in df.columns:
        low = col.lower()
        if low in ("datetime", "timestamp", "date", "time"):
            col_map[col] = "date"
        elif low in ("open", "high", "low", "close", "volume", "vol"):
            col_map[col] = low if low != "vol" else "volume"
    if col_map:
        df = df.rename(columns=col_map)

    if n < len(df):
        df = df.tail(n).copy()

    bars_list: list[Bar] = []
    for _, row in df.iterrows():
        ts = row["date"].to_pydatetime()
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        bars_list.append(Bar(
            timestamp=ts,
            open=float(row["open"]),
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            volume=float(row["volume"]),
            symbol="BTC/USDT",
            timeframe=Timeframe.H1,
        ))
    return BarArray.from_bars(bars_list)


# ──────────────────────────────────────────────────────────
# 反转点测试
# ──────────────────────────────────────────────────────────

class TestReversalPoints:
    """ZigZagScanner 输出反转点一致性测试。"""

    @pytest.mark.parametrize("order_str,expected_info", [
        ("5",  pytest.param({"order": 5},  id="order=5")),
        ("9",  pytest.param({"order": 9},  id="order=9")),
        ("13", pytest.param({"order": 13}, id="order=13")),
    ])
    def test_point_count(
        self, benchmark: dict, bars: BarArray, order_str: str, expected_info: dict
    ):
        """验证反转点数量与 golden data 一致。"""
        expected_data = benchmark["reversal_points"][order_str]
        scanner = ZigZagScanner(is_realtime=False)
        order = int(order_str)
        points = scanner.scan(bars, order)
        assert len(points) == expected_data["count"], (
            f"order={order}: expected {expected_data['count']} points, "
            f"got {len(points)}"
        )

    @pytest.mark.parametrize("order_str", ["5", "9", "13"])
    def test_point_details(
        self, benchmark: dict, bars: BarArray, order_str: str
    ):
        """逐点验证反转点的 index / pole / body / pole_type 与 golden data 一致。

        对于大数据集，最多验证前 200 个点 + 后 20 个点，避免单个失败淹没全部结果。
        """
        expected_points = benchmark["reversal_points"][order_str]["points"]
        order = int(order_str)
        scanner = ZigZagScanner(is_realtime=False)
        actual_points = scanner.scan(bars, order)

        assert len(actual_points) == len(expected_points), (
            f"order={order}: point count mismatch "
            f"(expected {len(expected_points)}, got {len(actual_points)})"
        )

        # 抽样验证：前 200 + 后 20
        check_indices = list(range(min(200, len(expected_points))))
        if len(expected_points) > 200:
            check_indices.extend(range(len(expected_points) - 20, len(expected_points)))

        mismatches: list[str] = []
        for i in check_indices:
            ap, ep = actual_points[i], expected_points[i]
            diffs = []
            if int(ap.index) != ep["index"]:
                diffs.append(f"index: {ap.index} != {ep['index']}")
            if abs(float(ap.pole) - ep["pole"]) > 1e-4:
                diffs.append(f"pole: {ap.pole} != {ep['pole']}")
            if abs(float(ap.body) - ep["body"]) > 1e-4:
                diffs.append(f"body: {ap.body} != {ep['body']}")
            if ap.pole_type.value != ep["pole_type"]:
                diffs.append(f"pole_type: {ap.pole_type.value} != {ep['pole_type']}")
            if ap.status.value != ep["status"]:
                diffs.append(f"status: {ap.status.value} != {ep['status']}")
            if diffs:
                mismatches.append(f"  point[{i}] (idx={ap.index}): {'; '.join(diffs)}")

        assert not mismatches, (
            f"order={order}: {len(mismatches)} points differ from golden data:\n"
            + "\n".join(mismatches[:20])  # 最多显示 20 个差异
        )


# ──────────────────────────────────────────────────────────
# 包络线测试
# ──────────────────────────────────────────────────────────

def _extract_envelope_config_keys(benchmark: dict) -> list[tuple[str, dict]]:
    """从 benchmark JSON 提取所有 envelope 配置的 (key, cfg_info)。"""
    envs = benchmark.get("envelopes", {})
    result: list[tuple[str, dict]] = []
    for key, info in envs.items():
        result.append((key, info))
    return sorted(result, key=lambda x: x[0])


ENVELOPE_KEYS = None  # 延迟计算


@pytest.fixture(scope="module")
def envelope_keys(benchmark: dict) -> list[tuple[str, dict]]:
    """动态获取所有 envelope 配置。"""
    return _extract_envelope_config_keys(benchmark)


class TestEnvelopes:
    """EnvelopeFitter 输出包络线一致性测试。"""

    def _id_from_info(self, info: dict) -> str:
        return f"order={info['order']}/{info['config_name']}"

    def test_envelope_count(
        self, benchmark: dict, bars: BarArray,
        envelope_keys: list[tuple[str, dict]],
    ):
        """验证各配置下的包络线数量。"""
        scanner = ZigZagScanner(is_realtime=False)
        failures: list[str] = []

        for key, info in envelope_keys:
            order = info["order"]
            cfg = info["config"]
            points = scanner.scan(bars, order)
            fitter = EnvelopeFitter(**cfg)
            envelopes = fitter.fit(points, min_points=3)
            actual_total = len(envelopes)
            expected_total = info["total_count"]

            if actual_total != expected_total:
                failures.append(
                    f"  {self._id_from_info(info)}: "
                    f"total count {actual_total} != {expected_total}"
                )
                continue

            # 分别统计 peak/valley
            actual_peaks = sum(
                1 for e in envelopes
                if e.start_point.pole_type in ("HH", "LH")
            )
            actual_valleys = sum(
                1 for e in envelopes
                if e.start_point.pole_type in ("HL", "LL")
            )
            if actual_peaks != info["peak_count"]:
                failures.append(
                    f"  {self._id_from_info(info)}: "
                    f"peak count {actual_peaks} != {info['peak_count']}"
                )
            if actual_valleys != info["valley_count"]:
                failures.append(
                    f"  {self._id_from_info(info)}: "
                    f"valley count {actual_valleys} != {info['valley_count']}"
                )

        assert not failures, (
            f"{len(failures)} envelope config(s) have count mismatches:\n"
            + "\n".join(failures[:15])
        )

    def test_envelope_details(
        self, benchmark: dict, bars: BarArray,
        envelope_keys: list[tuple[str, dict]],
    ):
        """逐条验证包络线字段（含 touch_indexes / breakout_idx）。"""
        scanner = ZigZagScanner(is_realtime=False)
        all_mismatches: list[str] = []

        for key, info in envelope_keys:
            order = info["order"]
            cfg = info["config"]
            points = scanner.scan(bars, order)
            fitter = EnvelopeFitter(**cfg)
            actual_envelopes = fitter.fit(points, min_points=3)

            # 按 pole_type 分组比较
            for category, expected_list, actual_filter_fn in [
                ("peak", info["peak_envelopes"],
                 lambda e: e.start_point.pole_type in ("HH", "LH")),
                ("valley", info["valley_envelopes"],
                 lambda e: e.start_point.pole_type in ("HL", "LL")),
            ]:
                actual = sorted(
                    [e for e in actual_envelopes if actual_filter_fn(e)],
                    key=lambda e: (e.start_point.index, e.end_point.index),
                )
                expected = sorted(
                    expected_list,
                    key=lambda x: (x["start_idx"], x["end_idx"]),
                )

                if len(actual) != len(expected):
                    all_mismatches.append(
                        f"  {self._id_from_info(info)}/{category}: "
                        f"count {len(actual)} != {len(expected)}"
                    )
                    continue

                for i, (ae, ee) in enumerate(zip(actual, expected)):
                    diffs = []
                    if ae.start_point.index != ee["start_idx"]:
                        diffs.append(f"start_idx: {ae.start_point.index} != {ee['start_idx']}")
                    if ae.end_point.index != ee["end_idx"]:
                        diffs.append(f"end_idx: {ae.end_point.index} != {ee['end_idx']}")
                    if abs(ae.k - ee["k"]) > 1e-10:
                        diffs.append(f"k: {ae.k} != {ee['k']}")
                    if abs(ae.b - ee["b"]) > 1e-6:
                        diffs.append(f"b: {ae.b} != {ee['b']}")
                    if ae.weight != ee["weight"]:
                        diffs.append(f"weight: {ae.weight} != {ee['weight']}")
                    if abs(ae.movable_distance - ee["movable_distance"]) > 1e-6:
                        diffs.append(
                            f"movable_distance: {ae.movable_distance} != "
                            f"{ee['movable_distance']}"
                        )
                    actual_touches = [p.index for p in ae.touch_pivots]
                    if actual_touches != ee["touch_indexes"]:
                        diffs.append(
                            f"touch_indexes: {actual_touches} != {ee['touch_indexes']}"
                        )
                    actual_breakout = (
                        ae.breakout_pivot.index
                        if ae.breakout_pivot is not None
                        else None
                    )
                    if actual_breakout != ee["breakout_idx"]:
                        diffs.append(
                            f"breakout_idx: {actual_breakout} != {ee['breakout_idx']}"
                        )
                    if diffs:
                        all_mismatches.append(
                            f"  {self._id_from_info(info)}/{category}[{i}] "
                            f"({ae.start_point.index}→{ae.end_point.index}): "
                            + "; ".join(diffs)
                        )

                # 控制输出量
                if len(all_mismatches) >= 30:
                    break
            if len(all_mismatches) >= 30:
                break

        assert not all_mismatches, (
            f"{len(all_mismatches)} envelope mismatches found:\n"
            + "\n".join(all_mismatches)
        )


# ──────────────────────────────────────────────────────────
# 输入数据完整性校验
# ──────────────────────────────────────────────────────────

class TestInputIntegrity:
    """验证输入数据未被意外修改。"""

    def test_data_hash_matches(
        self, benchmark: dict, bars: BarArray,
    ):
        """输入数据 OHLCV 的 SHA256 哈希应与 golden data 一致。"""
        opens, highs, lows, closes, volumes, _ = bars.to_struct_arrays()
        raw = np.column_stack([
            opens, highs, lows, closes, volumes
        ]).tobytes()
        actual_hash = hashlib.sha256(raw).hexdigest()
        expected_hash = benchmark["input_hash"]

        assert actual_hash == expected_hash, (
            "Input data hash mismatch! The data file or tail count may have changed.\n"
            f"  Expected: {expected_hash}\n"
            f"  Actual:   {actual_hash}\n"
            "If this is intentional, regenerate golden data with:\n"
            "  python3 tools/kline/generate_benchmark.py --tail 5000"
        )

    def test_bar_count(self, benchmark: dict, bars: BarArray):
        """K 线数量应与 golden data 记录的一致。"""
        assert len(bars) == benchmark["bar_count"], (
            f"Bar count mismatch: {len(bars)} != {benchmark['bar_count']}"
        )
