"""structure 模块：价格结构提取。

依据 architecture.md §4.3 与 analysis-engine plan §5.3。
从 K 线中提取 ZigZag 反转点、价格段、包络线，供形态识别使用。

核心对象：
- ``ReversalPoint`` / ``PointStatus`` / ``PoleType``：反转点数据模型（models.py）
- ``Segment`` / ``Envelope`` / ``TrendLine``：价格段、包络线与趋势线数据类（models.py）
- ``ZigZagScanner``：反转点扫描器（scanner.py）
- ``SegmentBuilder`` / ``EnvelopeFitter`` / ``TrendLineBuilder``：段、包络线与趋势线构建器
- ``DEFAULT_TOUCH_TOLERANCE``：默认包络线接触容忍度常量（envelope.py）
- ``DEFAULT_MAX_TOUCH_GAP``：默认相邻接触点最大拐点间隔常量（envelope.py）
- ``ZigZagScannerProtocol``：扫描器 Protocol（protocols.py，供依赖注入）
"""

from .envelope import (
    DEFAULT_MAX_TOUCH_GAP,
    DEFAULT_TOUCH_TOLERANCE,
    EnvelopeFitter,
)
from .models import Envelope, PointStatus, PoleType, ReversalPoint, Segment, TrendLine
from .protocols import ZigZagScannerProtocol
from .scanner import ZigZagScanner
from .segment import SegmentBuilder
from .trend import TrendLineBuilder

__all__ = [
    "DEFAULT_MAX_TOUCH_GAP",
    "DEFAULT_TOUCH_TOLERANCE",
    "Envelope",
    "EnvelopeFitter",
    "PointStatus",
    "PoleType",
    "ReversalPoint",
    "Segment",
    "SegmentBuilder",
    "TrendLine",
    "TrendLineBuilder",
    "ZigZagScanner",
    "ZigZagScannerProtocol",
]
