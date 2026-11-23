"""patterns 形态识别与评分模块。

依据 architecture.md §4.4 与 analysis-engine plan §5.4。
识别 ZigZag 图表形态与 K 线蜡烛形态，并计算标准度评分。
依赖方向：marketdata → indicators → structure → patterns。

核心对象：
- ``Pattern`` / ``PatternDirection`` / ``AggregatedPatterns`` / ``CandlePattern``：
  形态数据模型（models.py）
- ``PatternRecognizer`` / ``PatternRegistry``：识别器协议与注册表（registry.py）
- ``ZigZagDispatcher`` / ``DEFAULT_ORDERS``：多层 order 调度器（dispatcher.py）
- ``PatternConfig`` / ``RecognitionContext``：识别上下文（context.py）

子模块：
- ``candle``：蜡烛形态识别器（``CandleRecognizer``）。

Note:
    ``CandleRecognizer`` 为**独立子系统**，基于最近 3 根 K 线（去包含处理后）
    的特征组合识别短期反转形态，不依赖 ZigZag 反转点 / 段 / 包络线结构，
    因此不实现 ``PatternRecognizer`` Protocol、不注册到 ``PatternRegistry``、
    不接入 ``ZigZagDispatcher`` 主流程。调用方需直接实例化并传入
    ``bars`` / ``indicators`` / ``market_profile``。
"""

from .candle import CandleRecognizer
from .context import PatternConfig, RecognitionContext
from .dispatcher import DEFAULT_ORDERS, ZigZagDispatcher
from .models import (
    AggregatedPatterns,
    CandlePattern,
    Pattern,
    PatternDirection,
    PatternType,
)
from .registry import PatternRecognizer, PatternRegistry

__all__ = [
    "AggregatedPatterns",
    "CandlePattern",
    "CandleRecognizer",
    "DEFAULT_ORDERS",
    "Pattern",
    "PatternConfig",
    "PatternDirection",
    "PatternRecognizer",
    "PatternRegistry",
    "PatternType",
    "RecognitionContext",
    "ZigZagDispatcher",
]
