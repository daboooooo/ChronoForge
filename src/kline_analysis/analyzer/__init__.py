"""analyzer 分析流水线编排模块。

依据 architecture.md §4.6。

核心对象：
- ``AnalysisResult``：分析流水线不可变快照（result.py）
- ``AnalysisPipeline``：编排入口，全量 + 增量（pipeline.py）
- ``ReplayEngine``：滚动回放引擎，消除历史形态识别的未来信息泄露（replay.py）
- ``PatternStore``：SQLite 持久化层，存储回放结果支持查询（storage.py）
- ``main``：CLI 入口（cli.py）

依赖方向：``analyzer`` 依赖 ``marketdata`` / ``indicators`` / ``structure`` /
``patterns`` / ``signals`` 全部模块，是分析链路的顶层编排者。
"""

from .pipeline import AnalysisPipeline
from .replay import ReplayEngine, ReplayEvent, ReplayPattern
from .result import AnalysisResult
from .storage import PatternStore

__all__ = [
    "AnalysisPipeline",
    "AnalysisResult",
    "PatternStore",
    "ReplayEngine",
    "ReplayEvent",
    "ReplayPattern",
]
