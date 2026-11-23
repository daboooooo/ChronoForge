"""统一异常层次。

所有 v3 模块抛出的异常均继承 ``KlineAnalysisError``，便于调用方统一捕获。
依据 architecture.md §二「失败不静默」原则。

层次结构::

    KlineAnalysisError
    ├── MarketDataError          # marketdata 子系统
    │   ├── DataValidationError
    │   └── DataFetchError
    ├── IndicatorError           # indicators 子系统
    ├── StructureError           # structure 子系统
    ├── PatternError             # patterns 子系统
    ├── SignalError              # signals 子系统
    │   ├── LookaheadError
    │   └── StateTransitionError
    ├── AnalyzerError            # analyzer 子系统
    └── ConfigError              # 跨子系统：配置/参数错误
"""

from __future__ import annotations


class KlineAnalysisError(Exception):
    """所有 v3 异常的基类。"""


# ---------------------------------------------------------------------------
# 子系统中间基类
# ---------------------------------------------------------------------------


class MarketDataError(KlineAnalysisError):
    """marketdata 子系统异常基类（数据校验、获取、缓存等）。"""


class IndicatorError(KlineAnalysisError):
    """indicators 子系统异常基类（指标计算错误等）。"""


class StructureError(KlineAnalysisError):
    """structure 子系统异常基类（反转点扫描、段构建、包络线拟合等）。"""


class PatternError(KlineAnalysisError):
    """patterns 子系统异常基类（形态识别错误等）。"""


class SignalError(KlineAnalysisError):
    """signals 子系统异常基类（信号生成、状态机、look-ahead 防护等）。"""


class AnalyzerError(KlineAnalysisError):
    """analyzer 子系统异常基类（流水线编排错误等）。"""


# ---------------------------------------------------------------------------
# 具体异常
# ---------------------------------------------------------------------------


class DataValidationError(MarketDataError):
    """数据校验失败（OHLC 逻辑错误、时间戳重复、异常跳空等）。"""


class DataFetchError(MarketDataError):
    """数据获取失败（网络错误、交易所返回异常等）。"""


class LookaheadError(SignalError):
    """Look-ahead 防护违规（使用 TENTATIVE 反转点产生信号等）。"""


class StateTransitionError(SignalError):
    """形态状态机非法迁移。"""


class ConfigError(KlineAnalysisError):
    """配置/参数错误（未注册指标、重复注册识别器、参数越界等）。

    跨子系统异常：可由 marketdata / structure / patterns / signals 等任意子系统抛出。
    """
