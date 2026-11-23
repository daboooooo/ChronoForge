"""v3 模块公共常量。

依据审核报告 L14：``AVG_VOLUME_WINDOW`` 之前在 3 处重复定义
（patterns/candle.py、signals/breakout.py、signals/vegas.py），
集中到本模块后由各处导入使用，避免取值漂移。

本模块同时集中各形态识别器共享的评分基准常量（振幅满分、持续期满分、
头肩最大点数等），避免同名同值常量散落于多个识别器文件导致取值漂移。
"""

from __future__ import annotations

# 量能计算窗口：均量窗口大小（与 candle.py / breakout.py / vegas.py 共享）
AVG_VOLUME_WINDOW: int = 20

# 指标周期默认值（cli.py / vegas.py / benchmark 共享，避免三处独立维护）
DEFAULT_ATR_PERIOD: int = 14           # ATR(14) Wilder 平滑周期
DEFAULT_ATR_MULTIPLIER: float = 1.2    # ATR 乘数（用于通道宽度）
DEFAULT_EMA_FAST_PERIOD: int = 144     # Vegas 通道快线 EMA(144)
DEFAULT_EMA_SLOW_PERIOD: int = 169     # Vegas 通道慢线 EMA(169)

# 振幅评分基准：振幅达到此值得满分（envelope_divergence 使用，30%）
AMPLITUDE_FULL_SCORE: float = 0.30

# 持续时间评分基准：index 跨度达到此值得满分
# （envelope_convergence / envelope_divergence 共享，100 根 K 线）
DURATION_FULL_SCORE_SPAN: int = 100

# 头肩/双顶/双底识别中头部候选点数上限
# （head_shoulder / double_top_bottom 共享，避免长序列过度拟合）
MAX_HEAD_POINTS: int = 7

# ---------------------------------------------------------------------------
# ATR 波动率分档常量（adaptive.py 与 breakout.py 共享，避免双模块定义不一致）
# 依据：ATR(14)/close 归一化值，按波动率水平分档调整识别/确认阈值
# ---------------------------------------------------------------------------

# ATR/close 分档阈值
LOW_VOLATILITY_ATR_RATIO: float = 0.01      # ≤ 1% → 低波动（如外汇主流对）
HIGH_VOLATILITY_ATR_RATIO: float = 0.03     # > 3% → 高波动（如加密货币 1d）
VERY_HIGH_VOLATILITY_ATR_RATIO: float = 0.05  # > 5% → 极高波动（如加密货币 1h/4h）

# 突破幅度阈值（按波动率分档，依据 chart_patterns_reference.md §7.1）
LOW_VOLATILITY_MAGNITUDE_PCT: float = 0.01   # 低波动收窄至 1%
DEFAULT_MAGNITUDE_PCT: float = 0.03           # 中等波动 3%
HIGH_VOLATILITY_MAGNITUDE_PCT: float = 0.05   # 高波动放宽至 5%
VERY_HIGH_VOLATILITY_MAGNITUDE_PCT: float = 0.08  # 极高波动上界 8%

# 量能倍数阈值
VOLUME_RATIO_NORMAL: float = 1.5      # 正常波动：向上突破需 1.5 倍均量
VOLUME_RATIO_HIGH_VOL: float = 1.2    # 极高波动：放宽至 1.2 倍（高波动日天然放量）

# ---------------------------------------------------------------------------
# 3 日原则 hold_days 按 timeframe 映射（adaptive.py 与 breakout.py 共享）
# ---------------------------------------------------------------------------
# 依据 plan §P2-H：3 日原则的"日"在不同周期下需换算为 K 线根数。
# 1d → 1 根（1 根即 1 日）；1h → 3 根（3 根 = 3 小时 ≈ 半个交易日）；
# 4h → 2 根（2 根 = 8 小时 ≈ 1 个交易日）；1w/1M → 1 根（周/月线 1 根已足够确认）。
# 非 adaptive 模式下 BreakoutConfirmator 默认 hold_days=3（固定值，不按 timeframe 适配）；
# adaptive 模式下由 AdaptiveConfig.from_atr_ratio 查此表按 timeframe 适配。
TIMEFRAME_HOLD_DAYS: dict[str, int] = {
    "5m": 12,   # 5分钟需更多根确认
    "15m": 6,
    "1h": 3,
    "4h": 2,
    "1d": 1,
    "1w": 1,
    "1M": 1,  # 月线
}
