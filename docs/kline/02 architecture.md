# kline_analysis K 线技术与图表形态分析架构

| 项 | 值 |
|---|---|
| 文档类型 | 架构文档（kline_analysis 包的技术架构权威参考） |
| 状态 | 生效 v3.4（与 chronoforge 依赖单向：chronoforge → kline_analysis，.importlinter 第三契约） |
| 依据 | src/kline_analysis/ 包实况（analyzer/indicators/patterns/signals/structure） |
| 最后核对 | 2026-11-27（台账 D7） |

> **当前版本**: v3.4 (2026-09-12) | [版本历史](#十版本历史)

本文档是 `kline_analysis` 项目的技术架构权威参考。

项目定位聚焦于 **K 线技术分析与图表形态分析**，不涉及账户管理与实盘交易。核心能力覆盖：**数据获取 → 指标计算 → 结构提取 → 形态识别 → 信号生成** 的完整分析链路。

## 本文档关系

| 文档 | 角色 | 与本文档的关系 |
| --- | --- | --- |
| [chart_patterns_reference.md](./01 chart_patterns_reference.md) | 形态识别权威参考 | `structure` / `patterns` / `signals` 模块的实现依据（当前仅覆盖形态分类与头肩型，其余章节待补充） |
| [vegas_channel.md](./00 vegas_channel.md) | 维加斯通道指标 | `indicators` / `signals` 模块的实现依据 |
| [00 K线的包络线.md](./00 K线的包络线.md) | 包络线算法规范 | `structure.EnvelopeFitter` 的实现依据 |

> 注：`00 kelly_position_sizing.md` 涉及仓位与交易决策，超出当前项目分析定位，不在本架构中实现。

***

## 一、概述与设计目标

### 1.1 项目定位

`kline_analysis` 是一个专注于 K 线技术分析与图表形态分析的 Python 分析库，提供从行情数据到分析信号的完整能力。

| 维度 | 定位 |
| --- | --- |
| 核心能力 | 数据获取、技术指标、结构提取、形态识别、信号生成 |
| 用户 | 量化研究员、技术分析师 |
| 使用方式 | Python SDK、CLI |
| 技术形态 | 模块化单体库，单机运行 |

### 1.2 设计目标

1. **模块化而非层级化**：用平级领域模块替代垂直分层，降低认知负担。
2. **单一职责**：每个模块只负责一类明确任务，可独立开发、测试、替换。
3. **接口即契约**：模块间通过 Protocol、不可变数据对象交互。
4. **聚焦分析**：只做分析与信号生成，不做交易执行与账户管理。
5. **最小化**：基础设施用标准库或宿主服务解决，不自建非必要模块。

### 1.3 非目标（YAGNI）

| 排除项 | 理由 |
| --- | --- |
| 实盘交易执行 | 项目聚焦分析，交易由外部系统承接 |
| 账户与资金管理 | 属于交易决策范畴，超出分析定位 |
| 多用户系统 | 单机分析库，无需多用户隔离 |
| 仓位管理与风控 | 属于交易决策范畴 |
| 回测引擎 | 交易回测需账户与撮合，超出范围 |
| ML / 强化学习模型 | 未来可选扩展，不在当前核心范围 |
| 事件总线 / 可观测性模块 | 单进程库用直接调用与标准库 logging 即可 |
| REST / WebSocket 服务 | 作为 Phase 2 可选扩展，非核心 |
| 超高频 tick 级策略 | 基于「收盘价确认」哲学，信号在 K 线收盘后产生 |

***

## 二、设计原则

1. **领域优先，去层级化**：按业务领域划分平级模块，不采用多层垂直分层。
2. **显式依赖注入**：核心对象通过构造函数注入，禁止全局状态。
3. **不可变数据对象**：`Bar`、`Pattern`、`Signal` 等核心数据使用 `frozen dataclass`。
4. **失败不静默**：数据校验失败抛 `DataValidationError`，参数越界抛 `ConfigError`。
5. **文档-代码同步**：每个识别器、信号生成器的 docstring 引用对应文档章节。
6. **收盘价确认哲学**：所有信号在 K 线收盘后产生，不基于盘中未确认数据。
7. **基础设施最小化**：日志用 `logging`，配置用构造参数，通信用函数返回值，不自建模块。

***

## 三、模块架构总览

采用 **6 个平级模块** 的浅层结构，无多余基础设施层。

```text
┌──────────────────────────────────────────────────────────┐
│                      接入层                               │
│                    CLI / Python SDK                       │
└────────────────────────────┬─────────────────────────────┘
                             │
                      ┌──────▼──────┐
                      │  analyzer   │  编排入口
                      └──────┬──────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
        ▼                    ▼                    ▼
┌──────────────┐    ┌────────────────┐    ┌──────────────┐
│  marketdata  │───▶│   indicators   │    │   signals    │
└──────────────┘    └───────┬────────┘    └──────▲───────┘
                            │                    │
                            ▼                    │
                     ┌──────────────┐            │
                     │   structure  │            │
                     └──────┬───────┘            │
                            │                    │
                            ▼                    │
                     ┌──────────────┐            │
                     │   patterns   │────────────┘
                     └──────────────┘
```

### 3.1 模块清单

| 模块 | 一句话职责 |
| --- | --- |
| `marketdata` | K 线获取、校验、缓存、标准化 |
| `indicators` | 技术指标计算（ATR、EMA、维加斯通道等） |
| `structure` | ZigZag 反转点、价格段、包络线 |
| `patterns` | 图表形态与蜡烛形态识别 + 评分 |
| `signals` | 突破确认、假突破过滤、信号组合、形态状态机 |
| `analyzer` | 分析流水线编排，统一入口 |

> **基础设施约定**：日志统一用 Python `logging`；配置通过构造函数参数注入；模块间通信用函数返回值，不引入事件总线。
>
> **共享工具**：`kline_analysis/` 根目录的 `constants.py`（跨模块常量）、`exceptions.py`（`ConfigError` / `KlineAnalysisError` / `DataValidationError` 等自定义异常）、`utils.py`（`clamp01` / `avg_volume` 等工具函数）作为跨模块基础设施，被各领域模块按需引用，不构成独立领域模块。

***

## 四、各模块详细设计

### 4.1 `marketdata` 数据与市场

**职责**：所有行情数据的唯一入口，屏蔽不同数据源差异，输出统一 `BarArray`。

**核心对象**：

```python
@dataclass(frozen=True)
class Bar:
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float | None = None
    symbol: str = ""
    timeframe: Timeframe = Timeframe.H1
    is_closed: bool = True  # look-ahead 防护：run_incremental 拒绝未收盘 K 线

class DataSource(Protocol):
    def fetch_bars(self, symbol: str, timeframe: Timeframe, start: datetime, end: datetime) -> BarArray: ...
    def list_symbols(self, market: Market) -> list[str]: ...
    def fetch_corporate_actions(self, symbol: str, start: datetime, end: datetime) -> list[CorporateAction]: ...

class MarketProfile:
    def for_market(self, market: Market) -> MarketProfile: ...
    def is_trading_hours(self, timestamp: datetime) -> bool: ...

class BarValidator:
    def validate(self, bars: BarArray, profile: MarketProfile) -> ValidationResult: ...

class DataCache:
    def get(self, key: str) -> BarArray | None: ...
    def set(self, key: str, bars: BarArray, ttl: timedelta, *, symbol: str, timeframe: Timeframe, start: datetime, end: datetime) -> None: ...

class CachedDataSource:
    """DataSource 装饰器：为 fetch_bars 结果自动缓存，透明叠加在具体适配器之上。"""
    ...
```

**关键设计**：

- 提供 `BarArray` 作为跨模块统一数据表示，内部维护 list + numpy 双视图，按需懒转换。

- 时区统一用 UTC 存储，展示层按 `MarketProfile.timezone` 转换。

***

### 4.2 `indicators` 技术指标

**职责**：计算与 K 线对齐的技术指标序列。

**核心对象**：

```python
class Indicator(Protocol):
    def compute(self, bars: BarArray) -> IndicatorResult: ...

class IndicatorRegistry:
    def register(self, name: str, factory: Callable[..., Indicator]): ...
    def get(self, name: str, **params) -> Indicator: ...

class ATR(Indicator): ...
class EMA(Indicator): ...
class VegasChannel(Indicator): ...
class MultiVegasChannel(Indicator): ...  # 聚合 4 组倍数参数（0.5×/1×/2×/4×）
```

**关键设计**：

- 维加斯通道完整实现 [vegas_channel.md](./00 vegas_channel.md) 全部内容：4 组倍数参数（0.5×/1×/2×/4×，由 `VegasChannel` 1× + `MultiVegasChannel` 聚合实现）、5 状态分类、通道宽度统计。

- `MultiVegasChannel` 一次 `compute` 计算 4 组倍数参数（0.5×/1×/2×/4×）的 Vegas 通道，聚合为 `MultiVegasChannelResult`；`IndicatorBundle.vegas_multi` 为可选字段（默认 `None`，向后兼容），供 UI 4 色绘制使用。JSON 导出见 [test\_vector/prepare\_chart\_data.py](../test_vector/prepare_chart_data.py) 的 `vegas_to_dict`（紧凑编码：NaN→null，浮点 round(2)）。

- ATR / EMA 等递归指标可用 numba 加速热路径；`EMA`/`ATR` 实例带 `weakref(bars)+len` 结果缓存，`analyzer/cli.py` 将同一 `ema_144`/`ema_169` 实例注入 `VegasChannel`，复用 pipeline 已算 EMA（避免重复计算）。`ATR`/`EMA` 序列前 `period-1` 位为 `nan`（warmup 期，TR 的 nan 会向后续 ATR 值传播）。

***

### 4.3 `structure` 基础结构

**职责**：从 K 线中提取 ZigZag 反转点、价格段、包络线，供形态识别使用。

**核心对象**：

```python
@dataclass(frozen=True)
class ReversalPoint:
    index: int
    timestamp: float
    pole: float
    body: float
    pole_type: PoleType  # HH / LH / HL / LL
    status: PointStatus  # CONFIRMED / TENTATIVE

@dataclass(frozen=True)
class Segment:
    start_point: ReversalPoint
    end_point: ReversalPoint
    direction: Literal["rising", "falling"]  # end.pole > start.pole 为 rising，否则（含相等）为 falling
    k: float
    b: float
    volatility: float  # 段内波动率
    index_span: int  # 段跨度（K 线根数）
    total_volume: float  # 段内成交量总和
    average_volume: float  # 段内平均成交量

@dataclass(frozen=True)
class Envelope:
    start_point: ReversalPoint
    end_point: ReversalPoint
    k: float
    b: float
    weight: int  # 影线接触点数量（含起点/终点锚点）
    movable_distance: float = 0.0  # 可移动距离：Peak 正值（向上平移余量），Valley 负值
    touch_pivots: tuple[ReversalPoint, ...] = ()  # 接触点序列（按 index 升序，含两个锚点）
    breakout_pivot: ReversalPoint | None = None  # 突破拐点（或触点间距截断点）；None=延伸至序列末尾
    # __eq__/__hash__ 按 (start_point.index, end_point.index) 判等，不看 k/b/weight

class ZigZagScanner:
    def scan(self, bars: BarArray, order: int) -> list[ReversalPoint]: ...

class SegmentBuilder:
    def build(self, points: list[ReversalPoint], bars: BarArray | None = None) -> list[Segment]: ...

class EnvelopeFitter:
    def __init__(self, touch_tolerance: float = 0.005, max_touch_gap: int | None = 40) -> None: ...
    def fit(self, points: list[ReversalPoint], min_points: int = 3) -> list[Envelope]: ...
```

**关键设计**：

- ZigZag 扫描窗口语义：`scan(bars, order)` 内部换算为 `effective_order = max(1, order - 1)` 作为实际窗口半径（对齐 v1 `argrelextrema` 语义）；对每个 `i ∈ [effective_order, n)` 判定窗口 `[i - effective_order, i + effective_order]`（右侧不足时 clip 截断，首尾各 `effective_order` 根仍参与扫描）；窗口内多个等值最值时**首个出现者胜出**（argmax/argmin first-occurrence tie-breaking）；peak/valley 判定互斥（先 peak 后 valley）。

- `Segment.direction`：`end.pole > start.pole` 为 `rising`，否则（含相等）为 `falling`。

- `PointStatus.TENTATIVE` 是 look-ahead 防护核心：实时模式下末段 `effective_order = max(1, order - 1)` 根 K 线内的极点为待确认状态（与扫描窗口半径一致），不参与信号。

- 包络线算法（`EnvelopeFitter`，依据 [00 K线的包络线.md](./00 K线的包络线.md)）：ZigZag Pivot Wick 动态几何包络线。peak/valley 两组拐点独立拟合（valley 镜像为 peak 同构处理）；候选线由两锚点影线边界端点（body/pole 各 2 组合）确定，锚点间 pole 越线的候选无效，第二锚点后延伸至第一个突破拐点；接触 = 线在拐点影线内或与 pole 相对距离 ≤ `touch_tolerance`（突破判定优先于容忍度）；最优候选按接触数最大、平均相对距离最小选择；有效线（接触数 ≥ `min_points`）保存后从突破拐点重启搜索，丢弃线从下一拐点逐点推进；`max_touch_gap` 限制相邻接触点的拐点间隔，防止远古拐点拟合的超长线罩住后续数据（超限视同突破截断）。`movable_distance` 对齐 v1 语义：影线内接触为 pole − line，tolerance 接触为 ε·|line| − (line − pole)，取触点最小值（peak 恒 ≥ 0，valley 取负恒 ≤ 0）。

***

### 4.4 `patterns` 形态识别与评分

**职责**：识别 ZigZag 图表形态、K 线蜡烛形态，并计算标准度评分。

**核心对象**：

```python
class PatternRecognizer(Protocol):
    def recognize(self, ctx: RecognitionContext) -> list[Pattern]: ...

class PatternRegistry:
    def register(self, pattern_type: str, recognizer: PatternRecognizer): ...
    def list_recognizers(self) -> list[str]: ...

class ZigZagDispatcher:
    def dispatch(self, ctx: RecognitionContext, orders: Sequence[int] | None = None, *, precomputed_order: int | None = None) -> list[Pattern]: ...
    def top_n(self, patterns: list[Pattern], n: int = 5) -> AggregatedPatterns: ...

class CandleRecognizer:
    """K 线蜡烛形态识别器（独立子系统，不实现 PatternRecognizer Protocol，不注册到 PatternRegistry）。"""
    def recognize(self, bars: BarArray, indicators: IndicatorBundle, market_profile: MarketProfile) -> list[CandlePattern]: ...
```

**关键设计**：

- 规则识别器全部基于 [chart_patterns_reference.md](./01 chart_patterns_reference.md)。

- 评分作为识别器后处理，跨形态聚合由 `ZigZagDispatcher.top_n()` 负责（返回 `AggregatedPatterns`）。

- `dispatch` 的 `precomputed_order` 参数用于跳过重复 ZigZag 扫描（M10 优化）。

- `CandleRecognizer` 为独立子系统（K 线级形态），不注册到 `PatternRegistry`，以 `BarArray` + `IndicatorBundle` + `MarketProfile` 为输入，输出 `CandlePattern` 列表。

- order 5/9/13 三层调度 + 去重（`deduplicate_patterns`，位于 `patterns/_common.py`）：key 按形态类型区分——`double_top` / `double_bottom` 使用 `(type, start_index, end_index)` 三维 key（保留同一 end\_index 对应多个 start\_index 的嵌套配对，对齐 V1 `find_doubleheads` 行为）；其余类型使用 `(type, end_index)` 二维 key，仅保留 `total_score` 最高者（跨 order 层级，非保留最大 order）。

***

### 4.5 `signals` 信号生成

**职责**：将形态转化为分析信号，处理突破确认、假突破、信号组合与形态生命周期。

**核心对象**：

```python
class BreakoutConfirmator:
    """3 日原则持有天数 hold_days 双模式：非 adaptive 固定 3；adaptive 按
    constants.TIMEFRAME_HOLD_DAYS 查表（1d→1, 4h→2, 1h→3）。切换 --adaptive
    后 4h/1d/1w 的确认窗口随之变化，回测结果不可直接对比。"""
    def confirm(self, pattern: Pattern, bars: BarArray, indicators: IndicatorBundle, profile: MarketProfile) -> ConfirmationResult: ...

class FalseBreakoutDetector:
    def detect(self, pattern: Pattern, bars: BarArray, result: ConfirmationResult | None = None) -> bool: ...

class SignalCombiner:
    def combine(self, signals: list[Signal]) -> CombinedSignal: ...
    def combine_by_direction(self, signals: list[Signal]) -> list[CombinedSignal]: ...

class MultiTimeframeResonance:
    # 注意：inputs 为 MultiTFAnalysisInput（非 AnalysisResult），避免 signals → analyzer 反向依赖（§6.4）
    def check(self, inputs: dict[Timeframe, MultiTFAnalysisInput], ctx: MultiTFContext) -> ResonanceResult: ...

class PatternStateMachine:
    """单形态状态机：DETECTED → CONFIRMED → TRIGGERED → FAILED/EXPIRED。"""
    def transition(self, event: PatternEvent) -> PatternStatus: ...
    def reset(self) -> PatternStatus: ...

class PatternStateManager:
    """多形态状态管理器：维护 pattern → PatternStateMachine 映射。"""
    def transition(self, pattern: Pattern, event: PatternEvent) -> PatternStatus: ...
    def is_processed(self, pattern: Pattern) -> bool: ...
    def reset(self, pattern: Pattern | None = None) -> None: ...
    def get_machine(self, pattern: Pattern) -> PatternStateMachine: ...
    def get_status(self, pattern: Pattern) -> PatternStatus: ...
    def is_terminal(self, pattern: Pattern) -> bool: ...

class SignalGenerator:
    def generate(self, patterns: list[Pattern], indicators: IndicatorBundle, bars: BarArray, profile: MarketProfile, *, resonance_score: float = 0.5) -> list[Signal]: ...
    def generate_combined(self, patterns: list[Pattern], indicators: IndicatorBundle, bars: BarArray, profile: MarketProfile, *, resonance_score: float = 0.5) -> list[CombinedSignal]: ...

class VegasSignalScorer:
    """Vegas 通道信号评分器，配合 VegasSignalGenerator 使用。"""
    ...

class VegasSignalGenerator:
    """基于 Vegas 通道（EMA 144/169）生成 A/B/C 三类信号。"""
    ...

@dataclass(frozen=True)
class MultiTFAnalysisInput:
    """多周期共振输入：AnalysisResult 的精简投影，避免 signals 反向依赖 analyzer。"""
    dominant_direction: SignalDirection | None
    latest_signal_score: float
    latest_signal_index: int
    timeframe: Timeframe

@dataclass(frozen=True)
class Signal:
    signal_id: str  # 确定性 ID（SHA1 前 16 位），幂等去重
    index: int
    timestamp: float
    direction: SignalDirection
    entry_price: float
    source: SignalSource
    score: float  # 0-100 分制
    pattern_type: str = ""
    stop_loss_hint: float | None = None  # 分析结论，非交易指令
    target_hint: float | None = None  # 分析结论，非交易指令
    decision_timestamp: float | None = None  # Look-ahead 审计
    data_available_until: float | None = None  # Look-ahead 审计

@dataclass(frozen=True)
class SignalContext:
    """信号生成上下文（预留扩展点，当前 generate/confirm 使用独立参数而非此聚合类）。"""
    bars: BarArray
    indicators: IndicatorBundle
    profile: MarketProfile
```

**关键设计**：

- 突破确认遵循收盘价原则、3 日原则、成交量配合。`confirm` 接收 `indicators` 用于 ATR 归一化幅度阈值。

- `FalseBreakoutDetector.detect` 可选接收 `ConfirmationResult`，跳过未确认形态。

- `MultiTimeframeResonance.check` 使用 `MultiTFAnalysisInput`（非 `AnalysisResult`）作为输入，刻意避免 `signals → analyzer` 反向依赖（§6.4）。

- 形态生命周期：`DETECTED → CONFIRMED → TRIGGERED → FAILED / EXPIRED`。

  - `PatternStateMachine`：单形态状态机，管理单个形态的生命周期迁移。

  - `PatternStateManager`：多形态状态管理器，跨 `generate()` 调用持久化形态状态，
    通过稳定 key（`type:start_index:end_index:order`）关联同一形态的不同实例，
    供 `SignalGenerator` 跳过已处理形态（`TRIGGERED` / `FAILED` / `EXPIRED`），
    支持增量分析场景。`order` 维度隔离同一形态在不同 order 层级下的状态（P1-16 修复）。

- `SignalGenerator.generate` 的 `resonance_score` 参数由 `MultiTimeframeAnalyzer` 注入（默认 0.5 中性），用于多周期共振评分加权。

- `SignalContext` 为预留扩展点（有测试覆盖），当前 `generate` / `confirm` 使用独立参数而非此聚合类，未来可用于简化长参数列表。

- 信号仅描述分析结论（方向、强度、形态来源），不包含交易指令或仓位建议。

- 信号作为 `AnalysisResult` 的一部分返回，消费者直接读取，无需事件订阅。

***

### 4.6 `analyzer` 分析流水线编排

**职责**：编排分析模块的执行顺序，提供统一的分析入口。

**核心对象**：

```python
class AnalysisPipeline:
    def __init__(self, marketdata, atr, ema_144, ema_169, vegas, scanner, segment_builder, envelope_fitter, dispatcher, signal_generator, market_profile, config, vegas_multi: Indicator | None = None): ...
    def run(self, symbol: str, timeframe: Timeframe, start: datetime, end: datetime) -> AnalysisResult: ...
    def run_incremental(self, bar: Bar) -> AnalysisResult: ...

class MultiTimeframeAnalyzer:
    """多周期编排器：运行周/日/4H 三周期 pipeline，调用 MultiTimeframeResonance.check()
    计算共振，并用 score_boost 通过 _regenerate_with_resonance 重新生成主周期 Vegas 信号。"""
    def run(self, symbol: str, start: datetime, end: datetime) -> MultiTFResult: ...

@dataclass(frozen=True)
class AnalysisResult:
    bars: BarArray
    indicators: IndicatorBundle | None  # None 表示空数据快速返回路径
    reversal_points: list[ReversalPoint]
    segments: list[Segment]
    envelopes: list[Envelope]
    patterns: list[Pattern]
    signals: list[Signal]

    @property
    def dominant_direction(self) -> SignalDirection | None:
        """按信号多数票聚合方向（多空平票返回 None）。"""

    def to_multi_tf_input(self, timeframe: Timeframe) -> MultiTFAnalysisInput:
        """转换为 MultiTFAnalysisInput，避免 signals 反向依赖 analyzer。"""

@dataclass(frozen=True)
class MultiTFResult:
    main_result: AnalysisResult  # 主周期（H4）结果
    sub_results: dict[Timeframe, AnalysisResult]  # 辅助周期结果
    resonance: ResonanceResult  # 共振检测结果
```

**关键设计**：

- 编排顺序固定：`marketdata → indicators → structure → patterns → signals`，单向无环依赖。

- 支持全量与增量两种模式。增量模式（`run_incremental`）当前实现为"追加 K 线 + 全链路重跑"（详见 §5.2），语义上仅接受已收盘 K 线。

- `AnalysisResult` 为不可变快照，供 CLI / SDK 消费。

- 增量模式返回最新 `AnalysisResult`，调用方自行决定如何处理新信号（如推送通知、写日志）。

### 4.7 `analyzer` 历史精准化组件（v3.3 新增）

**职责**：消除历史形态识别的未来信息泄露，提供形态检索能力，支持 ATR 自适应参数。

**核心对象**：

```python
class ReplayEngine:
    """滚动回放引擎：按反转点确认事件驱动形态重算，消除未来信息泄露。

    核心思路：
    1. 全量扫描得到所有反转点（带 order 层级）
    2. 按 confirm_index = point.index + effective_order 排序为事件序列，
       其中 effective_order = max(1, order - 1)（与 scanner 扫描窗口半径一致），
       并 clip 到 n - 1
    3. 逐个激活反转点，用当前已确认子集重新识别形态
    4. 每次重算对该 order 的全量已确认反转点子集执行（不裁剪窗口）
    """
    def __init__(self, scanner, *, dispatcher=None, indicators=None,
                 config=None, market_profile=None): ...
    def build_event_sequence(self, bars, orders=(5, 9, 13)) -> list[ReplayEvent]: ...
    def run(self, bars, orders=(5, 9, 13)) -> list[ReplayPattern]: ...

@dataclass(frozen=True)
class ReplayPattern:
    pattern: Pattern
    first_seen_index: int  # end_index + effective_order，形态首次可见时间

class PatternStore:
    """SQLite 持久化层：存储回放识别结果，支持按时间/类型/评分查询。"""
    def __init__(self, db_path: str | Path): ...
    def store_pattern(self, symbol, timeframe, order_level, pattern, first_seen_index): ...
    def store_signal(self, symbol, timeframe, signal): ...
    def store_signals(self, symbol, timeframe, signals) -> int: ...  # 批量写入
    def store_run(self, symbol, timeframe, config_hash, bar_count, pattern_count) -> int: ...
    def store_replay_results(self, symbol, timeframe, results, bar_count, config_hash) -> int: ...
    def query_patterns(self, *, symbol, timeframe, pattern_type=None,
                       min_score=None, start_index=None, end_index=None,
                       order_level=None, limit=None) -> list[Row]: ...
    def query_signals(self, *, symbol, timeframe, ...) -> list[Row]: ...
    def query_runs(self, *, symbol, timeframe) -> list[Row]: ...
    def count_patterns(self, symbol, timeframe) -> int: ...
    def count_signals(self, symbol, timeframe) -> int: ...

@dataclass(frozen=True)
class AdaptiveConfig:
    """ATR 自适应配置参数（按 ATR(14)/close 波动率与周期动态调整信号确认参数）。"""
    magnitude_pct: float
    hold_days: int
    volume_ratio: float
    is_realtime: bool
    atr_ratio: float  # 诊断字段
    timeframe: str

    @classmethod
    def from_atr_ratio(cls, atr_ratio: float, timeframe: str, is_realtime: bool) -> AdaptiveConfig: ...
    def to_breakout_params(self) -> tuple[float, int, float]: ...
```

**关键设计**：

- **滚动回放**：事件驱动增量重算，对每个事件用当前 order 的**全量已确认累积列表**（不裁剪窗口）调用 `recognize_with_points` 重新识别形态。实际复杂度为 `O(N_order² × R)`（N\_order 为该 order 反转点数，R 为识别器复杂度），较全量重算 `O(n×pipeline)` 显著降低（n 为 K 线数）。所有回放形态满足无 look-ahead 不变式：`first_seen_index >= pattern.end_index + effective_order`（`effective_order = max(1, order - 1)`）。信号层突破检查使用 `end_index + order + 1` 口径（`signals/breakout.py` / `signals/generator.py`），相对回放可见时间 `end_index + effective_order` 多 2 根 K 线，属保守余量而非矛盾。后续如需进一步优化，可在累积列表上按新点前后 `max_window` 个反转点裁剪。

- **SQLite 持久化**：`patterns` / `signals` / `runs` 三表结构，支持 `INSERT OR IGNORE` 去重。`bar_index` 列名避免 SQL 保留字 `index` 冲突。查询性能 < 10ms（1000 条形态）。

- **ATR 自适应**：`AdaptiveConfig` 为独立 dataclass，与 `PatternConfig` 解耦。`from_atr_ratio` 按 `ATR(14)/close` 与周期生成信号确认参数：`hold_days` 按周期映射（1h→3 / 4h→2 / 1d→1 / 1w→1），极高波动（>5%）放宽 `volume_ratio` 至 1.2，`magnitude_pct` 与 ATR 联动（`0.8 × ATR ratio`，下限 1%）。

- **CLI 集成**：`--replay` / `--store` / `--orders` / `--adaptive` 参数。`--adaptive` 模式预扫描 K 线计算 ATR 归一化值，将 `to_breakout_params()` 三元组注入突破确认器，并按实时/历史模式一致地选择 `PatternConfig.realtime()` / `historical()`。

***

## 五、核心数据流

### 5.1 主分析链路

```text
marketdata ──BarArray──▶ indicators ──┐
                                      ▼
                              structure (ZigZag / Segment / Envelope)
                                      │
                                      ▼
                                    patterns
                                      │
                                      ▼
                                    signals ──Signal──▶ AnalysisResult
```

### 5.2 增量分析

```text
新 K 线收盘 ──▶ analyzer.run_incremental(bar)
                       │
                       ▼
                追加 K 线 + 全链路重跑（当前实现）
                       │
                       ▼
                返回 AnalysisResult（含新信号）
                       │
                       ▼
                调用方自行处理（写日志 / 推送 / 落库）
```

> **当前实现状态**（v3.2）：`run_incremental` 采用"追加 + 重跑全链路"策略——语义上为增量（仅接受新闭合 K 线、拒绝未收盘 K 线），但实现上为全量重算。性能 profiling 显示形态识别占 97.7%，指标仅占 0.6%，故未实施指标增量缓存。未来如需优化，应聚焦形态识别的区间重算而非指标缓存。
>
> 不引入事件总线：调用方按需调用 `run` / `run_incremental`，直接拿结果。如需通知机制，由调用方在宿主层包装回调。

***

## 六、模块间解耦机制

### 6.1 Protocol / 接口

- 模块依赖的是 `Protocol` 而非具体实现。

- 关键协议：

  - `DataSource`：不同数据源适配器可替换

  - `Indicator` / `PatternRecognizer`：算法可插拔

### 6.2 依赖注入

- 核心对象通过构造函数注入，配置即参数。

```python
AnalysisPipeline(
    marketdata=MarketDataService(...),
    indicators=IndicatorRegistry(...),
    structure=ZigZagScanner(...),
    patterns=PatternRegistry(...),
    signals=SignalGenerator(...),
)
```

### 6.3 统一数据模型

- 跨模块使用统一的数据对象：`BarArray`、`ReversalPoint`、`Segment`、`Envelope`、`Pattern`、`Signal`。

- 避免原架构中 `list[Bar]` / `np.ndarray` / `pd.Series` 混用的问题。

### 6.4 单向依赖无环

- 依赖方向严格单向：`marketdata → indicators → structure → patterns → signals`。

- `analyzer` 作为编排者依赖以上全部，但分析模块之间不反向调用。

- 不存在循环依赖，无需 Protocol 解耦反向引用。

***

## 七、关键设计决策

### 7.1 聚焦分析，不做交易

v2.0 曾将项目扩展为完整量化交易平台（含执行、账户、多用户、ML）。经权衡，项目回归分析定位：

| 决策 | 理由 |
| --- | --- |
| 移除 `risk` / `position` | 风控与仓位属于交易决策，应由外部交易系统承接 |
| 移除 `execution` / `account` | 实盘执行与账户管理超出分析库定位 |
| 移除 `users` | 单机分析库无需多用户隔离 |
| 移除 `strategy` / `backtest` | 交易策略编排与回测依赖账户与撮合，超出范围 |
| 移除 `features` / `intelligence` | ML 增强作为未来可选扩展，不在当前核心范围 |

信号输出为纯分析结论（方向、强度、形态来源），外部交易系统调用 SDK 获取 `AnalysisResult` 自行决策，实现分析与交易的彻底解耦。

### 7.2 基础设施最小化

v3.0 仍保留了 `events` / `config` / `observability` / `api` 四个基础设施模块。v3.1 进一步移除：

| 移除模块 | 替代方案 |
| --- | --- |
| `events` 事件总线 | 线性流水线用直接函数调用，`run()` 返回 `AnalysisResult` |
| `config` 配置管理 | 构造函数参数注入；需持久化时用 pydantic-settings 读 YAML |
| `observability` 可观测性 | Python 标准库 `logging.getLogger(__name__)` |
| `api` REST/WS 网关 | 降级为 Phase 2 可选扩展，核心用 CLI + SDK |

原则：**库不自建基础设施，日志/配置/通信交给标准库或宿主服务。**

### 7.3 去层级化

原 9 层架构存在层数过多、跨层数据格式不统一的问题。新架构通过领域模块替代层级，每个模块边界由「业务职责」而非「抽象层级」定义。

### 7.4 Look-ahead 防护

采用两层防护策略：

1. **识别层（形态识别器入口）**：实时模式下末段 `effective_order = max(1, order - 1)` 根 K 线内的反转点标记为 `TENTATIVE`（与扫描窗口半径一致）。

   - zigzag 类识别器（head\_shoulder / double\_top\_bottom / dow\_reversal）在 `recognize` 入口过滤 TENTATIVE 点（设 `has_tentative_points=False`）。

   - envelope 类识别器（envelope\_breakout / convergence / divergence）经 `filter_confirmed_envelopes` **仅过滤起点为 TENTATIVE 的 envelope**（起点 TENTATIVE 意味着线本身尚未定型）；终点 TENTATIVE 的 envelope 保留参与识别、形态标记 `has_tentative_points=True` 交信号层过滤。例外：`broadening_top` 走反转点直扫路径（不经 envelope 拟合），`has_tentative_points=False`。

   - `envelope_breakout` 的 near 形态另有两条过滤规则（防历史段误报）：
     (1) **构成要素排除**——段终点为该包络线触点（`touch_pivots`，含锚点）时跳过该段-线组合（段是拟合要素，终点天然贴线，near 为同义反复，body 穿线的 tolerance 触点也不构成真突破）；
     (2) **行情末端约束**——`near_{peak,valley}_envelope` 仅对终于最新确认反转点的段产出；突破形态不受此约束（已有 `eb_max_break_span` 新鲜度过滤）。
2. **信号层（冗余防护）**：`SignalGenerator.generate` 无条件过滤 `has_tentative_points=True` 的形态，作为识别层的冗余兜底。
3. **多周期对齐**：使用 as-of join，`MultiTFContext.pending_mask` 标记未收盘高周期 K 线，`MultiTimeframeResonance.check` 对 pending 周期执行降级（score\_boost 折半、方向不参与一致性判定）。
4. **审计机制**：每个 Signal 记录 `decision_timestamp` 与 `data_available_until`。
5. **K 线收盘确认**：`Bar.is_closed` 字段标记 K 线是否收盘，`run_incremental` 拒绝未收盘 K 线。

### 7.5 收盘价确认哲学

- 所有信号在 K 线收盘后产生，不基于盘中未确认数据。

- 突破确认遵循收盘价原则、3 日原则、成交量配合。

***

## 八、与现有文档/代码的映射关系

### 8.1 现有文档 → 模块

| 文档 | 模块 | 内容 |
| --- | --- | --- |
| `01 chart_patterns_reference.md` | `patterns` + `signals` | 形态识别（当前仅形态分类与头肩型）、评分、突破确认（其余章节待补充） |
| `00 K线的包络线.md` | `structure` | `EnvelopeFitter` 包络线检测与拟合算法 |
| `00 vegas_channel.md` | `indicators` + `signals` | 维加斯通道指标、A/B/C 三类信号、多周期共振 |

> `00 kelly_position_sizing.md` 涉及仓位管理，超出当前项目范围。

### 8.2 现有代码 → 模块

| 现有文件/模块 | 新模块 | 说明 |
| --- | --- | --- |
| `kline_analysis/loader.py` | `marketdata` | 数据加载升级为统一数据源 |
| `kline_analysis/cache.py` | `marketdata.DataCache` | 本地缓存下沉到数据模块 |
| `kline_analysis/types.py` | 各模块 `models.py` | 类型定义按领域拆分 |
| `kline_analysis/indicators/models.py` | `structure` / `patterns` | 反转点、段、包络线、Pattern 迁移 |
| `kline_analysis/indicators/peak_valley.py` | `structure` + `patterns` | ZigZag、包络线、头肩/双顶/道氏拆分 |
| `kline_analysis/indicators/candle_pattern.py` | `patterns` | K 线蜡烛形态识别 |
| `kline_analysis/indicators/pattern.py` | `patterns.ZigZagDispatcher` | 形态调度与去重 |
| `kline_analysis/analyzer.py` | `analyzer.AnalysisPipeline` | 入口升级为分析流水线 |
| `kline_analysis/pattern_analyzer/helper.py` | `signals` | 信号生成与突破确认逻辑 |

***

## 九、实现路线图

### Phase 1 — 分析核心骨架

**目标**：建立新模块边界，迁移现有分析能力，行为与现有测试向量一致。

| 模块 | 实现内容 |
| --- | --- |
| `marketdata` | `BarArray`、数据校验、`MarketProfile`、本地缓存 |
| `indicators` | ATR、EMA、VegasChannel（标准版） |
| `structure` | ZigZagScanner、SegmentBuilder、EnvelopeFitter |
| `patterns` | 6 类 ZigZag 形态 + 蜡烛形态 + 评分 + Dispatcher |
| `signals` | BreakoutConfirmator、SignalCombiner、PatternStateMachine |
| `analyzer` | AnalysisPipeline（全量 + 增量）、CLI 入口 |

**Phase 1 不实现**：

- 多市场适配器（仅单一数据源）

- FalseBreakoutDetector、MultiTimeframeResonance

### Phase 2 — 完整分析能力与可选服务

| 模块/能力 | 实现内容 |
| --- | --- |
| `marketdata` | 多市场适配器、时区管理、除权除息 |
| `signals` | FalseBreakoutDetector、VegasSignalGenerator、MultiTimeframeResonance |
| `indicators` / `structure` / `patterns` | numba 加速热点路径 |
| `api`（可选） | REST API + WebSocket 实时信号流，供外部系统集成 |

### Phase 4 — 智能增强（可选，未来扩展）

| 模块 | 实现内容 |
| --- | --- |
| `features` | 量价特征工程、Feature Store |
| `intelligence` | 统计模型、自适应评分、异常检测 |

> Phase 4 为可选扩展，不计入当前项目核心范围，待分析核心稳定后再评估。

***

## 十、版本历史

| 版本 | 日期 | 修订内容 |
| --- | --- | --- |
| v1.0 | 2026-07-26 | 初版 9 层分层单体库架构 |
| v1.1 | 2026-07-26 | 修复 8 项架构问题：拆分 AnalysisPipeline/AnalysisRunner、增量回测、完整 SimulatedBroker、Kelly fit/apply 拆分、as-of join 语义、ATR/EMA numba、Strategy Protocol、BarArray 统一数据表示 |
| v2.0 | 2026-07-27 | 完全重新设计：由 9 层分层改为 4 模块组 + 16 平级模块的量化交易平台架构；新增实盘执行、账户管理、多用户系统、智能分析模块 |
| v3.0 | 2026-07-28 | 回归分析定位：移除交易执行、账户管理、多用户、策略编排、回测、ML 等模块；精简为 2 模块组 + 10 模块 |
| v3.1 | 2026-07-28 | 进一步精简：移除 `events` / `config` / `observability` / `api` 基础设施模块；日志用标准库 `logging`，配置用构造参数，通信用函数返回值；最终保留 6 个核心模块，聚焦 K 线技术与图表形态分析 |
| v3.2 | 2026-08-01 | 文档-代码一致性同步：修正 `run_incremental` 增量描述（语义增量、实现为全量重跑）；§4.5 `check()` 签名改为 `MultiTFAnalysisInput` 消除与 §6.4 的矛盾；删除不存在的 `ScoreAggregator` 描述，改为 `ZigZagDispatcher.top_n()`；补录 `MultiTimeframeAnalyzer` / `Bar.is_closed` / `VegasSignalScorer` / `CandleRecognizer` / `Segment` 扩展字段；同步 signals 模块 7 项接口签名；§7.4 补充两层 look-ahead 防护策略 |
| v3.3 | 2026-08-02 | 历史形态识别精准化：新增 §4.7 历史精准化组件（`ReplayEngine` 滚动回放引擎 / `PatternStore` SQLite 持久化层 / `AdaptiveConfig` ATR 自适应配置）；信号时机修正 `end_index + order + 1` 补偿确认延迟；CLI 新增 `--replay` / `--store` / `--orders` / `--adaptive` 参数 |
| v3.4 | 2026-09-12 | 文档规范化：`01 chart_patterns_reference.md` 定位为形态识别权威参考（当前仅覆盖形态分类与头肩型，其余章节待补充）；新增 `00 K线的包络线.md` 包络线算法规范（`structure.EnvelopeFitter` 的实现依据）；统一修正跨文档链接缺失数字前缀（`00 `/`01 `）的断链；修正文档链接转义与表格格式 |

***

## 十一、相关文档

| 文档 | 用途 |
| --- | --- |
| [chart_patterns_reference.md](./01 chart_patterns_reference.md) | 形态识别权威参考 |
| [vegas_channel.md](./00 vegas_channel.md) | 维加斯通道指标 |
| [00 K线的包络线.md](./00 K线的包络线.md) | 包络线算法规范 |
