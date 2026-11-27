# ChronoForge 文档索引

| 项 | 值 |
|---|---|
| 文档类型 | 索引（docs/ 导航入口） |
| 状态 | 生效（2026-11-27 文档完善工程收官时建立；台账 E1/E4） |
| 依据 | docs/ 目录实况（66 份 Markdown） |
| 最后核对 | 2026-11-27（HEAD=410d3a8） |

> 约定：每份正式文档头部含**元信息块**（文档类型/状态/依据/最后核对四行表），跨文档事实冲突时以各文档元信息块的"依据"字段与 [docs/事实基准.md](事实基准.md) 为准；历史档案（§9）只读不回写。

## 1. 快速上手路径

| 目标 | 阅读顺序 |
|---|---|
| 了解项目是什么 | [README.md](../README.md)（根目录，含目录树与 env 表）→ [ChronoForge.md](ChronoForge.md)（产品需求 v1.1） |
| 理解架构 | [ArchitectureConstraints.md](ArchitectureConstraints.md)（79 条硬约束）→ [architecture/01](architecture/01-architecture-overview.md) → [architecture/02](architecture/02-module-boundaries.md) |
| 动手实现某模块 | [design/](design/) 对应 D 编号 → [10-task-manifest.md](design/10-task-manifest.md)（任务派发模板） |
| 研究/查询数据 | [design/07-query-research.md](design/07-query-research.md) → CLI `chronoforge query` → [design/11-reserve-model.md](design/11-reserve-model.md)（准备金模型） |
| 核对事实/术语 | [事实基准.md](事实基准.md)（代码级事实与术语表，唯一事实源） |

## 2. 根文档

| 文档 | 说明 |
|---|---|
| [ChronoForge.md](ChronoForge.md) | 产品需求文档 v1.1（PRD，A3–A6 行内标注） |
| [ArchitectureConstraints.md](ArchitectureConstraints.md) | 79 条架构硬约束（全库实施红线） |
| [事实基准.md](事实基准.md) | 代码级事实基准（术语表 + 分域事实源，文档冲突仲裁依据） |
| [文档完善计划.md](文档完善计划.md) | 文档完善工程计划（六阶段流程） |
| [文档问题台账.md](文档问题台账.md) | 全部问题登记与处置状态（A–F 分组） |
| [文档完善报告.md](文档完善报告.md) | 工程收官报告（各阶段结果与遗留风险） |

## 3. 架构设计（architecture/01–10，正式文档）

| 文档 | 主题 |
|---|---|
| [01](architecture/01-architecture-overview.md) | 总体架构（三存储层 + 数据流） |
| [02](architecture/02-module-boundaries.md) | 模块边界与依赖方向（import 规则） |
| [03](architecture/03-data-model.md) | Canonical 数据模型（32 类型） |
| [04](architecture/04-storage-design.md) | 存储设计（SQLite/JSONL/Parquet/DuckDB 四介质） |
| [05](architecture/05-data-pipeline.md) | 数据管道（七阶段） |
| [06](architecture/06-technology-decisions.md) | 技术选型决策记录 |
| [07](architecture/07-testing-architecture.md) | 测试架构 |
| [08](architecture/08-failure-model.md) | 失败模型（错误分类/重试/熔断） |
| [09](architecture/09-security-model.md) | 安全模型（SecretStr/脱敏/只读端点） |
| [10](architecture/10-evolution-strategy.md) | 演进策略（P1/P2 规划项登记） |

## 4. 详细设计（design/01–11，正式文档）

| 文档 | 主题 |
|---|---|
| [01](design/01-project-structure.md) | 项目结构与公共约定（目录树/依赖/错误层级/ID 规则） |
| [02](design/02-data-models.md) | 字段级数据契约（32 类型字段表，冻结） |
| [03](design/03-storage.md) | 存储层 DDL/merge-rewrite/视图 SQL（冻结） |
| [04](design/04-connectors.md) | 连接器协议 + 14 源规格 |
| [05](design/05-pipeline.md) | 流水线编排契约（七阶段/状态机/cursor，冻结） |
| [06](design/06-quality.md) | 质量规则（规则 ID 冻结） |
| [07](design/07-query-research.md) | 查询/特征/快照契约 |
| [08](design/08-cli-config-security.md) | Settings/CLI/日志脱敏契约 |
| [09](design/09-testing-plan.md) | 测试用例清单与 CI 契约 |
| [10](design/10-task-manifest.md) | Coding Agent 任务派发清单 + TGA 域状态 |
| [11](design/11-reserve-model.md) | 准备金结构模型（实现镜像文档） |

## 5. 领域策略（strategy/，正式文档）

| 文档 | 类型 |
|---|---|
| [TGA前瞻模型.md](strategy/TGA前瞻模型.md) | 原始需求/概念规范（点位预测口径为历史文本，以头部定位注为准） |
| [TGA前瞻模型-实现方案.md](strategy/TGA前瞻模型-实现方案.md) | TGA 子系统实施设计（权威落地口径，v1.6） |
| [FDAM 美联储双目标政策关注度模型.md](strategy/FDAM%20美联储双目标政策关注度模型.md) | 模型规范（对应 scripts/fdam_attention.py） |
| [每日流动性报告-实施方案.md](strategy/每日流动性报告-实施方案.md) | 报告子系统实施方案 |
| [每日流动性报告-Phase0验证报告.md](strategy/每日流动性报告-Phase0验证报告.md) | 验证记录（2026-11-08 快照，存档性质） |

## 6. K 线分析（kline/，正式参考）

| 文档 | 类型 |
|---|---|
| [02 architecture.md](kline/02%20architecture.md) | kline_analysis 包架构（权威） |
| [01 chart_patterns_reference.md](kline/01%20chart_patterns_reference.md) | 形态识别权威参考 |
| [00 K线的包络线.md](kline/00%20K线的包络线.md) | 算法规范（对应 structure/envelope.py） |
| [00 vegas_channel.md](kline/00%20vegas_channel.md) | 技术指标参考手册（研究参考） |
| [00 kelly_position_sizing.md](kline/00%20kelly_position_sizing.md) | 技术参考手册（研究参考） |
| [how_to_improve_documents.md](kline/how_to_improve_documents.md) | 历史任务提示词（存档） |

## 7. 研究知识库

| 文档 | 类型 |
|---|---|
| [USD_Liquidity/README.md](USD_Liquidity/README.md) | 美元流动性研究知识库说明（离线 KB，index.html 入口） |
| [USD_Liquidity/visualization_report.md](USD_Liquidity/visualization_report.md) | 可视化提案（16 主题，截至 2026-11-27 未实施） |
| [knowledge/usd_and_rates.md](knowledge/usd_and_rates.md) | 研究笔记（四象限联动框架，存档） |
| USD_Liquidity/reports/*.md | 知识库生成产物（build 脚本输出，不手工编辑） |

## 8. 报告生成与工具

| 文档 | 类型 |
|---|---|
| [superpowers/specs/2026-11-26-unified-report-generator-design.md](superpowers/specs/2026-11-26-unified-report-generator-design.md) | 统一报告入口设计（已实施，含扩展） |
| [superpowers/plans/2026-11-26-unified-report-generator.md](superpowers/plans/2026-11-26-unified-report-generator.md) | 同项实施计划（历史记录） |
| [tga/DATA_DICTIONARY.md](tga/DATA_DICTIONARY.md) | Fiscal Data 探测产物（数据字典） |
| [tga/DECISIONS.md](tga/DECISIONS.md) | TGA 契约决策记录（对应实现方案 §4） |

## 9. 历史档案（只读登记，不随实现回写——台账 E4）

> 以下文档为审计/派发/评审过程的**历史记录**，保留原始口径，不再更新；现状以 §2–§5 正式文档为准。

| 位置 | 内容 |
|---|---|
| [review/](review/) | 10 份全量/专项审计报告（2026-09-14 → 2026-11-27，含 [审计计划](review/2026-11-27-audit-plan.md) 与[最新全量审计](review/2026-11-27-full-audit.md)） |
| [architecture/review/](architecture/review/) | 架构评审三轮记录（round-1/2/3） |
| [design/review/](design/review/) | 设计评审与任务分解规范、审计报告、复审（00–02 + howto） |
| [final-design-audit.md](final-design-audit.md) | 设计终审报告（审计 H-1~H-5 出口） |
| [编码前最终整体审计要求.md](编码前最终整体审计要求.md) | 审计要求原文（历史指令） |
| [implement/](implement/) | 任务管理规范与派发日志（[00](implement/00-task-management.md)、[01](implement/01-dispatch-log.md)） |
| [implement/tasks/](implement/tasks/) | 38 份历史任务单（ACQUISITION/CLI/DATA-SOURCE/INFRA/MODEL/PIPELINE/QUERY/READY/STORAGE/VALIDATION） |

---

*本索引由文档完善工程建立（2026-11-27）；新增正式文档时请同步登记并补充元信息块。*
