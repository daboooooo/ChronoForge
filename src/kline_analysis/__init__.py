"""kline_analysis v3 — K 线技术与图表形态分析库。

依据 docs/architecture.md v3.1，聚焦分析定位：数据获取 → 指标计算 → 结构提取 →
形态识别 → 信号生成。6 个平级模块，单向无环依赖。
"""

__version__ = "3.1.0"

# 顶层包不导出子模块符号，避免子模块间提前加载导致循环导入。
# 用户应通过 ``kline_analysis.<submodule>`` 显式访问子模块 API。
__all__: list[str] = []
