"""白名单任务注册表（M2，DESIGN.md §6）。

前端可调用的脚本全部在此显式注册，表外无任何执行路径。参数经 validate_params
校验后由 build_argv 组装为子报告脚本的 argv（口径与 generate_report.py::build_argv
一致：空参数 = 交给脚本自身默认值）。

写锁归属（审计 H-1）：
- Python 任务（脚本自身不持锁）：由 TaskManager 全程持有 var/run/update-write.lock；
- shell 包装任务（data_daily/data_run）：hourly_update.sh 自身获取同一把锁
  （hourly_update.sh:299/:396），registry 标记 self_lock，TaskManager 仅做启动前
  占用检查并用内存写槽全局串行，不与子进程重复持锁（否则 shell 会等待 300s 超时）。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
SYMBOL_RE = re.compile(r"^[A-Z0-9^.\-]{1,20}$")
SOURCE_RE = re.compile(r"^[A-Za-z0-9_\-]{0,30}$")
NAME_RE = re.compile(r"^[A-Za-z0-9_\-.^:]{1,64}$")


@dataclass(frozen=True)
class ParamSpec:
    key: str
    label: str
    type: str  # date / symbols / int / str / bool
    hint: str = ""
    required: bool = False


@dataclass(frozen=True)
class TaskSpec:
    id: str
    label: str
    group: str  # 报告生成 / 数据刷新 / 维护
    kind: str  # python / shell
    script: str  # 相对项目根
    timeout_s: int
    write: bool = True
    self_lock: bool = False  # True: 子进程自身获取写锁（shell 包装）
    base_args: tuple[str, ...] = ()  # 固定静态参数（子命令 / --due-only / --out 等）
    params: tuple[ParamSpec, ...] = field(default_factory=tuple)
    chain: tuple[str, ...] = ()  # report_chain 的步骤顺序（generate_report 的 report key）


SPECS: tuple[TaskSpec, ...] = (
    TaskSpec(
        id="report_chain",
        label="全链路报告（流动性 → K线 → FDAM HTML → FDAM 计算卡）",
        group="报告生成",
        kind="python",
        script="",  # 链路，无单一脚本；由 tasks.py 按 chain 顺序展开
        timeout_s=3000,  # 各步之和（600+600+600+900）+ 余量（DESIGN.md §6）
        chain=("liquidity", "kline", "fdam", "fdam_card"),
        params=(
            ParamSpec("date", "报告日期（流动性，美东）", "date", "YYYY-MM-DD，留空=美东当日"),
            ParamSpec("symbols", "标的（K线）", "symbols", "空格分隔，留空=全部数据集"),
            ParamSpec("limit", "数量上限（K线）", "int", "正整数，留空=不设限"),
            ParamSpec("source", "数据源（K线）", "str", "如 ccxt / yahoo，留空=全部"),
            ParamSpec("replay", "ReplayEngine 回放口径（K线）", "bool", ""),
        ),
    ),
    TaskSpec(
        id="report_liquidity",
        label="每日流动性简报",
        group="报告生成",
        kind="python",
        script="scripts/daily_liquidity_report.py",
        timeout_s=600,
        params=(ParamSpec("date", "报告日期（美东）", "date", "YYYY-MM-DD，留空=美东当日"),),
    ),
    TaskSpec(
        id="report_kline",
        label="K线技术指标与形态分析报告",
        group="报告生成",
        kind="python",
        script="scripts/kline_analysis_report.py",
        timeout_s=600,
        params=(
            ParamSpec("symbols", "标的", "symbols", "空格分隔，留空=全部数据集"),
            ParamSpec("limit", "数量上限", "int", "正整数，留空=不设限"),
            ParamSpec("source", "数据源", "str", "如 ccxt / yahoo，留空=全部"),
            ParamSpec("replay", "ReplayEngine 回放口径", "bool", ""),
        ),
    ),
    TaskSpec(
        id="report_fdam",
        label="FDAM 政策关注度模型 HTML 再生成",
        group="报告生成",
        kind="python",
        script="scripts/generate_fdam_html.py",
        timeout_s=600,
    ),
    TaskSpec(
        id="report_fdam_card",
        label="FDAM 关注度计算卡（回归+回测，耗时数分钟）",
        group="报告生成",
        kind="python",
        script="scripts/fdam_attention.py",
        timeout_s=900,
    ),
    TaskSpec(
        id="data_due",
        label="到期数据刷新（backfill --due-only）",
        group="数据刷新",
        kind="python",
        script="scripts/backfill_datasets.py",
        timeout_s=600,
        # 缺 --due-only 会触发全量回填（DESIGN.md §6 表口径），静态参数必须显式携带
        base_args=("--due-only", "--window-seconds", "21600"),
    ),
    TaskSpec(
        id="data_backfill",
        label="指定范围回填（backfill --entities/--sources）",
        group="数据刷新",
        kind="python",
        script="scripts/backfill_datasets.py",
        timeout_s=900,
        params=(
            ParamSpec(
                "entities", "实体（entity_id，空格分隔）", "names", "如 BTCUSDT；留空=不过滤"
            ),
            ParamSpec("sources", "数据源（空格分隔）", "names", "如 ccxt yahoo；留空=不过滤"),
        ),
    ),
    TaskSpec(
        id="data_daily",
        label="每日批次 + 日报（hourly_update.sh daily）",
        group="数据刷新",
        kind="shell",
        script="scripts/hourly_update.sh",
        timeout_s=1200,
        self_lock=True,
        base_args=("daily",),  # 缺子命令会落入 loop 模式（前台常驻）
    ),
    TaskSpec(
        id="data_run",
        label="手动全量一轮 + 日报（hourly_update.sh run）",
        group="数据刷新",
        kind="shell",
        script="scripts/hourly_update.sh",
        timeout_s=1200,
        self_lock=True,
        base_args=("run",),
    ),
    TaskSpec(
        id="viz_refresh",
        label="刷新可视化站点数据（export_data.py）",
        group="数据刷新",
        kind="python",
        script="visualization/export_data.py",
        timeout_s=600,
    ),
    TaskSpec(
        id="dataset_stats",
        label="数据集统计快照（留档，不作为页面数据源）",
        group="维护",
        kind="python",
        script="scripts/dataset_stats.py",
        timeout_s=600,
        write=False,
        base_args=("--out", "var/run/dataset_stats_ui.txt"),  # 无 --out 只打印终端，不留档
    ),
)

SPEC_BY_ID: dict[str, TaskSpec] = {s.id: s for s in SPECS}

_CHAIN_SCRIPTS: dict[str, str] = {
    "liquidity": "scripts/daily_liquidity_report.py",
    "kline": "scripts/kline_analysis_report.py",
    "fdam": "scripts/generate_fdam_html.py",
    "fdam_card": "scripts/fdam_attention.py",
}


class ParamError(ValueError):
    """参数校验失败（HTTP 400）。"""


def validate_params(spec: TaskSpec, raw: dict[str, object]) -> dict[str, str]:
    """校验并规整参数为字符串 dict（argv 组装输入）。非法即抛 ParamError。"""
    allowed = {p.key for p in spec.params}
    unknown = set(raw) - allowed
    if unknown:
        raise ParamError(f"未知参数: {sorted(unknown)}")
    cleaned: dict[str, str] = {}
    for p in spec.params:
        value = raw.get(p.key)
        if p.type == "bool":
            cleaned[p.key] = "1" if value in (True, 1, "1", "true", "True", "on") else ""
            continue
        text = "" if value is None else str(value).strip()
        if not text:
            if p.required:
                raise ParamError(f"缺少必填参数: {p.key}（{p.label}）")
            cleaned[p.key] = ""
            continue
        if p.type == "date" and not DATE_RE.fullmatch(text):
            raise ParamError(f"{p.label} 日期格式应为 YYYY-MM-DD，得到 {text!r}")
        if p.type == "symbols":
            symbols = text.upper().split()
            if not symbols:
                raise ParamError(f"{p.label} 至少一个标的")
            bad = [s for s in symbols if not SYMBOL_RE.fullmatch(s)]
            if bad:
                raise ParamError(f"{p.label} 含非法标的: {bad}（允许 ^[A-Z0-9^.\\-]{{1,20}}$）")
            text = " ".join(symbols)
        if p.type == "names":
            names = text.split()
            if not names:
                raise ParamError(f"{p.label} 至少一项")
            bad = [s for s in names if not NAME_RE.fullmatch(s)]
            if bad:
                raise ParamError(f"{p.label} 含非法项: {bad}")
            text = " ".join(names)
        if p.type == "int" and (not text.isdigit() or int(text) <= 0):
            raise ParamError(f"{p.label} 应为正整数，得到 {text!r}")
        if p.type == "str" and not SOURCE_RE.fullmatch(text):
            raise ParamError(f"{p.label} 含非法字符: {text!r}")
        cleaned[p.key] = text
    return cleaned


def build_argv(spec: TaskSpec, params: dict[str, str], chain_key: str | None = None) -> list[str]:
    """参数 → argv（口径同 generate_report.py::build_argv：空值走脚本默认）。

    base_args（子命令 / --due-only 等静态参数）始终在最前——这些参数缺失会
    使脚本落入错误模式（如 hourly_update.sh 无子命令 = 前台常驻 loop）。
    """
    argv: list[str] = list(spec.base_args)
    if chain_key in ("liquidity",) or spec.id == "report_liquidity":
        if params.get("date"):
            argv += ["--date", params["date"]]
    if chain_key in ("kline",) or spec.id == "report_kline":
        for sym in (params.get("symbols") or "").split():
            argv += ["--symbol", sym]
        if params.get("limit"):
            argv += ["--limit", params["limit"]]
        if params.get("source"):
            argv += ["--source", params["source"]]
        if params.get("replay") == "1":
            argv += ["--replay"]
    if spec.id == "data_backfill":
        for ent in (params.get("entities") or "").split():
            argv += ["--entities", ent]
        for src in (params.get("sources") or "").split():
            argv += ["--sources", src]
    return argv


def script_for(spec: TaskSpec, chain_key: str | None = None) -> str:
    if chain_key is not None:
        return _CHAIN_SCRIPTS[chain_key]
    return spec.script


def public_specs() -> list[dict[str, object]]:
    """前端表单渲染用的注册表快照（不含实现细节）。"""
    out: list[dict[str, object]] = []
    for s in SPECS:
        out.append(
            {
                "id": s.id,
                "label": s.label,
                "group": s.group,
                "write": s.write,
                "timeout_s": s.timeout_s,
                "self_lock": s.self_lock,
                "params": [
                    {"key": p.key, "label": p.label, "type": p.type, "hint": p.hint}
                    for p in s.params
                ],
                "chain": list(s.chain),
            }
        )
    return out
