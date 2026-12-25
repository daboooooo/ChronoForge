"""任务管理器（M2，DESIGN.md §6/§7.2/§9）：白名单子进程、写锁、SSE 日志、取消/恢复。

互斥模型（审计 H-1）：
- 写类别（registry.write=True）全局串行：内存写槽同时只允许一个写任务；
- Python 任务（脚本自身不持锁）：TaskManager 全程持有 var/run/update-write.lock，
  mkdir+pid 原语与 hourly_update.sh::acquire_write_lock 一致（同路径、同陈旧锁
  清理、同「等待上限后失败」语义；等待上限取 UI 侧较短值 CHRONOFORGE_UI_LOCK_WAIT_S
  默认 10s，避免 HTTP 请求长阻塞）；写锁在 start() 内同步获取，冲突直接 409；
- shell 包装任务（self_lock=True）：hourly_update.sh 自身获取同一把锁
  （hourly_update.sh:299/:396），TaskManager 仅启动前检查占用并拒绝，不与子进程
  重复持锁（否则 shell 会等待 300s 后超时失败）。

取消/超时信号分级（审计 H-2）：Python 任务 SIGINT → 5s → SIGTERM → SIGKILL
（对齐 backfill_datasets.py KeyboardInterrupt→CANCELLED 续传语义）；shell 任务
SIGTERM → 5s → SIGKILL。子进程 start_new_session 独立进程组，按进程组整体终止、
重启时按 pid 清理孤儿并标记 interrupted（审计 L-1）。

日志：环形缓冲最新 5000 行（§9.7）；ui_tasks.json 原子写 temp→fsync→rename-swap
（审计 L-2），保留最近 50 条。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import signal
import time
import uuid
from collections import deque
from datetime import UTC, datetime
from typing import Any

from . import registry
from .views import ROOT, _load_generate_report

RUN_DIR = ROOT / "var" / "run"
WRITE_LOCK = RUN_DIR / "update-write.lock"
TASKS_FILE = RUN_DIR / "ui_tasks.json"
RING_BUFFER_MAX = 5000
HISTORY_MAX = 50
LOCK_WAIT_S = float(os.environ.get("CHRONOFORGE_UI_LOCK_WAIT_S", "10"))
GRACE_S = 5.0

TERMINAL_STATES = {"success", "failed", "timeout", "cancelled", "interrupted"}


class LockBusy(Exception):
    """写锁获取失败（HTTP 409）。"""


class WriteSlotBusy(Exception):
    """已有 UI 写任务在运行（HTTP 409）。"""


class TaskNotFound(KeyError):
    """任务实例不存在（HTTP 404）。"""


def _pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class TaskRun:
    """单次任务实例：状态、环形日志缓冲、SSE 订阅者。"""

    def __init__(self, spec: registry.TaskSpec, params: dict[str, str]) -> None:
        self.id = f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        self.spec = spec
        self.params = params
        self.state = "queued"
        self.exit_code: int | None = None
        self.started_at: str | None = None
        self.ended_at: str | None = None
        # 产物新鲜度阈值（口径同 generate_report.py::collect_fresh_artifacts
        # 的 started_ts）：跳过/失败时旧产物不得被当成本轮新报告
        self.started_ts = time.time()
        self.pid: int | None = None
        self.artifacts: list[str] = []
        self.steps: list[dict[str, Any]] = []
        self.cancel_requested = False
        self.lock_held = False
        self.log_lines: deque[str] = deque(maxlen=RING_BUFFER_MAX)
        self.subscribers: set[asyncio.Queue[dict[str, Any] | None]] = set()

    # ── 事件 ──

    def push_line(self, line: str) -> None:
        self.log_lines.append(line)
        self._publish({"type": "log", "line": line})

    def set_state(self, state: str, *, exit_code: int | None = None) -> None:
        self.state = state
        if exit_code is not None:
            self.exit_code = exit_code
        if state in TERMINAL_STATES and self.ended_at is None:
            self.ended_at = _now_iso()
        self._publish({"type": "state", **self.record()})
        if state in TERMINAL_STATES:
            for q in list(self.subscribers):
                q.put_nowait(None)  # 终态后关闭 SSE 流

    def _publish(self, event: dict[str, Any]) -> None:
        for q in list(self.subscribers):
            q.put_nowait(event)

    def record(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "task_id": self.spec.id,
            "label": self.spec.label,
            "group": self.spec.group,
            "write": self.spec.write,
            "params": {k: v for k, v in self.params.items() if v},
            "state": self.state,
            "exit_code": self.exit_code,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "pid": self.pid,
            "artifacts": self.artifacts,
            "steps": self.steps,
        }


class TaskManager:
    def __init__(self) -> None:
        self._runs: dict[str, TaskRun] = {}
        self._order: deque[str] = deque(maxlen=HISTORY_MAX)
        self._write_running: str | None = None  # 内存写槽：当前运行中的写任务 run id
        self._bg: set[asyncio.Task[None]] = set()

    # ── 写锁（与 hourly_update.sh::acquire_write_lock 同原语） ──

    async def _acquire_write_lock(self) -> None:
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + LOCK_WAIT_S
        while True:
            try:
                WRITE_LOCK.mkdir()
            except FileExistsError:
                pid = self._lock_pid()
                if pid and not _pid_alive(pid):
                    shutil.rmtree(WRITE_LOCK, ignore_errors=True)  # 陈旧锁清理
                    continue
                if time.monotonic() >= deadline:
                    raise LockBusy(
                        f"调度器正在写入（update-write.lock 持有者 pid={pid or 'unknown'}），"
                        f"等待 {LOCK_WAIT_S:.0f}s 后放弃"
                    ) from None
                await asyncio.sleep(2)
                continue
            (WRITE_LOCK / "pid").write_text(str(os.getpid()), encoding="utf-8")
            return

    def _lock_pid(self) -> int | None:
        try:
            return int((WRITE_LOCK / "pid").read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None

    # ── 启动 ──

    async def start(self, task_id: str, raw_params: dict[str, Any]) -> TaskRun:
        """启动任务；写锁冲突/参数错误同步抛出（HTTP 409/400），不留悬空任务。"""
        spec = registry.SPEC_BY_ID.get(task_id)
        if spec is None:
            raise TaskNotFound(f"未注册的任务: {task_id}")
        params = registry.validate_params(spec, raw_params)

        if spec.write and self._write_running is not None:
            raise WriteSlotBusy(f"已有写任务运行中（run={self._write_running}），写类别全局互斥")
        if spec.write and spec.self_lock and WRITE_LOCK.is_dir():
            raise LockBusy(
                f"调度器正在写入（update-write.lock pid={self._lock_pid() or 'unknown'}），"
                "shell 任务自身将获取该锁，不重复排队"
            )

        run = TaskRun(spec, params)
        self._runs[run.id] = run
        self._order.append(run.id)
        if spec.write:
            self._write_running = run.id
            if not spec.self_lock:
                try:
                    await self._acquire_write_lock()
                except LockBusy:
                    self._release_write(run)
                    run.push_line("[ui] 拒绝启动：调度器正在写入")
                    run.set_state("cancelled")
                    raise
                run.lock_held = True
        self._persist()
        self._spawn(self._runner(run))
        return run

    def _release_write(self, run: TaskRun) -> None:
        if run.lock_held:
            shutil.rmtree(WRITE_LOCK, ignore_errors=True)
            run.lock_held = False
        if self._write_running == run.id:
            self._write_running = None

    def _spawn(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)

    # ── 执行 ──

    async def _runner(self, run: TaskRun) -> None:
        spec = run.spec
        try:
            run.started_at = _now_iso()
            run.set_state("running")
            exit_code: int | None = None
            try:
                if spec.chain:
                    exit_code = await self._run_chain(run)
                else:
                    exit_code = await self._run_single(run)
            finally:
                self._collect_artifacts(run)
            if run.state in TERMINAL_STATES:  # 取消/超时已在执行路径定终态
                return
            if run.cancel_requested:  # 取消与退出码映射的竞态：以取消为准
                run.set_state("cancelled")
                return
            if exit_code == 0:
                run.set_state("success", exit_code=0)
            elif exit_code == 2:
                run.push_line("[ui] exit 2：数据降级但仍产出（详见脚本输出）")
                run.set_state("success", exit_code=2)
            else:
                run.set_state("failed", exit_code=exit_code)
        except Exception as exc:  # 防御：任何异常都不应让任务悬在 running
            run.push_line(f"[ui] 任务异常: {type(exc).__name__}: {exc}")
            if run.state not in TERMINAL_STATES:
                run.set_state("failed")
        finally:
            self._release_write(run)
            self._persist()

    def _argv(self, script: str, kind: str, args: list[str]) -> list[str]:
        if kind == "shell":
            return ["bash", script, *args]
        uv = shutil.which("uv") or "uv"
        # --no-sync：子任务复用服务端已就绪的环境，避免并发 uv sync 互踩/裁剪依赖
        return [uv, "run", "--no-sync", "python", script, *args]

    async def _run_single(self, run: TaskRun) -> int | None:
        argv = self._argv(run.spec.script, run.spec.kind, registry.build_argv(run.spec, run.params))
        run.push_line(f"$ {' '.join(argv)}")
        return await self._exec(run, argv, run.spec.kind, run.spec.timeout_s)

    async def _run_chain(self, run: TaskRun) -> int | None:
        spec = run.spec
        steps = list(spec.chain)
        exit_code: int | None = 0
        for i, key in enumerate(steps, 1):
            if run.cancel_requested:
                run.set_state("cancelled")
                return None
            script = registry.script_for(spec, chain_key=key)
            args = registry.build_argv(spec, run.params, chain_key=key)
            step_argv = self._argv(script, "python", args)
            run.steps.append({"key": key, "script": script, "argv": step_argv})
            run.push_line(f"[{i}/{len(steps)}] {key} $ {' '.join(step_argv)}")
            step_started_ts = time.time()
            exit_code = await self._exec(run, step_argv, "python", spec.timeout_s)
            run.steps[-1]["exit_code"] = exit_code
            run.steps[-1]["artifacts"] = self._fresh_artifacts(run, key, step_started_ts)
            run.push_line(f"[{i}/{len(steps)}] {key} exit {exit_code}")
            if not run.steps[-1]["artifacts"] and run.state not in TERMINAL_STATES:
                hint = (
                    "（liquidity exit 0 = 本轮无需生成新日报，原因见上方脚本输出："
                    "非交易日回补对象已存在，或显式指定了非交易日）"
                    if key == "liquidity" and exit_code == 0
                    else ""
                )
                run.push_line(f"[{i}/{len(steps)}] {key}：本轮无新报告产物{hint}")
            if run.state in TERMINAL_STATES:
                return None
            if key == "liquidity" and exit_code == 3 and len(steps) > 1:
                run.push_line(
                    "流动性日报生成失败（exit 3），中止全链路（同 generate_report.py::run_chain）"
                )
                return 3
        return exit_code

    def _fresh_artifacts(self, run: TaskRun, key: str, since_ts: float) -> list[str]:
        """该报告步骤本轮新生成的主产物相对路径（可能为空）。

        口径同 generate_report.py::collect_fresh_artifacts：以 mtime ≥ 步骤开始
        时刻判定新鲜度——非交易日跳过、失败等场景下旧产物不会被误当成新报告。
        """
        try:
            module = _load_generate_report()
            paths = module.report_artifacts(key, dict(run.params))
        except Exception as exc:
            run.push_line(f"[ui] {key} 产物推断失败（不影响任务结果）: {exc}")
            return []
        return [
            str(p.relative_to(ROOT)) for p in paths if p.is_file() and p.stat().st_mtime >= since_ts
        ]

    async def _exec(self, run: TaskRun, argv: list[str], kind: str, timeout_s: int) -> int | None:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=ROOT,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
        run.pid = proc.pid
        assert proc.stdout is not None
        pump = asyncio.create_task(self._pump(proc.stdout, run))
        try:
            await asyncio.wait_for(proc.wait(), timeout=timeout_s)
        except TimeoutError:
            run.push_line(f"[ui] 超时（上限 {timeout_s}s），按 {kind} 任务信号分级终止")
            run.cancel_requested = True
            run.set_state("timeout")
            await self._terminate(run, kind)
            await self._drain(pump)
            return None
        await self._drain(pump)
        return proc.returncode

    async def _pump(self, stream: asyncio.StreamReader, run: TaskRun) -> None:
        buf = b""
        while chunk := await stream.read(4096):
            parts = re.split(b"[\r\n]", buf + chunk)
            buf = parts.pop()
            for part in parts:
                run.push_line(part.decode("utf-8", "replace"))
        if buf:
            run.push_line(buf.decode("utf-8", "replace"))

    async def _drain(self, pump: asyncio.Task[None]) -> None:
        try:
            await asyncio.wait_for(pump, timeout=5)
        except (TimeoutError, asyncio.CancelledError):
            pump.cancel()

    def _signal_plan(self, kind: str) -> list[signal.Signals]:
        first = signal.SIGINT if kind == "python" else signal.SIGTERM
        return [first, signal.SIGTERM, signal.SIGKILL]

    async def _terminate(self, run: TaskRun, kind: str) -> None:
        """按进程组分级终止：SIGINT/SIGTERM → 宽限 → SIGKILL（审计 H-2/L-1）。"""
        plan = self._signal_plan(kind)
        for i, sig in enumerate(plan):
            if run.pid:
                try:
                    os.killpg(run.pid, sig)
                except ProcessLookupError:
                    return  # 进程组已退出
            if i < len(plan) - 1:
                await asyncio.sleep(GRACE_S if i == 0 else 3.0)

    # ── 取消 ──

    async def cancel(self, task_run_id: str) -> TaskRun:
        run = self.get(task_run_id)
        if run.state in TERMINAL_STATES:
            return run
        run.cancel_requested = True
        if run.state == "queued":
            run.set_state("cancelled")
            return run
        run.push_line("[ui] 收到取消请求，按任务类型信号分级终止…")
        self._spawn(self._cancel_later(run))
        return run

    async def _cancel_later(self, run: TaskRun) -> None:
        await self._terminate(run, run.spec.kind)
        if run.state not in TERMINAL_STATES:
            run.set_state("cancelled")

    # ── 产物 ──

    def _collect_artifacts(self, run: TaskRun) -> None:
        spec = run.spec
        rels: list[str] = []
        if spec.chain:
            # 链路：复用各步骤已判定的新鲜产物（_run_chain 逐步记录）
            for step in run.steps:
                rels.extend(step.get("artifacts") or [])
        elif spec.id.startswith("report_"):
            key = spec.id.removeprefix("report_")
            if key in ("liquidity", "kline", "fdam", "fdam_card"):
                rels = self._fresh_artifacts(run, key, run.started_ts)
        if spec.id == "viz_refresh":
            for name in ("data.js", "data.json"):
                p = ROOT / "visualization" / name
                if p.is_file():
                    rels.append(f"visualization/{name}")
        if spec.id == "dataset_stats":
            p = ROOT / "var" / "run" / "dataset_stats_ui.txt"
            if p.is_file():
                rels.append("var/run/dataset_stats_ui.txt")
        seen: set[str] = set()
        for rel in rels:
            if rel not in seen:
                seen.add(rel)
                run.artifacts.append(rel)
        if run.artifacts:
            run.push_line("[ui] 产物: " + " · ".join(run.artifacts))

    # ── 持久化 / 恢复 / 关闭 ──

    def _persist(self) -> None:
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        records = [self._runs[rid].record() for rid in self._order if rid in self._runs]
        tmp = TASKS_FILE.with_suffix(".json.tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, TASKS_FILE)  # temp → fsync → rename-swap（审计 L-2）

    def get(self, task_run_id: str) -> TaskRun:
        run = self._runs.get(task_run_id)
        if run is None:
            raise TaskNotFound(task_run_id)
        return run

    def list_runs(self) -> list[dict[str, Any]]:
        return [self._runs[rid].record() for rid in reversed(self._order) if rid in self._runs]

    async def recover(self) -> None:
        """启动恢复（审计 L-1）：遗留 running/queued 标记 interrupted 并清理孤儿进程组。"""
        if not TASKS_FILE.is_file():
            return
        try:
            records: list[dict[str, Any]] = json.loads(TASKS_FILE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        for rec in records:
            if rec.get("state") not in ("running", "queued"):
                continue
            pid = rec.get("pid")
            if pid and _pid_alive(int(pid) if pid else None):
                try:
                    os.killpg(int(pid), signal.SIGTERM)
                except (ProcessLookupError, PermissionError, OSError):
                    pass
            rec["state"] = "interrupted"
            rec["ended_at"] = rec.get("ended_at") or _now_iso()
        for rec in records:  # 历史恢复进内存（只读展示，不可再操作）
            if rec["id"] in self._runs:
                continue
            shim = TaskRun(registry.SPEC_BY_ID.get(rec["task_id"], registry.SPECS[0]), {})
            shim.id = rec["id"]
            attrs = ("state", "exit_code", "started_at", "ended_at", "pid", "artifacts", "steps")
            for attr in attrs:
                setattr(shim, attr, rec.get(attr))
            self._runs[shim.id] = shim
            self._order.append(shim.id)
        self._persist()

    async def shutdown(self) -> None:
        """服务停止：终止全部运行中子进程组（防孤儿），标记 interrupted。"""
        for rid in list(self._order):
            run = self._runs.get(rid)
            if run is None or run.state not in ("running", "queued"):
                continue
            if run.pid and _pid_alive(run.pid):
                for sig in (signal.SIGTERM, signal.SIGKILL):
                    try:
                        os.killpg(run.pid, sig)
                    except (ProcessLookupError, OSError):
                        break
                    await asyncio.sleep(1)
            run.set_state("interrupted")
            self._release_write(run)
        self._persist()
