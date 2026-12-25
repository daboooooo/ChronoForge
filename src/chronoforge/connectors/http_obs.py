"""HTTP 请求/重试观测计数器（D13 L7，审计 F-01 观测列）。

真实连接器经 httpx Client 的 response 事件钩子计数，满足
pipeline/runner.py::_ConnectorObs 协议；FetchStage 读取增量计入
run_log.request_count / retry_count（读取侧已有，L302-367）。

计数语义：
- request_count = 收到的 HTTP 响应数（含 429/错误响应与重试——每次
  真实发出的请求恰好一个响应）；连接器内部重试逻辑负责另加 retry_count，
  stage 级重试（R2-04）由 FetchStage 的 retry_calls 独立记账。
- 每连接器实例一个计数器；backfill 并行下每 dataset 一个 worker 线程、
  一个连接器实例，无跨线程共享，无需加锁。
"""

from __future__ import annotations

import httpx


class HttpObs:
    """单连接器实例的 HTTP 观测计数器。"""

    def __init__(self) -> None:
        self.request_count: int = 0
        self.retry_count: int = 0

    def on_response(self, response: httpx.Response) -> None:
        """httpx response 事件钩子：每收到一个响应计一次。"""
        self.request_count += 1


def observed_event_hooks(obs: HttpObs) -> dict[str, list]:
    """构造 httpx.Client(event_hooks=...) 用的观测钩子字典。"""
    return {"response": [obs.on_response]}
