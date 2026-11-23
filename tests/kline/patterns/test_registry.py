"""Task 12: patterns/registry.py 测试。"""

from __future__ import annotations

import pytest

from kline_analysis.exceptions import ConfigError
from kline_analysis.patterns.models import Pattern
from kline_analysis.patterns.registry import PatternRegistry


class _StubRecognizer:
    """最小可调用识别器（满足 Protocol 结构即可）。"""

    def __init__(self, type_tag: str) -> None:
        self.type_tag = type_tag

    def recognize(self, ctx):  # type: ignore[no-untyped-def]
        return [
            Pattern(
                type=self.type_tag,
                k=0.0,
                b=0.0,
                start_index=0,
                start_timestamp=0.0,
                end_index=0,
                end_timestamp=0.0,
                segments_count=0,
                volatility=0.0,
                sub_scores={},
                total_score=0.0,
            )
        ]


def test_register_and_get() -> None:
    reg = PatternRegistry()
    r = _StubRecognizer("head_shoulder_top")
    reg.register("head_shoulder_top", r)
    assert reg.list_recognizers() == ["head_shoulder_top"]
    assert reg.get("head_shoulder_top") is r


def test_duplicate_register_raises() -> None:
    reg = PatternRegistry()
    reg.register("x", _StubRecognizer("x"))
    with pytest.raises(ConfigError):
        reg.register("x", _StubRecognizer("x"))


def test_get_unknown_raises() -> None:
    reg = PatternRegistry()
    with pytest.raises(ConfigError):
        reg.get("not_registered")


def test_register_decorator() -> None:
    reg = PatternRegistry()

    @reg.register_decorator("y")
    class _Rec:
        def recognize(self, ctx):  # type: ignore[no-untyped-def]
            return []

    assert "y" in reg.list_recognizers()
    inst = reg.get("y")
    assert isinstance(inst, type)  # 装饰器返回原类对象
    assert inst().recognize(None) == []  # type: ignore[arg-type]


def test_registry_is_instance_scoped() -> None:
    """禁止全局单例：两个 Registry 实例互不影响。"""
    r1 = PatternRegistry()
    r2 = PatternRegistry()
    r1.register("a", _StubRecognizer("a"))
    assert r1.list_recognizers() == ["a"]
    assert r2.list_recognizers() == []
    with pytest.raises(ConfigError):
        r2.get("a")
