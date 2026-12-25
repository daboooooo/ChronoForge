"""注册脚本：ccxt dataset_id 市场类型段与清单发现。

多 interval 改造后 ccxt builder 返回 list[dict]（yahoo/fred builder 仍返回
单 dict，register_all 统一兼容），断言按 spec[0] 口径。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from register_symbols_in_json_files import (  # noqa: E402
    discover_manifests,
    make_ccxt_ohlcv_spec,
)


def test_spot_spec_puts_market_type_in_id_and_params() -> None:
    (spec,) = make_ccxt_ohlcv_spec("binance", "spot")(
        "BTCUSDT", {"ticker": "BTC/USDT", "desc": "btc"}
    )
    assert spec["dataset_id"] == "CCXT:BTCUSDT:SPOT:OHLCV:1d"
    assert spec["params"]["market_type"] == "spot"
    assert spec["params"]["symbol"] == "BTC/USDT"
    assert spec["entity_id"] == "BTCUSDT"


def test_futures_spec_uses_futures_segment() -> None:
    (spec,) = make_ccxt_ohlcv_spec("binance", "futures")(
        "BTCUSDT:USDT", {"ticker": "BTC/USDT:USDT", "desc": "btc perp"}
    )
    assert spec["dataset_id"] == "CCXT:BTCUSDT:USDT:FUTURES:OHLCV:1d"
    assert spec["params"]["market_type"] == "futures"
    assert spec["params"]["symbol"] == "BTC/USDT:USDT"


def test_discover_manifests_maps_spot_futures_and_stocks(tmp_path) -> None:
    (tmp_path / "binance_spot_symbols.json").write_text(
        json.dumps({"BTCUSDT": {"ticker": "BTC/USDT"}}), encoding="utf-8"
    )
    (tmp_path / "binance_futures_symbols.json").write_text(
        json.dumps({"BTCUSDT:USDT": {"ticker": "BTC/USDT:USDT"}}),
        encoding="utf-8",
    )
    (tmp_path / "binance_stocks.json").write_text(
        json.dumps({"XAAPLUSDT": {"ticker": "XAAPL/USDT"}}), encoding="utf-8"
    )

    manifests = discover_manifests(tmp_path)

    (spot,) = manifests["binance_spot_symbols.json"][1](
        "BTCUSDT", {"ticker": "BTC/USDT"}
    )
    (fut,) = manifests["binance_futures_symbols.json"][1](
        "BTCUSDT:USDT", {"ticker": "BTC/USDT:USDT"}
    )
    (stock,) = manifests["binance_stocks.json"][1](
        "XAAPLUSDT", {"ticker": "XAAPL/USDT"}
    )
    assert spot["dataset_id"] == "CCXT:BTCUSDT:SPOT:OHLCV:1d"
    assert fut["dataset_id"] == "CCXT:BTCUSDT:USDT:FUTURES:OHLCV:1d"
    assert stock["dataset_id"] == "CCXT:XAAPLUSDT:SPOT:OHLCV:1d"
    assert stock["params"]["market_type"] == "spot"
