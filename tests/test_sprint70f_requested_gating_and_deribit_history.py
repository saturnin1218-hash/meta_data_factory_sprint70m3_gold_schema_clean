from __future__ import annotations

from pathlib import Path

import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine
from meta_data_factory.sources.deribit.options_history import fetch_deribit_options_history_trades


class _Resp:
    status_code = 200
    text = "ok"

    def json(self):
        return {
            "jsonrpc": "2.0",
            "result": {
                "has_more": False,
                "trades": [
                    {
                        "timestamp": int(pd.Timestamp("2024-01-01T00:00:01Z").timestamp() * 1000),
                        "trade_id": "abc",
                        "instrument_name": "BTC-26JAN24-40000-C",
                        "price": 0.1,
                        "amount": 2.0,
                        "direction": "buy",
                        "iv": 65.0,
                        "index_price": 40000.0,
                    }
                ],
            },
        }


class _Session:
    def __init__(self):
        self.urls = []
        self.params = []

    def get(self, url, params=None, timeout=None):
        self.urls.append(url)
        self.params.append(params or {})
        return _Resp()


def _write_base_klines(bronze: Path):
    path = bronze / "klines" / "BTCUSDT" / "1h" / "2024" / "01" / "klines_BTCUSDT_1h_2024-01.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"], utc=True),
        "close_time": pd.to_datetime(["2024-01-01T00:59:59.999Z", "2024-01-01T01:59:59.999Z"], utc=True),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "open": [1.0, 2.0],
        "high": [1.0, 2.0],
        "low": [1.0, 2.0],
        "close": [1.0, 2.0],
        "volume": [10.0, 10.0],
    }).to_parquet(path, index=False)


def test_sprint70f_silver_requested_datasets_gating_ignores_residual_bookticker(tmp_path: Path, monkeypatch):
    bronze = tmp_path / "bronze"
    _write_base_klines(bronze)
    engine = SilverMergeEngine(bronze_root=bronze, silver_root=tmp_path / "silver")

    def explode(*args, **kwargs):
        raise AssertionError("bookTicker must not be loaded when absent from requested_datasets")

    monkeypatch.setattr(engine, "_load_optional_bookticker", explode)
    result = engine.merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        requested_datasets=["klines"],
        qa_min_rows=1,
        fail_on_qa_error=False,
        overwrite=True,
    )
    out = pd.read_parquet(result.output_path)
    assert "bookticker_mid_price" not in out.columns


def test_sprint70f_deribit_history_fetch_uses_history_host_and_writes_normalized_raw(tmp_path: Path):
    session = _Session()
    res = fetch_deribit_options_history_trades(
        currency="BTC",
        start="2024-01-01",
        end="2024-01-02",
        output_root=tmp_path / "raw",
        session=session,
        sleep_sec=0,
        overwrite=True,
    )
    assert "https://history.deribit.com/api/v2/public/get_last_trades_by_currency_and_time" == session.urls[0]
    assert session.params[0]["kind"] == "option"
    df = pd.read_parquet(res.output_path)
    assert len(df) == 1
    assert df.loc[0, "option_type"] == "call"
    assert float(df.loc[0, "strike"]) == 40000.0
    assert "history_source" in df.columns
