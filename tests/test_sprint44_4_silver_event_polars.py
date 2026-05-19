from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest


def _write(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def test_silver_bookticker_aggtrades_polars_fast_path_preserves_event_counts(tmp_path: Path) -> None:
    pytest.importorskip("polars")
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    symbol = "BTCUSDT"

    base_ts = pd.to_datetime(["2024-02-01 00:00:00Z", "2024-02-01 01:00:00Z"])
    close_ts = pd.to_datetime(["2024-02-01 00:59:59.999Z", "2024-02-01 01:59:59.999Z"])
    klines = pd.DataFrame({
        "timestamp": base_ts,
        "symbol": [symbol, symbol],
        "open": [1.0, 2.0], "high": [1.2, 2.2], "low": [0.9, 1.9], "close": [1.1, 2.1],
        "volume": [10.0, 20.0], "quote_asset_volume": [11.0, 42.0],
        "number_of_trades": [2, 2], "taker_buy_base_asset_volume": [5.0, 10.0],
        "taker_buy_quote_asset_volume": [5.5, 21.0], "close_time": close_ts,
    })
    _write(klines, bronze / "klines" / symbol / "1h" / "2024" / "02" / "klines_BTCUSDT_1h_2024-02.parquet")

    # Duplicate event timestamps are intentional. The fast path must aggregate all events,
    # not drop them with a timestamp-level dedupe before resampling.
    event_ts = pd.to_datetime([
        "2024-02-01 00:00:01Z", "2024-02-01 00:00:01Z", "2024-02-01 01:00:01Z"
    ])
    book = pd.DataFrame({
        "timestamp": event_ts,
        "symbol": [symbol, symbol, symbol],
        "best_bid_price": [100.0, 101.0, 200.0],
        "best_bid_qty": [1.0, 1.0, 2.0],
        "best_ask_price": [100.5, 101.5, 200.5],
        "best_ask_qty": [1.0, 1.0, 2.0],
    })
    _write(book, bronze / "bookTicker" / symbol / "na" / "2024" / "02" / "bookTicker_BTCUSDT_2024-02.parquet")

    trades = pd.DataFrame({
        "timestamp": event_ts,
        "symbol": [symbol, symbol, symbol],
        "price": [100.0, 101.0, 200.0],
        "quantity": [1.0, 2.0, 3.0],
        "notional": [100.0, 202.0, 600.0],
        "aggressor_side": ["buy", "sell", "buy"],
    })
    _write(trades, bronze / "aggTrades" / symbol / "na" / "2024" / "02" / "aggTrades_BTCUSDT_2024-02.parquet")

    engine = SilverMergeEngine(bronze_root=bronze, silver_root=silver, parquet_engine="polars", aggtrades_engine="polars")
    result = engine.merge_symbol_period(symbol=symbol, interval="1h", date_token="2024-02", overwrite=True, qa_min_rows=1)
    out = pd.read_parquet(result.output_path)

    assert result.qa_passed is True
    assert int(out.loc[0, "book_update_count"]) == 2
    assert int(out.loc[0, "agg_trade_count"]) == 2
    assert float(out.loc[0, "agg_volume"]) == pytest.approx(3.0)
