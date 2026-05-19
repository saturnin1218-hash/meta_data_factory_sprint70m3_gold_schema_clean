import pandas as pd

from meta_data_factory.sources.binance.raw_qa import run_binance_raw_qa


def test_premiumindexklines_allows_negative_ohlc_when_bar_is_consistent() -> None:
    df = pd.DataFrame({
        "open_time": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"], utc=True),
        "open": [-0.0010, 0.0002],
        "high": [0.0005, 0.0008],
        "low": [-0.0015, -0.0004],
        "close": [-0.0002, -0.0001],
        "close_time": pd.to_datetime(["2024-01-01T00:59:59Z", "2024-01-01T01:59:59Z"], utc=True),
        "volume": [10.0, 11.0],
        "quote_asset_volume": [20.0, 21.0],
        "number_of_trades": [100, 101],
        "taker_buy_base_asset_volume": [0.0, 0.0],
        "taker_buy_quote_asset_volume": [0.0, 0.0],
    })

    qa = run_binance_raw_qa(df, dataset="premiumIndexKlines")

    assert qa.passed is True
    assert not any(issue.code == "RAW_KLINES_NON_POSITIVE_OHLC" for issue in qa.issues)


def test_markpriceklines_still_rejects_negative_ohlc() -> None:
    df = pd.DataFrame({
        "open_time": pd.to_datetime(["2024-01-01T00:00:00Z"], utc=True),
        "open": [-1.0],
        "high": [1.0],
        "low": [-2.0],
        "close": [0.5],
        "close_time": pd.to_datetime(["2024-01-01T00:59:59Z"], utc=True),
        "volume": [10.0],
        "quote_asset_volume": [20.0],
        "number_of_trades": [100],
        "taker_buy_base_asset_volume": [0.0],
        "taker_buy_quote_asset_volume": [0.0],
    })

    qa = run_binance_raw_qa(df, dataset="markPriceKlines")

    assert qa.passed is False
    assert any(issue.code == "RAW_KLINES_NON_POSITIVE_OHLC" for issue in qa.issues)
