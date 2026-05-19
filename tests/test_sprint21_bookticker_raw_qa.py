from __future__ import annotations

import pandas as pd

from meta_data_factory.sources.binance.raw_qa import run_binance_raw_qa


def test_bookticker_allows_duplicate_transaction_event_timestamps() -> None:
    df = pd.DataFrame(
        {
            "transaction_time": pd.to_datetime([
                "2024-03-25T00:00:00Z",
                "2024-03-25T00:00:00Z",
            ], utc=True),
            "event_time": pd.to_datetime([
                "2024-03-25T00:00:00Z",
                "2024-03-25T00:00:00Z",
            ], utc=True),
            "best_bid_price": [3500.0, 3500.0],
            "best_bid_qty": [5.0, 4.0],
            "best_ask_price": [3500.1, 3500.1],
            "best_ask_qty": [6.0, 7.0],
        }
    )

    report = run_binance_raw_qa(df, dataset="bookTicker")
    assert report.passed is True
    assert not any(issue.code == "RAW_DUPLICATE_KEYS" for issue in report.issues)


def test_bookticker_invalid_bid_ask_still_fails() -> None:
    df = pd.DataFrame(
        {
            "transaction_time": pd.to_datetime(["2024-03-25T00:00:00Z"], utc=True),
            "event_time": pd.to_datetime(["2024-03-25T00:00:00Z"], utc=True),
            "best_bid_price": [3500.2],
            "best_bid_qty": [5.0],
            "best_ask_price": [3500.1],
            "best_ask_qty": [6.0],
        }
    )

    report = run_binance_raw_qa(df, dataset="bookTicker")
    assert report.passed is False
    assert any(issue.code == "RAW_BOOKTICKER_CROSSED_BOOK" for issue in report.issues)
