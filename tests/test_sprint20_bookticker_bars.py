from __future__ import annotations

import pandas as pd

from meta_data_factory.normalization.bookticker_bars import BookTickerBarsConfig, build_bookticker_bars


def test_build_bookticker_bars_institutional_features() -> None:
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                [
                    "2025-01-01T00:10:00Z",
                    "2025-01-01T00:50:00Z",
                    "2025-01-01T01:05:00Z",
                    "2025-01-01T01:55:00Z",
                ],
                utc=True,
            ),
            "symbol": ["BTCUSDT"] * 4,
            "best_bid_price": [100.0, 100.4, 101.0, 101.4],
            "best_bid_qty": [5.0, 6.0, 7.0, 8.0],
            "best_ask_price": [100.2, 100.6, 101.2, 101.8],
            "best_ask_qty": [4.0, 5.0, 6.0, 7.0],
        }
    )
    out = build_bookticker_bars(df, BookTickerBarsConfig(interval="1h"))
    assert len(out) == 2
    assert int(out.loc[0, "book_update_count"]) == 2
    assert float(out.loc[0, "book_last_bid_price"]) == 100.4
    assert float(out.loc[1, "book_last_ask_price"]) == 101.8
    assert abs(float(out.loc[0, "book_mid_price_mean"]) - 100.3) < 1e-9
    assert abs(float(out.loc[1, "book_spread_mean"]) - 0.3) < 1e-9
    assert "book_microprice_mean" in out.columns
    assert "book_update_rate" in out.columns
    assert "book_best_bid_price" in out.columns
    assert bool(out.loc[0, "book_has_data"]) is True
