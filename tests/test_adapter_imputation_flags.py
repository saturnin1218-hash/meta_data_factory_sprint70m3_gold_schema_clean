from __future__ import annotations

import pandas as pd

from meta_data_factory.sources.binance.adapter import adapt_binance_dataframe


def test_quote_asset_volume_is_not_silently_imputed() -> None:
    df = pd.DataFrame({
        'open_time': ['2026-01-01T00:00:00Z'],
        'close_time': ['2026-01-01T00:59:59Z'],
        'open': ['100'],
        'high': ['101'],
        'low': ['99'],
        'close': ['100'],
        'volume': ['5'],
    })
    adapted = adapt_binance_dataframe(df, dataset='klines', symbol='BTCUSDT', interval='1h').dataframe
    assert bool(adapted.loc[0, '_quote_asset_volume_missing_source']) is True
    assert bool(adapted.loc[0, '_quote_asset_volume_imputed']) is False
    assert pd.isna(adapted.loc[0, 'quote_asset_volume'])
