from __future__ import annotations

import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_merge_asof_uses_publication_lag() -> None:
    engine = SilverMergeEngine(bronze_root='.', silver_root='.')
    left = pd.DataFrame({
        'timestamp': pd.to_datetime(['2026-01-01T01:00:00Z', '2026-01-01T03:00:00Z'], utc=True),
        'symbol': ['BTCUSDT', 'BTCUSDT'],
    })
    right = pd.DataFrame({
        'timestamp': pd.to_datetime(['2026-01-01T00:00:00Z'], utc=True),
        'symbol': ['BTCUSDT'],
        'open_interest': [10.0],
    })
    merged, diagnostics = engine._merge_asof_causal(left, right, tolerance='10h', source_name='metrics', expected_symbol='BTCUSDT', publication_lag='2h', pit_as_of=pd.Timestamp('2026-01-01T10:00:00Z'))
    assert pd.isna(merged.loc[0, '_metrics_source_timestamp'])
    assert merged.loc[1, 'open_interest'] == 10.0
    assert diagnostics['publication_lag'] == '2h'
