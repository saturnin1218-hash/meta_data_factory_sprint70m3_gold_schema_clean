from __future__ import annotations

import pandas as pd

from meta_data_factory.validation.silver_qa import run_silver_qa


def test_silver_qa_detects_unpublished_join() -> None:
    df = pd.DataFrame({
        'timestamp': pd.to_datetime(['2026-01-01T01:00:00Z'], utc=True),
        'symbol': ['BTCUSDT'],
        'open': [1.0], 'high': [1.0], 'low': [1.0], 'close': [1.0],
        '_metrics_source_timestamp': pd.to_datetime(['2026-01-01T00:00:00Z'], utc=True),
        '_metrics_published_at': pd.to_datetime(['2026-01-01T02:00:00Z'], utc=True),
        '_pit_as_of': ['2026-01-01T10:00:00+00:00'],
    })
    report = run_silver_qa(df)
    codes = {issue.code for issue in report.issues}
    assert 'SILVER_METRICS_UNPUBLISHED_JOIN' in codes
