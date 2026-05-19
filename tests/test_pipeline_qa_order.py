from pathlib import Path

import pandas as pd

from meta_data_factory.sources.binance import pipeline as p
from meta_data_factory.sources.binance.pipeline import RawToBronzeResult


def test_process_raw_zip_to_bronze_runs_raw_qa_before_adapt(monkeypatch, tmp_path: Path):
    parsed_df = pd.DataFrame({
        "open_time": pd.to_datetime(["2024-01-01T00:00:00Z"]),
        "open": [1.0],
        "high": [1.1],
        "low": [0.9],
        "close": [1.0],
        "close_time": pd.to_datetime(["2024-01-01T00:59:59Z"]),
    })
    adapted_df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z"]),
        "open": [1.0],
        "high": [1.1],
        "low": [0.9],
        "close": [1.0],
    })

    class Parsed:
        row_count = 1
        dataframe = parsed_df

    class Adapted:
        dataframe = adapted_df

    observed = {}

    monkeypatch.setattr(p, '_run_parse', lambda *args, **kwargs: Parsed())
    monkeypatch.setattr(p, '_run_adapt', lambda *args, **kwargs: Adapted())

    def fake_run_qa(df, dataset, min_rows, null_threshold_critical, null_threshold_warning):
        observed['columns'] = list(df.columns)
        return p.QAReport(dataset=dataset, passed=True, row_count=len(df), column_count=len(df.columns), issues=[], stats={})

    monkeypatch.setattr(p, '_run_qa', fake_run_qa)

    class StoreResult:
        output_path = str(tmp_path / 'x.parquet')
        manifest_path = str(tmp_path / 'x.manifest.json')

    monkeypatch.setattr(p, '_run_bronze_write', lambda *args, **kwargs: StoreResult())

    result = p.process_raw_zip_to_bronze(
        zip_path=tmp_path / 'BTCUSDT-1h-2024-01-01.zip',
        dataset='klines',
        symbol='BTCUSDT',
        interval='1h',
        date_token='2024-01-01',
        bronze_root=tmp_path,
    )

    assert isinstance(result, RawToBronzeResult)
    assert observed['columns'][0] == 'open_time'
    assert result.qa_passed is True
