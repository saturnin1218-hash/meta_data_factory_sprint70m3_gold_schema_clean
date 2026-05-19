from __future__ import annotations

import pytest

from meta_data_factory.pipeline_full import SilverStageError, run_full_pipeline


def test_run_full_pipeline_wraps_silver_errors(monkeypatch, tmp_path) -> None:
    cfg = {
        'paths': {'raw': str(tmp_path / 'raw'), 'bronze': str(tmp_path / 'bronze'), 'silver': str(tmp_path / 'silver')},
        'data': {'dataset': 'klines', 'symbol': 'BTCUSDT', 'interval': '1h', 'start': '2024-01-01', 'end': '2024-01-02'},
        'execution': {'fail_on_qa_error': True},
    }

    monkeypatch.setattr('meta_data_factory.pipeline_full.build_items', lambda **kwargs: [])
    monkeypatch.setattr('meta_data_factory.pipeline_full.build_batch_items_from_raw_root', lambda **kwargs: [])

    class DummyExec:
        status = 'ok'
        item_count = 0
        success_count = 0
        failed_count = 0
        qa_failed_count = 0
        written_count = 0

    monkeypatch.setattr('meta_data_factory.pipeline_full.process_many_raw_zips_to_bronze', lambda **kwargs: DummyExec())

    class DummyEngine:
        def __init__(self, *args, **kwargs):
            pass
        def merge_symbol_period(self, **kwargs):
            raise RuntimeError('unexpected-silver')

    monkeypatch.setattr('meta_data_factory.pipeline_full.SilverMergeEngine', DummyEngine)

    with pytest.raises(SilverStageError) as exc:
        run_full_pipeline(cfg)
    assert exc.value.stage == 'silver'
    assert exc.value.cause is not None
