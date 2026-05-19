from pathlib import Path

from meta_data_factory.pipeline_full import run_full_pipeline


class DummyDownloader:
    def __init__(self, *args, **kwargs):
        pass

    def download_item(self, item, overwrite=False):
        return {'status': 'downloaded', 'dataset': item.dataset}


class DummyMergeResult:
    def to_dict(self):
        return {'ok': True, 'row_count': 1, 'qa_issue_count': 0}


class DummyMergeEngine:
    def __init__(self, *args, **kwargs):
        pass

    def merge_symbol_period(self, **kwargs):
        return DummyMergeResult()


class DummyExecution:
    def __init__(self, status='ok', item_count=1, success_count=1, failed_count=0, qa_failed_count=0, written_count=1):
        self.status = status
        self.item_count = item_count
        self.success_count = success_count
        self.failed_count = failed_count
        self.qa_failed_count = qa_failed_count
        self.written_count = written_count


def test_full_pipeline_runs_multiple_datasets(monkeypatch, tmp_path: Path):
    import meta_data_factory.pipeline_full as pf
    datasets_seen = []

    def fake_build_items(dataset, symbol, start, end, granularity, interval):
        datasets_seen.append((dataset, interval))
        class Item:
            def __init__(self, dataset):
                self.dataset = dataset
        return [Item(dataset)]

    def fake_build_batch_items_from_raw_root(raw_root, dataset=None, symbol=None, interval=None):
        return [{'zip_path': f'{dataset}.zip', 'dataset': dataset, 'symbol': symbol, 'interval': interval, 'date_token': '2024-01-01'}]

    monkeypatch.setattr(pf, 'build_items', fake_build_items)
    monkeypatch.setattr(pf, 'BinanceVisionDownloader', DummyDownloader)
    monkeypatch.setattr(pf, 'build_batch_items_from_raw_root', fake_build_batch_items_from_raw_root)
    monkeypatch.setattr(pf, 'process_many_raw_zips_to_bronze', lambda **kwargs: DummyExecution())
    monkeypatch.setattr(pf, 'SilverMergeEngine', DummyMergeEngine)

    cfg = {
        'data': {
            'dataset': 'klines',
            'datasets': ['klines', 'metrics', 'fundingRate', 'aggTrades', 'markPriceKlines', 'indexPriceKlines', 'premiumIndexKlines'],
            'symbol': 'BTCUSDT',
            'interval': '1h',
            'start': '2024-01-01',
            'end': '2024-01-03',
            'granularity': 'daily',
        },
        'paths': {'raw': str(tmp_path / 'raw'), 'bronze': str(tmp_path / 'bronze'), 'silver': str(tmp_path / 'silver')},
        'execution': {'overwrite': False, 'fail_on_qa_error': True},
        'raw_qa': {},
        'silver': {},
        'pit': {},
    }
    result = run_full_pipeline(cfg, config_path='config.yaml')
    assert result.fetch_summary['dataset_count'] == 7
    assert set(ds for ds, _ in datasets_seen) == {'klines', 'metrics', 'fundingRate', 'aggTrades', 'markPriceKlines', 'indexPriceKlines', 'premiumIndexKlines'}
    assert datasets_seen[0] == ('klines', '1h')
    assert ('metrics', None) in datasets_seen
    assert result.bronze_summary['by_dataset']['metrics']['written_count'] == 1
