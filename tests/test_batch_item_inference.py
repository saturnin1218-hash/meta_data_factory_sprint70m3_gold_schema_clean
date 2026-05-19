from pathlib import Path

from meta_data_factory.sources.binance.pipeline import build_batch_items_from_raw_root, infer_batch_item_from_zip_path


def test_infer_batch_item_from_zip_path_for_klines(tmp_path: Path):
    zip_path = tmp_path / 'vision' / 'futures_um' / 'klines' / 'BTCUSDT' / '1h' / 'daily' / '2024' / '01' / 'BTCUSDT-1h-2024-01-01.zip'
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    zip_path.write_bytes(b'')

    item = infer_batch_item_from_zip_path(zip_path)
    assert item['dataset'] == 'klines'
    assert item['symbol'] == 'BTCUSDT'
    assert item['interval'] == '1h'
    assert item['date_token'] == '2024-01-01'


def test_build_batch_items_from_raw_root_filters_dataset_symbol_interval(tmp_path: Path):
    good = tmp_path / 'vision' / 'futures_um' / 'klines' / 'BTCUSDT' / '1h' / 'daily' / '2024' / '01' / 'BTCUSDT-1h-2024-01-01.zip'
    bad = tmp_path / 'vision' / 'futures_um' / 'klines' / 'ETHUSDT' / '1h' / 'daily' / '2024' / '01' / 'ETHUSDT-1h-2024-01-01.zip'
    for path in (good, bad):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'')

    items = build_batch_items_from_raw_root(tmp_path, dataset='klines', symbol='BTCUSDT', interval='1h')
    assert len(items) == 1
    assert items[0]['symbol'] == 'BTCUSDT'


def test_infer_batch_item_from_zip_path_uses_dataset_folder_symbol_for_bookticker(tmp_path: Path):
    zip_path = tmp_path / 'vision' / 'futures_um' / 'bookTicker' / 'ETHUSDT_240329' / 'daily' / '2024' / '03' / 'ETHUSDT_240329-bookTicker-2024-03-30.zip'
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    zip_path.write_bytes(b'')

    item = infer_batch_item_from_zip_path(zip_path)
    assert item['dataset'] == 'bookTicker'
    assert item['symbol'] == 'ETHUSDT_240329'
    assert item['interval'] is None
    assert item['date_token'] == '2024-03-30'
