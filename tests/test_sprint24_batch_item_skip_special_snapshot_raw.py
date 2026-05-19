from pathlib import Path

from meta_data_factory.sources.binance.pipeline import build_batch_items_from_raw_root


def test_build_batch_items_skips_special_snapshot_raw_paths(tmp_path: Path) -> None:
    # Standard Vision raw path that should still be discovered.
    good = tmp_path / 'vision' / 'futures_um' / 'klines' / 'ETHUSDT' / '1h' / 'daily' / '2024' / '10'
    good.mkdir(parents=True, exist_ok=True)
    (good / 'ETHUSDT-1h-2024-10-01.zip').write_bytes(b'zip')

    # Snapshot raw path produced by the special COIN-M stage. It should not break
    # the generic raw->bronze discovery for standard datasets.
    special = tmp_path / 'binance' / 'futures' / 'cm' / 'liquidationSnapshot' / 'ETHUSD_PERP' / 'daily'
    special.mkdir(parents=True, exist_ok=True)
    (special / 'ETHUSD_PERP_liquidationSnapshot_2024-10-01.zip').write_bytes(b'zip')

    items = build_batch_items_from_raw_root(tmp_path, dataset='klines', symbol='ETHUSDT', interval='1h')

    assert len(items) == 1
    assert items[0]['dataset'] == 'klines'
    assert items[0]['symbol'] == 'ETHUSDT'
    assert items[0]['date_token'] == '2024-10-01'
