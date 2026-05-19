from pathlib import Path
import zipfile

from meta_data_factory.logging_setup import setup_logging
from meta_data_factory.sources.binance.adapter import adapt_binance_dataframe
from meta_data_factory.sources.binance.parser import parse_binance_vision_zip


def _write_zip(path: Path, members: dict[str, bytes]) -> None:
    with zipfile.ZipFile(path, 'w') as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)


def test_klines_quote_asset_volume_survives_parse_and_adapt(tmp_path: Path) -> None:
    zip_path = tmp_path / 'klines.zip'
    payload = (
        b'open_time,open,high,low,close,volume,close_time,quote_asset_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n'
        b'1704067200000,42314.00,42603.20,42289.60,42503.50,9150.123,1704070799999,388145012.12345,88278,4687.976,199033806.82405,0\n'
    )
    _write_zip(zip_path, {'BTCUSDT-1h-2024-01-01.csv': payload})
    parsed = parse_binance_vision_zip(zip_path, dataset='klines', symbol='BTCUSDT', interval='1h')
    adapted = adapt_binance_dataframe(parsed.dataframe, dataset='klines', symbol='BTCUSDT', interval='1h')
    assert 'quote_asset_volume' in adapted.dataframe.columns
    assert float(adapted.dataframe['quote_asset_volume'].iloc[0]) == 388145012.12345


def test_logging_file_is_written_with_utf8_bom(tmp_path: Path) -> None:
    log_path = setup_logging(tmp_path)
    import logging
    logging.info('Étape test')
    raw = Path(log_path).read_bytes()
    assert raw.startswith(b'\xef\xbb\xbf')
