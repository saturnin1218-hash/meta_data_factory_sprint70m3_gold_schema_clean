from __future__ import annotations

import zipfile
from pathlib import Path

from meta_data_factory.sources.binance.parser import parse_binance_vision_zip


def _write_zip(path: Path, member_name: str, payload: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, 'w', compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, payload)
    return path


def test_parser_reads_klines_with_bom_and_alias_headers(tmp_path: Path) -> None:
    payload = (
        "\ufeffOpen Time,Open,High,Low,Close,Volume,Close Time,Quote Volume,Trades,Taker Buy Base Volume,Taker Buy Quote Vol,Ignore\n"
        "1704067200000,42314.00,42603.20,42289.60,42503.50,9150.123,1704070799999,388145012.12345,88278,4687.976,199033806.82405,0\n"
    ).encode('utf-8')
    zip_path = _write_zip(tmp_path / 'klines_alias.zip', 'BTCUSDT-1h-2024-01-01.csv', payload)
    parsed = parse_binance_vision_zip(zip_path, dataset='klines', symbol='BTCUSDT', interval='1h')
    assert parsed.row_count == 1
    assert list(parsed.dataframe.columns[:12]) == [
        'open_time', 'open', 'high', 'low', 'close', 'volume',
        'close_time', 'quote_asset_volume', 'number_of_trades',
        'taker_buy_base_asset_volume', 'taker_buy_quote_asset_volume', 'ignore'
    ]


def test_parser_reads_aggtrades_with_short_alias_headers(tmp_path: Path) -> None:
    payload = (
        b"a,p,q,f,l,T,m\n"
        b"1,42000.5,0.12,10,10,1704067200000,true\n"
    )
    zip_path = _write_zip(tmp_path / 'agg_alias.zip', 'BTCUSDT-aggTrades-2024-01-01.csv', payload)
    parsed = parse_binance_vision_zip(zip_path, dataset='aggTrades', symbol='BTCUSDT')
    assert parsed.row_count == 1
    assert list(parsed.dataframe.columns[:7]) == [
        'agg_trade_id', 'price', 'quantity', 'first_trade_id',
        'last_trade_id', 'transact_time', 'is_buyer_maker'
    ]
    assert str(parsed.dataframe['transact_time'].dtype).startswith('datetime64[ns, UTC]')


def test_parser_reads_fundingrate_with_alias_headers(tmp_path: Path) -> None:
    payload = (
        b"calc time,last funding rate,mark price\n"
        b"1704067200000,0.0001,42000\n"
    )
    zip_path = _write_zip(tmp_path / 'funding_alias.zip', 'BTCUSDT-fundingRate-2024-01.csv', payload)
    parsed = parse_binance_vision_zip(zip_path, dataset='fundingRate', symbol='BTCUSDT')
    assert parsed.row_count == 1
    assert 'calc_time' in parsed.dataframe.columns
    assert 'lastFundingRate' in parsed.dataframe.columns
    assert 'markPrice' in parsed.dataframe.columns


def test_parser_reads_metrics_with_header_variants(tmp_path: Path) -> None:
    payload = (
        b"Symbol,Create Time,Sum Open Interest\n"
        b"BTCUSDT,2026-01-01T00:00:00Z,12.5\n"
    )
    zip_path = _write_zip(tmp_path / 'metrics_alias.zip', 'BTCUSDT-metrics-2026-01-01.csv', payload)
    parsed = parse_binance_vision_zip(zip_path, dataset='metrics', symbol='BTCUSDT')
    assert parsed.row_count == 1
    assert 'create_time' in parsed.dataframe.columns
    assert 'sum_open_interest' in parsed.dataframe.columns



def test_parser_accepts_auxiliary_klines_members_without_dataset_token(tmp_path: Path) -> None:
    payload = (
        b"open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"
        b"1704067200000,2283.75151515,2299,2282.98000000,2297.42000000,0,1704070799999,0,3600,0,0,0\n"
    )
    for dataset in ["markPriceKlines", "indexPriceKlines", "premiumIndexKlines"]:
        zip_path = _write_zip(tmp_path / f"{dataset}.zip", "ETHUSDT-1h-2024-01-01.csv", payload)
        parsed = parse_binance_vision_zip(zip_path, dataset=dataset, symbol="ETHUSDT", interval="1h")
        assert parsed.row_count == 1
        assert list(parsed.dataframe.columns[:6]) == [
            "open_time", "open", "high", "low", "close", "volume"
        ]


def test_parse_bookticker_pandas_headered(tmp_path: Path):
    from zipfile import ZipFile
    from meta_data_factory.sources.binance.parser import parse_binance_vision_zip

    zip_path = tmp_path / "ETHUSDT-bookTicker-2024-03-30.zip"
    csv_name = "ETHUSDT-bookTicker-2024-03-30.csv"
    content = (
        "update_id,best_bid_price,best_bid_qty,best_ask_price,best_ask_qty,transaction_time,event_time\n"
        "1,3500.1,10,3500.2,12,1711756800000,1711756800001\n"
    )
    with ZipFile(zip_path, "w") as zf:
        zf.writestr(csv_name, content)

    parsed = parse_binance_vision_zip(zip_path=zip_path, dataset="bookTicker", symbol="ETHUSDT", interval=None, parser_engine="pandas")
    assert parsed.row_count == 1
    assert list(parsed.dataframe.columns)[:7] == [
        "update_id", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty", "transaction_time", "event_time"
    ]
