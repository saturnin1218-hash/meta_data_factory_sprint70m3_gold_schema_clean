from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from meta_data_factory.sources.binance.parser import BinanceVisionParseError, parse_binance_vision_zip


def _write_zip(path: Path, members: dict[str, bytes]) -> None:
    with zipfile.ZipFile(path, "w") as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)


def test_parser_rejects_multiple_csv_members(tmp_path: Path) -> None:
    zip_path = tmp_path / "bad.zip"
    _write_zip(zip_path, {
        "BTCUSDT-1h-2026-01-01.csv": b"1,2,3\n",
        "other.csv": b"1,2,3\n",
    })
    with pytest.raises(BinanceVisionParseError):
        parse_binance_vision_zip(zip_path, dataset="klines", symbol="BTCUSDT", interval="1h")


def test_parser_reads_valid_metrics_headered_csv(tmp_path: Path) -> None:
    zip_path = tmp_path / "metrics.zip"
    payload = b"symbol,create_time,sum_open_interest\nBTCUSDT,2026-01-01T00:00:00Z,1\n"
    _write_zip(zip_path, {"BTCUSDT-metrics-2026-01-01.csv": payload})
    parsed = parse_binance_vision_zip(zip_path, dataset="metrics", symbol="BTCUSDT")
    assert parsed.row_count == 1
    assert parsed.dataframe["symbol"].iloc[0] == "BTCUSDT"


def test_parser_reads_valid_klines_headered_csv(tmp_path: Path) -> None:
    zip_path = tmp_path / "klines_headered.zip"
    payload = (
        b"open_time,open,high,low,close,volume,close_time,quote_asset_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"
        b"1704067200000,42314.00,42603.20,42289.60,42503.50,9150.123,1704070799999,388145012.12345,88278,4687.976,199033806.82405,0\n"
    )
    _write_zip(zip_path, {"BTCUSDT-1h-2024-01-01.csv": payload})
    parsed = parse_binance_vision_zip(zip_path, dataset="klines", symbol="BTCUSDT", interval="1h")
    assert parsed.row_count == 1
    assert "open_time" in parsed.dataframe.columns
    assert "number_of_trades" in parsed.dataframe.columns
    assert str(parsed.dataframe["open_time"].dtype).startswith("datetime64[ns, UTC]")


def test_parser_reads_valid_klines_headerless_csv(tmp_path: Path) -> None:
    zip_path = tmp_path / "klines_headerless.zip"
    payload = b"1704067200000,42314.00,42603.20,42289.60,42503.50,9150.123,1704070799999,388145012.12345,88278,4687.976,199033806.82405,0\n"
    _write_zip(zip_path, {"BTCUSDT-1h-2024-01-01.csv": payload})
    parsed = parse_binance_vision_zip(zip_path, dataset="klines", symbol="BTCUSDT", interval="1h")
    assert parsed.row_count == 1
    assert list(parsed.dataframe.columns[:6]) == ["open_time", "open", "high", "low", "close", "volume"]
