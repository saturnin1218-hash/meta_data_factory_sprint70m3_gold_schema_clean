from __future__ import annotations

import zipfile
from pathlib import Path

import pytest


def test_bookticker_polars_raw_to_bronze_path(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    from meta_data_factory.sources.binance.pipeline import process_raw_zip_to_bronze

    zip_path = tmp_path / "BTCUSDT-bookTicker-2024-02-01.zip"
    csv_name = "BTCUSDT-bookTicker-2024-02-01.csv"
    rows = [
        "1,42000.0,1.2,42000.5,1.4,1706745600000,1706745600000",
        "2,42001.0,1.1,42001.5,1.5,1706745601000,1706745601000",
        "3,42002.0,1.0,42002.5,1.6,1706745602000,1706745602000",
    ]
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(csv_name, "\n".join(rows) + "\n")

    result = process_raw_zip_to_bronze(
        zip_path=zip_path,
        dataset="bookTicker",
        symbol="BTCUSDT",
        date_token="2024-02-01",
        interval=None,
        bronze_root=tmp_path / "bronze",
        overwrite=True,
        parser_engine="polars",
    )

    assert result.qa_passed is True
    assert result.parsed_row_count == 3
    assert result.adapted_row_count == 3
    assert result.bronze_output_path is not None

    out = pl.read_parquet(result.bronze_output_path)
    assert out.columns == [
        "timestamp",
        "symbol",
        "update_id",
        "best_bid_price",
        "best_bid_qty",
        "best_ask_price",
        "best_ask_qty",
        "mid_price",
        "spread",
        "imbalance",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ]
    assert out.select(pl.col("spread").min()).item() == 0.5


def test_bookticker_auto_engine_resolves_to_polars_when_available(monkeypatch) -> None:
    import meta_data_factory.pipeline_full as pf

    pytest.importorskip("polars")
    assert pf._bronze_parser_engine_for_dataset("bookTicker", "auto") == "polars"
