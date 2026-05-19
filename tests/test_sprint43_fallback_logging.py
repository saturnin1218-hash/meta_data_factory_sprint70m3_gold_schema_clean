from __future__ import annotations

import logging
import zipfile
from pathlib import Path

import pandas as pd


def test_bookticker_bars_logs_polars_fallback(monkeypatch, caplog) -> None:
    import meta_data_factory.normalization.bookticker_bars as bt
    from meta_data_factory.normalization.bookticker_bars import BookTickerBarsConfig, build_bookticker_bars

    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:01:00Z", "2025-01-01T00:02:00Z"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "best_bid_price": [100.0, 100.1],
            "best_bid_qty": [1.0, 1.1],
            "best_ask_price": [100.2, 100.3],
            "best_ask_qty": [1.2, 1.3],
        }
    )

    monkeypatch.setattr(bt, "pl", object())

    def boom(*args, **kwargs):
        raise RuntimeError("polars aggregation failed")

    monkeypatch.setattr(bt, "_build_bookticker_bars_polars", boom)
    caplog.set_level(logging.WARNING)

    out = build_bookticker_bars(df, BookTickerBarsConfig(interval="1h"))

    assert len(out) == 1
    assert "Fallback bookTickerBars Polars->Pandas activé" in caplog.text
    assert "polars aggregation failed" in caplog.text


def test_silver_projection_fallback_logs(monkeypatch, caplog, tmp_path: Path) -> None:
    from meta_data_factory.normalization import silver_merge
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    path = tmp_path / "partition.parquet"
    calls: list[tuple[Path, list[str] | None]] = []

    def fake_read_parquet(p, columns=None):
        calls.append((Path(p), columns))
        if columns is not None:
            raise KeyError("missing optional column")
        return pd.DataFrame({"timestamp": pd.to_datetime(["2025-01-01T00:00:00Z"], utc=True)})

    monkeypatch.setattr(silver_merge.pd, "read_parquet", fake_read_parquet)
    caplog.set_level(logging.WARNING)

    engine = SilverMergeEngine(parquet_engine="pandas", aggtrades_engine="pandas")
    out = engine._read_partition_with_projection(path, ["timestamp", "optional_missing"])

    assert len(out) == 1
    assert calls == [(path, ["timestamp", "optional_missing"]), (path, None)]
    assert "Fallback lecture parquet projection->full activé" in caplog.text
    assert "optional_missing" in caplog.text


def test_binance_parser_logs_polars_to_pandas_fallback(monkeypatch, caplog, tmp_path: Path) -> None:
    import meta_data_factory.sources.binance.parser as parser

    zip_path = tmp_path / "ETHUSDT-1h-2025-01-01.zip"
    csv_name = "ETHUSDT-1h-2025-01-01.csv"
    row = "1735689600000,100,101,99,100.5,10,1735693199999,1005,42,5,502.5,0\n"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(csv_name, row)

    monkeypatch.setattr(parser, "pl", object())

    def boom(*args, **kwargs):
        raise RuntimeError("polars csv failed")

    monkeypatch.setattr(parser, "_polars_read_csv", boom)
    monkeypatch.setattr(parser, "_polars_dtype_overrides", lambda dtype_map: {})
    caplog.set_level(logging.WARNING)

    parsed = parser.parse_binance_vision_zip(
        zip_path=zip_path,
        dataset="klines",
        symbol="ETHUSDT",
        interval="1h",
        parser_engine="polars",
    )

    assert len(parsed.dataframe) == 1
    assert "Fallback parser Polars->Pandas activé" in caplog.text
    assert "polars csv failed" in caplog.text
