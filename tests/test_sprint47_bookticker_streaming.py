from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.bookticker_bars import BookTickerBarsConfig, build_bookticker_bars
from meta_data_factory.normalization.bookticker_streaming import BookTickerStreamingConfig, stream_bookticker_bars_from_zip
from meta_data_factory.sources.binance.pipeline import process_raw_zip_to_bronze


def _write_bookticker_zip(path: Path) -> None:
    rows = [
        [1, "100.0", "2.0", "100.5", "3.0", 1704067200000, 1704067200000],
        [2, "100.1", "2.5", "100.6", "2.5", 1704067500000, 1704067500000],
        [3, "101.0", "1.0", "101.8", "4.0", 1704070800000, 1704070800000],
    ]
    csv = "\n".join(",".join(map(str, row)) for row in rows)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(path.with_suffix(".csv").name, csv)


def test_sprint47_streaming_bookticker_matches_core_bar_features(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-bookTicker-2024-01-01.zip"
    _write_bookticker_zip(zip_path)

    streaming, stats = stream_bookticker_bars_from_zip(
        zip_path,
        BookTickerStreamingConfig(interval="1h", chunk_rows=1, symbol="BTCUSDT"),
    )

    raw = pd.DataFrame(
        {
            "timestamp": pd.to_datetime([1704067200000, 1704067500000, 1704070800000], unit="ms", utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
            "best_bid_price": [100.0, 100.1, 101.0],
            "best_bid_qty": [2.0, 2.5, 1.0],
            "best_ask_price": [100.5, 100.6, 101.8],
            "best_ask_qty": [3.0, 2.5, 4.0],
        }
    )
    expected = build_bookticker_bars(raw, BookTickerBarsConfig(interval="1h"))

    cols = [
        "timestamp",
        "symbol",
        "book_last_bid_price",
        "book_last_ask_price",
        "book_spread_mean",
        "book_update_count",
        "book_first_event_time",
        "book_last_event_time",
    ]
    pd.testing.assert_frame_equal(
        streaming[cols].reset_index(drop=True),
        expected[cols].reset_index(drop=True),
        check_dtype=False,
    )
    assert stats["streaming"] is True
    assert stats["chunk_count"] == 3
    assert stats["raw_event_count"] == 3
    assert stats["bar_count"] == 2


def test_sprint47_raw_to_bronze_bookticker_streaming_manifest(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    zip_path = tmp_path / "BTCUSDT-bookTicker-2024-01-01.zip"
    _write_bookticker_zip(zip_path)
    bronze_root = tmp_path / "bronze"

    result = process_raw_zip_to_bronze(
        zip_path=zip_path,
        dataset="bookTicker",
        symbol="BTCUSDT",
        date_token="2024-01-01",
        interval=None,
        bronze_root=bronze_root,
        overwrite=True,
        bookticker_streaming=True,
        bookticker_chunk_rows=1,
        bookticker_bar_interval="1h",
    )

    assert result.parsed_row_count == 3
    assert result.adapted_row_count == 2
    assert result.bronze_manifest_path is not None
    manifest = json.loads(Path(result.bronze_manifest_path).read_text(encoding="utf-8"))
    assert manifest["bookticker_streaming"] is True
    assert manifest["bookticker_streaming_stats"]["raw_event_count"] == 3
    assert "book_update_count" in manifest["columns"]
