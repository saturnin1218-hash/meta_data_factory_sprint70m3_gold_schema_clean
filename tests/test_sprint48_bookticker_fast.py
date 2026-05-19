from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.bookticker_streaming import BookTickerStreamingConfig, stream_bookticker_bars_from_zip
from meta_data_factory.sources.binance.pipeline import process_raw_zip_to_bronze, process_many_raw_zips_to_bronze


def _write_bookticker_zip(path: Path, base_ms: int = 1704067200000) -> None:
    rows = []
    for i in range(12):
        ts = base_ms + i * 5 * 60 * 1000
        bid = 100.0 + i * 0.1
        ask = bid + 0.5
        rows.append([i + 1, f"{bid:.1f}", "2.0", f"{ask:.1f}", "3.0", ts, ts])
    csv = "\n".join(",".join(map(str, row)) for row in rows)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(path.with_suffix(".csv").name, csv)


def test_sprint48_fast_mode_matches_standard_streaming(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-bookTicker-2024-01-01.zip"
    _write_bookticker_zip(zip_path)

    standard, standard_stats = stream_bookticker_bars_from_zip(
        zip_path,
        BookTickerStreamingConfig(interval="1h", chunk_rows=3, symbol="BTCUSDT"),
    )
    fast, fast_stats = stream_bookticker_bars_from_zip(
        zip_path,
        BookTickerStreamingConfig(interval="1h", chunk_rows=3, symbol="BTCUSDT", fast_mode=True, compute_std=True),
    )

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
    pd.testing.assert_frame_equal(standard[cols], fast[cols], check_dtype=False)
    assert standard_stats["raw_event_count"] == fast_stats["raw_event_count"] == 12
    assert fast_stats["fast_mode"] is True


def test_sprint48_fast_manifest_flags(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    zip_path = tmp_path / "BTCUSDT-bookTicker-2024-01-01.zip"
    _write_bookticker_zip(zip_path)

    result = process_raw_zip_to_bronze(
        zip_path=zip_path,
        dataset="bookTicker",
        symbol="BTCUSDT",
        date_token="2024-01-01",
        bronze_root=tmp_path / "bronze",
        overwrite=True,
        bookticker_streaming=True,
        bookticker_fast=True,
        bookticker_compute_std=False,
        bookticker_chunk_rows=4,
        bookticker_bar_interval="1h",
        parser_engine="polars",
    )
    manifest = json.loads(Path(result.bronze_manifest_path).read_text(encoding="utf-8"))
    stats = manifest["bookticker_streaming_stats"]
    assert manifest["bookticker_streaming"] is True
    assert stats["fast_mode"] is True
    assert stats["compute_std"] is False
    assert stats["raw_event_count"] == 12


def test_sprint48_batch_process_workers_for_bookticker(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    z1 = tmp_path / "BTCUSDT-bookTicker-2024-01-01.zip"
    z2 = tmp_path / "BTCUSDT-bookTicker-2024-01-02.zip"
    _write_bookticker_zip(z1, base_ms=1704067200000)
    _write_bookticker_zip(z2, base_ms=1704153600000)
    items = [
        {"zip_path": str(z1), "dataset": "bookTicker", "symbol": "BTCUSDT", "date_token": "2024-01-01"},
        {"zip_path": str(z2), "dataset": "bookTicker", "symbol": "BTCUSDT", "date_token": "2024-01-02"},
    ]
    execution = process_many_raw_zips_to_bronze(
        items,
        bronze_root=tmp_path / "bronze",
        overwrite=True,
        workers=2,
        bookticker_streaming=True,
        bookticker_fast=True,
        bookticker_compute_std=False,
        bookticker_bar_interval="1h",
    )
    assert execution.status == "ok"
    assert execution.success_count == 2
