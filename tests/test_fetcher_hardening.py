from __future__ import annotations

import json
import zipfile
from pathlib import Path

from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader, DownloadItem


def test_existing_invalid_zip_is_not_silently_skipped(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    downloader = BinanceVisionDownloader(raw_root=raw_root)
    item = DownloadItem(dataset="metrics", symbol="BTCUSDT", granularity="daily", date_token="2026-01-01")
    target = raw_root / item.relative_output_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(b"not a zip")

    result = downloader.download_item(item, overwrite=False)

    assert result["status"] == "error_existing_invalid"
    assert result["zip_valid"] is False
    manifest_lines = downloader.manifest_path.read_text(encoding="utf-8").strip().splitlines()
    assert json.loads(manifest_lines[-1])["status"] == "error_existing_invalid"


def test_valid_existing_zip_is_skipped(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    downloader = BinanceVisionDownloader(raw_root=raw_root)
    item = DownloadItem(dataset="metrics", symbol="BTCUSDT", granularity="daily", date_token="2026-01-01")
    target = raw_root / item.relative_output_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(target, "w") as zf:
        zf.writestr("BTCUSDT-metrics-2026-01-01.csv", "symbol,time\nBTCUSDT,1\n")

    result = downloader.download_item(item, overwrite=False)

    assert result["status"] == "skipped_exists"
    assert result["zip_valid"] is True
    assert result["csv_count"] == 1


def test_sprint49_2_reuse_raw_fast_skip_does_not_rehash_or_open_existing_zip(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    downloader = BinanceVisionDownloader(raw_root=raw_root)
    item = DownloadItem(dataset="bookTicker", symbol="BTCUSDT", granularity="daily", date_token="2024-01-01")
    target = raw_root / item.relative_output_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    # Deliberately not a valid zip: the fast reuse path is a metadata-only cache hit.
    # Normal mode still validates, covered by test_existing_invalid_zip_is_not_silently_skipped.
    target.write_bytes(b"already-fetched-by-previous-run")

    result = downloader.download_item(item, overwrite=False, skip_existing_validation=True)

    assert result["status"] == "skipped_exists"
    assert result["reuse_raw_fast_skip"] is True
    assert result["sha256"] is None
    assert result["zip_valid"] is None
    assert result["csv_count"] is None


def test_sprint49_2_reuse_raw_fast_skip_works_in_batch(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    downloader = BinanceVisionDownloader(raw_root=raw_root)
    items = [
        DownloadItem(dataset="klines", symbol="BTCUSDT", interval="1h", granularity="daily", date_token="2024-01-01"),
        DownloadItem(dataset="bookTicker", symbol="BTCUSDT", granularity="daily", date_token="2024-01-01"),
    ]
    for item in items:
        target = raw_root / item.relative_output_path()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"cached")

    results = downloader.download_items(items, overwrite=False, workers=1, skip_existing_validation=True)

    assert [r["status"] for r in results] == ["skipped_exists", "skipped_exists"]
    assert all(r["reuse_raw_fast_skip"] is True for r in results)
