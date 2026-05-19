from __future__ import annotations

from pathlib import Path

from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader, DownloadItem


def test_download_items_parallel_preserves_order_and_uses_all_items(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    downloader = BinanceVisionDownloader(raw_root=raw_root)
    items = [
        DownloadItem(dataset="metrics", symbol="BTCUSDT", granularity="daily", date_token="2026-01-01"),
        DownloadItem(dataset="metrics", symbol="BTCUSDT", granularity="daily", date_token="2026-01-02"),
        DownloadItem(dataset="metrics", symbol="BTCUSDT", granularity="daily", date_token="2026-01-03"),
    ]

    called: list[str] = []

    def fake_download_item(item: DownloadItem, overwrite: bool = False) -> dict:
        called.append(item.date_token)
        return {"status": "downloaded", "date_token": item.date_token, "overwrite": overwrite}

    downloader.download_item = fake_download_item  # type: ignore[method-assign]

    results = downloader.download_items(items, overwrite=True, workers=3)

    assert [result["date_token"] for result in results] == [item.date_token for item in items]
    assert set(called) == {item.date_token for item in items}
    assert all(result["overwrite"] is True for result in results)
