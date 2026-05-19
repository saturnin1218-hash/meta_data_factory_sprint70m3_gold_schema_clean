from pathlib import Path


def test_sprint46_fetch_windows_safe_worker_cap(tmp_path: Path) -> None:
    from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader
    downloader = BinanceVisionDownloader(raw_root=tmp_path, timeout=1, max_retries=1)
    assert downloader._effective_worker_count(4, 10, platform_name="win32") == 2


def test_sprint46_fetch_unsafe_worker_optout(monkeypatch, tmp_path: Path) -> None:
    from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader
    monkeypatch.setenv("MDF_ALLOW_UNSAFE_FETCH_WORKERS", "1")
    downloader = BinanceVisionDownloader(raw_root=tmp_path, timeout=1, max_retries=1)
    assert downloader._effective_worker_count(4, 10, platform_name="win32") == 4


def test_sprint46_error_record_contains_context(tmp_path: Path) -> None:
    from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader, DownloadItem
    downloader = BinanceVisionDownloader(raw_root=tmp_path)
    item = DownloadItem(dataset="aggTrades", symbol="BTCUSDT", granularity="daily", date_token="2024-01-01")
    rec = downloader._error_record(item, "boom", worker_index=3, attempt=2)
    assert rec["status"] == "error"
    assert rec["dataset"] == "aggTrades"
    assert rec["worker_index"] == 3
    assert rec["attempt"] == 2
