from meta_data_factory.cli import build_parser
from meta_data_factory.sources.binance.fetcher import DATASET_CONFIG, DownloadItem


def test_e2e_defaults_include_bookticker_and_spotklines():
    parser = build_parser()
    args = parser.parse_args([
        "binance-e2e",
        "--symbol", "ETHUSDT",
        "--interval", "1h",
        "--start", "2025-01-01",
        "--end", "2025-01-02",
    ])
    assert "bookTicker" in args.datasets
    assert "spotKlines" in args.datasets


def test_download_item_uses_spot_base_for_spotklines():
    item = DownloadItem(dataset="spotKlines", symbol="ETHUSDT", granularity="daily", date_token="2025-01-01", interval="1h")
    assert "/data/spot/" in item.url()
    assert str(item.relative_output_path()).startswith("vision/spot/spotKlines/ETHUSDT/1h/daily/2025/01/")


def test_dataset_config_contains_new_sources():
    assert DATASET_CONFIG["bookTicker"]["storage_market"] == "futures_um"
    assert DATASET_CONFIG["spotKlines"]["storage_market"] == "spot"
