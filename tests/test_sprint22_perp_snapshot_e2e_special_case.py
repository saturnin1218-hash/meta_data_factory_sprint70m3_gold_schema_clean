from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from meta_data_factory.pipeline_full import run_full_pipeline


def _patch_fake_parquet(monkeypatch: pytest.MonkeyPatch) -> None:
    original_read_pickle = pd.read_pickle

    def fake_to_parquet(self: pd.DataFrame, path, index: bool = False, **kwargs) -> None:
        frame = self.reset_index(drop=True) if not index else self
        frame.to_pickle(path)

    def fake_read_parquet(path, columns=None, **kwargs):
        frame = original_read_pickle(path)
        if columns is not None:
            available = [c for c in columns if c in frame.columns]
            if available:
                return frame.loc[:, available].copy()
        return frame.copy()

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet, raising=True)
    monkeypatch.setattr(pd, "read_parquet", fake_read_parquet, raising=True)


def _write_partition(
    bronze_root: Path,
    dataset: str,
    symbol: str,
    interval: str | None,
    date_token: str,
    df: pd.DataFrame,
) -> Path:
    interval_key = interval if interval is not None else "na"
    year, month = date_token.split("-")[:2]
    filename = f"{dataset}_{symbol}_{interval}_{date_token}.parquet" if interval is not None else f"{dataset}_{symbol}_{date_token}.parquet"
    path = bronze_root / dataset / symbol / interval_key / year / month / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


def test_full_pipeline_uses_special_perp_snapshot_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2024-10"

    # base UM klines for ETHUSDT
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z", "2024-10-01T01:00:00Z"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "open": [100.0, 101.0],
            "high": [101.0, 102.0],
            "low": [99.0, 100.0],
            "close": [100.5, 101.5],
            "volume": [10.0, 11.0],
            "quote_asset_volume": [1000.0, 1100.0],
            "number_of_trades": [100, 110],
            "taker_buy_base_asset_volume": [4.0, 5.0],
            "taker_buy_quote_asset_volume": [400.0, 500.0],
            "close_time": pd.to_datetime(["2024-10-01T00:59:59Z", "2024-10-01T01:59:59Z"], utc=True),
        }
    )
    _write_partition(bronze_root, "klines", "ETHUSDT", "1h", date_token, base)

    liq_perp = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z", "2024-10-01T01:00:00Z"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "liq_event_count_total": [7, 8],
            "liq_notional_total": [700.0, 1000.0],
            "liq_buy_count": [4, 5],
            "liq_sell_count": [3, 3],
            "liq_snapshot_available": [1, 1],
        }
    )

    def fake_run_cm_snapshot_multicontract(**kwargs):
        _write_partition(bronze_root, "PERPliquidationSnapshotBars", "ETHUSD", "1h", date_token, liq_perp)
        out_dir = Path(kwargs["out_dir"])
        out_dir.mkdir(parents=True, exist_ok=True)
        summary_path = out_dir / "summary.json"
        summary_path.write_text("{}", encoding="utf-8")
        manifest_path = out_dir / "downloads.json"
        manifest_path.write_text("[]", encoding="utf-8")
        contracts_path = out_dir / "contracts.json"
        contracts_path.write_text("[]", encoding="utf-8")
        return SimpleNamespace(
            downloaded_count=2,
            skipped_count=0,
            missing_remote_count=0,
            failed_count=0,
            raw_event_count=15,
            aggregated_row_count=2,
            summary_path=str(summary_path),
            downloads_manifest_path=str(manifest_path),
            contracts_path=str(contracts_path),
            aggregated_output_path=str(bronze_root / "PERPliquidationSnapshotBars" / "ETHUSD" / "1h" / "2024" / "10" / "PERPliquidationSnapshotBars_ETHUSD_1h_2024-10.parquet"),
        )

    monkeypatch.setattr("meta_data_factory.pipeline_full.run_cm_snapshot_multicontract", fake_run_cm_snapshot_multicontract)

    def fake_download_items(self, items, *, overwrite=False, workers=1):
        return [{
            "status": "skipped_exists",
            "dataset": item.dataset,
            "symbol": item.symbol,
            "interval": item.interval,
            "granularity": item.granularity,
            "date_token": item.date_token,
            "url": item.url(),
            "path": str(raw_root / item.relative_output_path()),
        } for item in items]

    monkeypatch.setattr("meta_data_factory.sources.binance.fetcher.BinanceVisionDownloader.download_items", fake_download_items)

    result = run_full_pipeline(
        {
            "data": {
                "dataset": "klines",
                "datasets": ["klines", "PERPliquidationSnapshot"],
                "symbol": "ETHUSDT",
                "interval": "1h",
                "start": "2024-10-01",
                "end": "2024-10-02",
            },
            "paths": {
                "raw": str(raw_root),
                "bronze": str(bronze_root),
                "silver": str(silver_root),
            },
            "execution": {
                "overwrite": False,
                "fail_on_qa_error": True,
                "fetch_workers": 1,
                "bronze_workers": 1,
                "parser_engine": "polars",
            },
            "silver": {
                "snapshot_asset_root": "ETHUSD",
                "qa_min_rows": 1,
            },
        }
    )

    assert result.fetch_summary["by_dataset"]["PERPliquidationSnapshot"]["downloaded"] == 2
    assert result.bronze_summary["by_dataset"]["PERPliquidationSnapshot"]["written_count"] == 1
    assert result.silver_results[0]["status"] == "ok"
