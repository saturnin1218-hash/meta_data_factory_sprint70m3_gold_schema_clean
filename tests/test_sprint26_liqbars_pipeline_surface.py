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


def _write_partition(bronze_root: Path, dataset: str, symbol: str, interval: str | None, date_token: str, df: pd.DataFrame) -> Path:
    interval_key = interval if interval is not None else "na"
    year, month = date_token.split("-")[:2]
    filename = f"{dataset}_{symbol}_{interval}_{date_token}.parquet" if interval is not None else f"{dataset}_{symbol}_{date_token}.parquet"
    path = bronze_root / dataset / symbol / interval_key / year / month / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


def test_binance_e2e_surface_for_perp_liqbars(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2024-10"

    base = pd.DataFrame({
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
    })
    _write_partition(bronze_root, "klines", "ETHUSDT", "1h", date_token, base)

    liq_perp = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z", "2024-10-01T01:00:00Z"], utc=True),
        "symbol": ["ETHUSDT", "ETHUSDT"],
        "liq_event_count_total": [7, 8],
        "liq_notional_total": [700.0, 1000.0],
        "liq_buy_count": [4, 5],
        "liq_sell_count": [3, 3],
        "liq_snapshot_loaded": [1, 1],
        "liq_bar_has_events": [1, 1],
        "liq_snapshot_available": [1, 1],
        "liq_zero_activity_flag": [0, 0],
        "liq_quality_flag": ["ok", "ok"],
        "liq_dedup_ratio": [0.0, 0.0],
    })

    def fake_run_cm_snapshot_multicontract(**kwargs):
        _write_partition(bronze_root, "PERPliquidationSnapshotBars", "ETHUSD", "1h", date_token, liq_perp)
        out_dir = Path(kwargs["out_dir"])
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "summary.json").write_text("{}", encoding="utf-8")
        (out_dir / "downloads.json").write_text("[]", encoding="utf-8")
        (out_dir / "contracts.json").write_text("[]", encoding="utf-8")
        return SimpleNamespace(
            downloaded_count=2,
            skipped_count=0,
            missing_remote_count=0,
            failed_count=0,
            raw_event_count=15,
            aggregated_row_count=2,
            summary_path=str(out_dir / "summary.json"),
            downloads_manifest_path=str(out_dir / "downloads.json"),
            contracts_path=str(out_dir / "contracts.json"),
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

    result = run_full_pipeline({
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
    })

    assert result.fetch_summary["by_dataset"]["PERPliquidationSnapshot"]["raw_event_count"] == 15
    assert result.fetch_summary["by_dataset"]["PERPliquidationSnapshot"]["aggregated_row_count"] == 2
    out = pd.read_parquet(result.silver_results[0]["result"]["output_path"])
    assert "liq_perp_event_count" in out.columns
    assert "liq_perp_notional" in out.columns
    assert "liq_perp_quality_flag" in out.columns


def test_liqbars_causal_fallback_merges_coarser_bars_into_finer_base(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    engine = __import__("meta_data_factory.normalization.silver_merge", fromlist=["SilverMergeEngine"]).SilverMergeEngine(
        bronze_root=bronze_root,
        silver_root=silver_root,
    )
    date_token = "2024-10"

    base_ts = pd.date_range("2024-10-01T00:00:00Z", periods=8, freq="15min", tz="UTC")
    base = pd.DataFrame({
        "timestamp": base_ts,
        "symbol": ["ETHUSDT"] * len(base_ts),
        "open": [100.0 + i for i in range(len(base_ts))],
        "high": [101.0 + i for i in range(len(base_ts))],
        "low": [99.0 + i for i in range(len(base_ts))],
        "close": [100.5 + i for i in range(len(base_ts))],
        "volume": [10.0] * len(base_ts),
        "quote_asset_volume": [1000.0] * len(base_ts),
        "number_of_trades": [100] * len(base_ts),
        "taker_buy_base_asset_volume": [4.0] * len(base_ts),
        "taker_buy_quote_asset_volume": [400.0] * len(base_ts),
        "close_time": base_ts + pd.Timedelta(minutes=15) - pd.Timedelta(milliseconds=1),
    })
    _write_partition(bronze_root, "klines", "ETHUSDT", "15m", date_token, base)

    liq_perp = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z", "2024-10-01T01:00:00Z"], utc=True),
        "symbol": ["ETHUSDT", "ETHUSDT"],
        "liq_event_count_total": [7, 8],
        "liq_notional_total": [700.0, 1000.0],
        "liq_buy_count": [4, 5],
        "liq_sell_count": [3, 3],
        "liq_snapshot_loaded": [1, 1],
        "liq_bar_has_events": [1, 1],
        "liq_snapshot_available": [1, 1],
        "liq_zero_activity_flag": [0, 0],
        "liq_quality_flag": ["ok", "ok"],
        "liq_dedup_ratio": [0.0, 0.0],
    })
    # Simulate a coarser hourly liqbars file being used for a 15m base.
    _write_partition(bronze_root, "PERPliquidationSnapshotBars", "ETHUSD", "15m", date_token, liq_perp)

    result = engine.merge_symbol_period(
        symbol="ETHUSDT",
        interval="15m",
        date_token=date_token,
        overwrite=False,
        fail_on_qa_error=True,
        qa_min_rows=1,
        snapshot_asset_root="ETHUSD",
    )

    out = pd.read_parquet(result.output_path)
    assert out["liq_perp_event_count"].notna().sum() > 0
    # First fully available coarser bar should become visible after the first hour closes.
    row_0100 = out.loc[out["timestamp"] == pd.Timestamp("2024-10-01T01:00:00Z")]
    assert not row_0100.empty
    assert float(row_0100["liq_perp_event_count"].iloc[0]) == 7.0


def test_liqbars_merge_ignores_snapshot_symbol_mismatch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """COIN-M ETHUSD liqbars must enrich an ETHUSDT Silver base when explicitly mapped."""
    _patch_fake_parquet(monkeypatch)
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    engine = __import__("meta_data_factory.normalization.silver_merge", fromlist=["SilverMergeEngine"]).SilverMergeEngine(
        bronze_root=bronze_root,
        silver_root=silver_root,
    )
    date_token = "2024-10"

    base_ts = pd.date_range("2024-10-01T00:00:00Z", periods=4, freq="15min", tz="UTC")
    base = pd.DataFrame({
        "timestamp": base_ts,
        "symbol": ["ETHUSDT"] * len(base_ts),
        "open": [100.0] * len(base_ts),
        "high": [101.0] * len(base_ts),
        "low": [99.0] * len(base_ts),
        "close": [100.5] * len(base_ts),
        "volume": [10.0] * len(base_ts),
        "quote_asset_volume": [1000.0] * len(base_ts),
        "number_of_trades": [100] * len(base_ts),
        "taker_buy_base_asset_volume": [4.0] * len(base_ts),
        "taker_buy_quote_asset_volume": [400.0] * len(base_ts),
        "close_time": base_ts + pd.Timedelta(minutes=15) - pd.Timedelta(milliseconds=1),
    })
    _write_partition(bronze_root, "klines", "ETHUSDT", "15m", date_token, base)

    liq_perp = pd.DataFrame({
        "timestamp": base_ts,
        "symbol": ["ETHUSD"] * len(base_ts),
        "liq_event_count_total": [1, 2, 0, 3],
        "liq_notional_total": [100.0, 200.0, 0.0, 300.0],
        "liq_buy_count": [1, 1, 0, 2],
        "liq_sell_count": [0, 1, 0, 1],
        "liq_snapshot_loaded": [1, 1, 1, 1],
        "liq_bar_has_events": [1, 1, 0, 1],
        "liq_snapshot_available": [1, 1, 1, 1],
        "liq_zero_activity_flag": [0, 0, 1, 0],
        "liq_quality_flag": ["ok", "ok", "empty", "ok"],
        "liq_dedup_ratio": [0.0, 0.0, 0.0, 0.0],
    })
    _write_partition(bronze_root, "PERPliquidationSnapshotBars", "ETHUSD", "15m", date_token, liq_perp)

    result = engine.merge_symbol_period(
        symbol="ETHUSDT",
        interval="15m",
        date_token=date_token,
        overwrite=False,
        fail_on_qa_error=True,
        qa_min_rows=1,
        snapshot_asset_root="ETHUSD",
    )
    out = pd.read_parquet(result.output_path)
    assert out["symbol"].nunique() == 1
    assert str(out["symbol"].iloc[0]) == "ETHUSDT"
    # PIT-safe publication semantics: each 15m liqbar becomes available only
    # at the next base timestamp, so the first base row has no liqbar yet and
    # the final source bar is not consumed inside this finite request window.
    assert out["liq_perp_event_count"].notna().sum() == len(out) - 1
    assert pd.isna(out.loc[0, "liq_perp_event_count"])
    assert float(out["liq_perp_event_count"].sum()) == 3.0
