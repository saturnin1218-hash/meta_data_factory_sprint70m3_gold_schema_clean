from pathlib import Path
import json
import pandas as pd
import pytest

from meta_data_factory.sources.binance.cm_snapshot_multicontract import deduplicate_snapshot_events, _materialize_snapshot_bars_to_bronze
from meta_data_factory.sources.binance.raw_qa import run_binance_raw_qa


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


def test_deduplicate_snapshot_events_reports_removed_rows() -> None:
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z", "2024-10-01T00:00:00Z"], utc=True),
        "side": ["BUY", "BUY"],
        "event_price": [100.0, 100.0],
        "effective_qty": [2.0, 2.0],
        "_contract_symbol": ["ETHUSD_PERP", "ETHUSD_PERP"],
        "_contract_is_perp": [True, True],
        "event_notional": [200.0, 200.0],
    })
    out, stats = deduplicate_snapshot_events(df)
    assert len(out) == 1
    assert stats["duplicate_rows_removed"] == 1


def test_materialize_snapshot_bars_writes_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    bars = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z"], utc=True),
        "liq_event_count_total": [1],
        "liq_event_count_perp": [1],
        "liq_event_count_delivery": [0],
        "liq_notional_total": [100.0],
        "liq_notional_perp": [100.0],
        "liq_notional_delivery": [0.0],
        "liq_buy_count": [1],
        "liq_sell_count": [0],
        "liq_distinct_contracts": [1],
        "liq_perp_notional_ratio": [1.0],
        "liq_perp_event_ratio": [1.0],
        "liq_snapshot_loaded": [1],
        "liq_bar_has_events": [1],
        "liq_zero_activity_flag": [0],
        "liq_raw_event_count_before_dedup": [1],
        "liq_raw_event_count_after_dedup": [1],
        "liq_duplicate_rows_removed": [0],
        "liq_dedup_ratio": [0.0],
        "liq_quality_flag": ["ok"],
        "liq_snapshot_available": [1],
    })
    written = _materialize_snapshot_bars_to_bronze(bars, dataset="PERPliquidationSnapshot", asset_root="ETHUSD", bar_size="1h", bronze_root=tmp_path)
    parquet_path = Path(written[0])
    manifest_path = parquet_path.with_suffix(".manifest.json")
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["dataset"] == "PERPliquidationSnapshotBars"
    assert manifest["row_count"] == 1


def test_raw_qa_supports_perp_snapshot_bars() -> None:
    bars = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-10-01T00:00:00Z"], utc=True),
        "liq_event_count_total": [0],
        "liq_notional_total": [0.0],
        "liq_snapshot_loaded": [1],
        "liq_bar_has_events": [0],
        "liq_quality_flag": ["empty"],
        "liq_buy_count": [0],
        "liq_sell_count": [0],
        "liq_zero_activity_flag": [1],
        "liq_dedup_ratio": [0.0],
        "liq_snapshot_available": [1],
    })
    qa = run_binance_raw_qa(bars, dataset="PERPliquidationSnapshotBars")
    assert qa.passed is True
