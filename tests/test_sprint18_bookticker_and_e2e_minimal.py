from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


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


def test_bookticker_is_aggregated_and_merged_into_silver(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2025-01-01"

    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open": [100.0, 101.0],
            "high": [101.0, 102.0],
            "low": [99.0, 100.0],
            "close": [100.5, 101.5],
            "volume": [10.0, 11.0],
        }
    )
    book = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                [
                    "2025-01-01T00:10:00Z",
                    "2025-01-01T00:50:00Z",
                    "2025-01-01T01:05:00Z",
                    "2025-01-01T01:55:00Z",
                ],
                utc=True,
            ),
            "symbol": ["BTCUSDT"] * 4,
            "best_bid_price": [100.0, 100.4, 101.0, 101.4],
            "best_bid_qty": [5.0, 6.0, 7.0, 8.0],
            "best_ask_price": [100.2, 100.6, 101.2, 101.8],
            "best_ask_qty": [4.0, 5.0, 6.0, 7.0],
            "mid_price": [100.1, 100.5, 101.1, 101.6],
            "spread": [0.2, 0.2, 0.2, 0.4],
            "imbalance": [0.111111, 0.090909, 0.076923, 0.066667],
        }
    )

    _write_partition(bronze_root, "klines", "BTCUSDT", "1h", date_token, base)
    _write_partition(bronze_root, "bookTicker", "BTCUSDT", None, date_token, book)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=silver_root)
    result = engine.merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token=date_token,
        qa_min_rows=2,
        fail_on_qa_error=True,
    )

    out = pd.read_parquet(result.output_path)
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))

    assert int(out.loc[0, "book_update_count"]) == 2
    assert int(out.loc[1, "book_update_count"]) == 2
    assert float(out.loc[0, "book_best_bid_price"]) == 100.4
    assert float(out.loc[1, "book_best_ask_price"]) == 101.8
    assert abs(float(out.loc[0, "book_mid_price_mean"]) - 100.3) < 1e-9
    assert abs(float(out.loc[1, "book_spread_mean"]) - 0.3) < 1e-9
    assert manifest["source_presence"]["bookTicker_loaded"] is True
    assert manifest["source_presence"]["bookTicker_merged"] is True


def test_minimal_e2e_merge_with_spot_metrics_funding_and_liquidation_bars(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_fake_parquet(monkeypatch)
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2025-01-01"

    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open": [100.0, 101.0],
            "high": [101.0, 102.0],
            "low": [99.0, 100.0],
            "close": [100.5, 101.5],
            "volume": [10.0, 11.0],
            "quote_asset_volume": [1000.0, 1100.0],
            "number_of_trades": [100, 110],
            "taker_buy_base_asset_volume": [4.0, 5.0],
            "taker_buy_quote_asset_volume": [400.0, 500.0],
            "close_time": pd.to_datetime(["2025-01-01T00:59:59Z", "2025-01-01T01:59:59Z"], utc=True),
        }
    )
    spot = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open": [99.8, 100.8],
            "high": [100.8, 101.8],
            "low": [99.5, 100.5],
            "close": [100.1, 101.1],
            "volume": [9.0, 9.5],
            "quote_asset_volume": [900.0, 950.0],
            "number_of_trades": [90, 95],
            "taker_buy_base_asset_volume": [3.5, 4.0],
            "taker_buy_quote_asset_volume": [350.0, 400.0],
            "close_time": pd.to_datetime(["2025-01-01T00:59:59Z", "2025-01-01T01:59:59Z"], utc=True),
        }
    )
    metrics = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T00:55:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open_interest": [1000.0, 1100.0],
            "open_interest_value": [50000.0, 56000.0],
            "toptrader_account_long_short_ratio": [1.1, 1.2],
            "toptrader_position_long_short_ratio": [1.05, 1.15],
            "global_account_long_short_ratio": [0.95, 0.96],
            "taker_long_short_vol_ratio": [1.02, 1.03],
        }
    )
    funding = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T00:30:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "funding_rate": [0.0001, 0.0002],
            "mark_price": [100.2, 101.2],
        }
    )
    liq_all = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "liq_event_count_total": [10, 12],
            "liq_event_count_perp": [7, 8],
            "liq_event_count_delivery": [3, 4],
            "liq_notional_total": [1000.0, 1500.0],
            "liq_notional_perp": [700.0, 1000.0],
            "liq_notional_delivery": [300.0, 500.0],
            "liq_buy_count": [6, 7],
            "liq_sell_count": [4, 5],
            "liq_distinct_contracts": [2, 2],
            "liq_perp_notional_ratio": [0.7, 2/3],
            "liq_perp_event_ratio": [0.7, 2/3],
            "liq_snapshot_available": [1, 1],
        }
    )
    liq_perp = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "liq_event_count_total": [7, 8],
            "liq_notional_total": [700.0, 1000.0],
            "liq_buy_count": [4, 5],
            "liq_sell_count": [3, 3],
            "liq_snapshot_available": [1, 1],
        }
    )

    _write_partition(bronze_root, "klines", "BTCUSDT", "1h", date_token, base)
    _write_partition(bronze_root, "spotKlines", "BTCUSDT", "1h", date_token, spot)
    _write_partition(bronze_root, "metrics", "BTCUSDT", None, date_token, metrics)
    _write_partition(bronze_root, "fundingRate", "BTCUSDT", None, date_token, funding)
    _write_partition(bronze_root, "liquidationSnapshotBars", "BTCUSD", "1h", date_token, liq_all)
    _write_partition(bronze_root, "PERPliquidationSnapshotBars", "BTCUSD", "1h", date_token, liq_perp)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=silver_root)
    result = engine.merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token=date_token,
        qa_min_rows=2,
        fail_on_qa_error=True,
    )

    out = pd.read_parquet(result.output_path)
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))

    assert len(out) == 2
    assert float(out.loc[0, "spot_close"]) == 100.1
    assert float(out.loc[1, "open_interest"]) == 1100.0
    assert float(out.loc[0, "funding_rate"]) == 0.0001
    assert float(out.loc[1, "funding_rate"]) == 0.0002
    # Liqbars are merged PIT-safe on publication/close time: the 00:00 bar
    # is not available at 00:00; it first enriches the 01:00 base row.
    assert pd.isna(out.loc[0, "liq_all_event_count"])
    assert float(out.loc[1, "liq_all_event_count"]) == 10.0
    assert float(out.loc[1, "liq_perp_notional"]) == 700.0
    assert float(out.loc[1, "liq_delivery_notional"]) == 300.0
    assert int(out.loc[1, "liq_snapshot_any_available"]) == 1
    assert manifest["source_presence"]["spotKlines"] is True
    assert manifest["source_presence"]["metrics"] is True
    assert manifest["source_presence"]["fundingRate"] is True
    assert manifest["source_presence"]["liquidationSnapshotBars"] is True
    assert manifest["source_presence"]["PERPliquidationSnapshotBars"] is True
