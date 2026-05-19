import pandas as pd
import pytest

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError


def test_enforce_aggtrades_additivity_preserves_unmatched_null_counts(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "agg_trade_count": [pd.NA, 3],
            "agg_buy_trade_count": [pd.NA, 2],
            "agg_volume": [pd.NA, 6.0],
            "agg_buy_volume": [pd.NA, 4.0],
            "agg_notional": [pd.NA, 600.0],
            "agg_buy_notional": [pd.NA, 400.0],
        }
    )

    out = engine._enforce_aggtrades_additivity(df)

    assert pd.isna(out.loc[0, "agg_trade_count"])
    assert pd.isna(out.loc[0, "agg_sell_trade_count"])
    assert int(out.loc[1, "agg_trade_count"]) == 3
    assert int(out.loc[1, "agg_buy_trade_count"]) == 2
    assert int(out.loc[1, "agg_sell_trade_count"]) == 1
    assert float(out.loc[1, "agg_vwap"]) == pytest.approx(100.0)


def test_legacy_bar_merge_reports_zero_matched_rows_for_timestamp_misalignment(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    left = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open": [1.0, 2.0],
        }
    )
    right = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:30:00Z"], utc=True),
            "symbol": ["BTCUSDT"],
            "agg_trade_count": [10],
            "agg_volume": [5.0],
        }
    )

    merged, diagnostics = engine._merge_bar_source(left, right, source_name="aggtrades")

    assert diagnostics["matched_rows"] == 0
    assert diagnostics["coverage"] == 0.0
    assert merged["agg_trade_count"].isna().all()
