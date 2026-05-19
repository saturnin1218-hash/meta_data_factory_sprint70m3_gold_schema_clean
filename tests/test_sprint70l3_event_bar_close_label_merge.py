import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_event_bar_source_close_label_fallback_matches_previous_open(tmp_path):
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
            # Source is labelled at bar close, while base klines are labelled at open.
            "timestamp": pd.to_datetime(["2024-01-01T01:00:00Z", "2024-01-01T02:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "agg_trade_count": [10, 20],
            "agg_volume": [5.0, 7.0],
        }
    )

    merged, diagnostics = engine._merge_bar_source(left, right, source_name="aggtrades")

    assert diagnostics["matched_rows"] == 2
    assert diagnostics["merge_semantics"] == "bucket_on_epoch_interval_right_shifted_minus_one_bar"
    assert int(merged.loc[0, "agg_trade_count"]) == 10
    assert int(merged.loc[1, "agg_trade_count"]) == 20


def test_event_bar_source_positional_rescue_when_labels_do_not_compare(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    left = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z", "2024-01-01T02:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
            "open": [1.0, 2.0, 3.0],
        }
    )
    right = pd.DataFrame(
        {
            # Pathological but monotonic labels: exact/bucket matching should fail,
            # but row count and hourly step prove the same dense bar grid.
            "timestamp": pd.to_datetime(["2024-02-01T00:00:00Z", "2024-02-01T01:00:00Z", "2024-02-01T02:00:00Z"], utc=True),
            "symbol": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
            "agg_trade_count": [10, 20, 30],
            "agg_volume": [5.0, 7.0, 9.0],
        }
    )

    merged, diagnostics = engine._merge_bar_source(left, right, source_name="aggtrades")

    assert diagnostics["matched_rows"] == 3
    assert diagnostics["merge_semantics"] == "ordinal_position_same_symbol_same_length_same_bar_delta"
    assert merged["agg_trade_count"].tolist() == [10, 20, 30]
