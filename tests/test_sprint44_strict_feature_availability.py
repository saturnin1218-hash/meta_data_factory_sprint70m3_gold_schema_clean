import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError


def test_strict_base_timestamp_becomes_feature_available_at(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00", "2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "open": [100.0, 101.0],
            "high": [110.0, 111.0],
            "low": [99.0, 100.0],
            "close": [105.0, 106.0],
            "close_time": pd.to_datetime(["2024-01-01 11:00", "2024-01-01 12:00"], utc=True),
        }
    )

    out = engine._build_base_frame(base, strict_feature_availability=True, bar_publication_lag="5m")

    assert out.loc[0, "bar_open_time"] == pd.Timestamp("2024-01-01 10:00", tz="UTC")
    assert out.loc[0, "bar_close_time"] == pd.Timestamp("2024-01-01 11:00", tz="UTC")
    assert out.loc[0, "feature_available_at"] == pd.Timestamp("2024-01-01 11:05", tz="UTC")
    assert out.loc[0, "timestamp"] == out.loc[0, "decision_timestamp"] == out.loc[0, "feature_available_at"]


def test_strict_bar_source_does_not_merge_future_bar_at_open(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00", "2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "open": [1.0, 2.0],
            "high": [3.0, 4.0],
            "low": [0.5, 1.5],
            "close": [2.0, 3.0],
            "close_time": pd.to_datetime(["2024-01-01 11:00", "2024-01-01 12:00"], utc=True),
        }
    )
    mark = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00", "2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "mark_close": [999.0, 888.0],
            "mark_close_time": pd.to_datetime(["2024-01-01 11:00", "2024-01-01 12:00"], utc=True),
        }
    )

    left = engine._build_base_frame(base, strict_feature_availability=True)
    merged, diagnostics = engine._merge_bar_source(
        left,
        mark,
        source_name="mark",
        strict_feature_availability=True,
    )

    assert diagnostics["negative_availability_age_count"] == 0
    assert merged.loc[0, "timestamp"] == pd.Timestamp("2024-01-01 11:00", tz="UTC")
    assert merged.loc[0, "mark_close"] == 999.0
    assert merged.loc[0, "_mark_feature_available_at"] == pd.Timestamp("2024-01-01 11:00", tz="UTC")


def test_negative_bar_publication_lag_rejected(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00"], utc=True),
            "symbol": ["ETHUSDT"],
            "open": [1.0],
            "high": [2.0],
            "low": [0.5],
            "close": [1.5],
        }
    )
    try:
        engine._build_base_frame(base, strict_feature_availability=True, bar_publication_lag="-1m")
    except SilverMergeError as exc:
        assert "négatif" in str(exc)
    else:
        raise AssertionError("negative bar publication lag should be rejected")


def test_strict_bar_source_keeps_clean_temporal_column_names(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00", "2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "open": [1.0, 2.0],
            "high": [3.0, 4.0],
            "low": [0.5, 1.5],
            "close": [2.0, 3.0],
            "close_time": pd.to_datetime(["2024-01-01 11:00", "2024-01-01 12:00"], utc=True),
        }
    )
    mark = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 10:00", "2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT", "ETHUSDT"],
            "mark_close": [999.0, 888.0],
            "mark_close_time": pd.to_datetime(["2024-01-01 11:00", "2024-01-01 12:00"], utc=True),
        }
    )

    left = engine._build_base_frame(base, strict_feature_availability=True)
    merged, _ = engine._merge_bar_source(left, mark, source_name="mark", strict_feature_availability=True)

    assert "bar_open_time" in merged.columns
    assert "bar_close_time" in merged.columns
    assert "_mark_bar_open_time" in merged.columns
    assert "_mark_bar_close_time" in merged.columns
    assert "bar_open_time_x" not in merged.columns
    assert "bar_close_time_x" not in merged.columns
    assert "bar_open_time_y" not in merged.columns
    assert "bar_close_time_y" not in merged.columns


def test_manifest_exposes_strict_availability_fields_at_root(tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01 11:00"], utc=True),
            "symbol": ["ETHUSDT"],
            "bar_open_time": pd.to_datetime(["2024-01-01 10:00"], utc=True),
            "bar_close_time": pd.to_datetime(["2024-01-01 11:00"], utc=True),
            "feature_available_at": pd.to_datetime(["2024-01-01 11:00"], utc=True),
            "decision_timestamp": pd.to_datetime(["2024-01-01 11:00"], utc=True),
        }
    )

    class _Report:
        passed = True
        issues = []

        def to_dict(self):
            return {"passed": True, "issues": []}

    manifest = engine._build_manifest(
        df=df,
        symbol="ETHUSDT",
        interval="1h",
        date_token="2024-01",
        output_path=tmp_path / "silver.parquet",
        qa_report=_Report(),
        metrics_tolerance="6h",
        funding_tolerance="12h",
        source_presence={"klines": True},
        qa_policy="strict",
        qa_decision={"passed": True},
        pit_config={"enabled": True},
        source_diagnostics={"mark": {"negative_availability_age_count": 0}},
        strict_feature_availability=True,
        bar_publication_lag="0s",
    )

    assert manifest["strict_feature_availability"] is True
    assert manifest["bar_publication_lag"] == "0s"
    assert manifest["max_feature_available_at"] == "2024-01-01T11:00:00+00:00"
    assert manifest["negative_availability_age_count"] == 0
