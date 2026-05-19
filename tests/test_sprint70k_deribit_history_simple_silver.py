from pathlib import Path
import json
import importlib.util
import pytest
import pandas as pd

pytestmark = pytest.mark.skipif(importlib.util.find_spec("pyarrow") is None and importlib.util.find_spec("fastparquet") is None, reason="parquet engine unavailable")

from meta_data_factory.sources.deribit.options_history import (
    build_deribit_options_history_simple_silver,
    merge_deribit_options_history_simple_silver,
)


def test_sprint70k_builds_simple_silver_without_alpha_features(tmp_path: Path):
    bronze = pd.DataFrame({
        "source_timestamp": pd.to_datetime(["2024-01-01 00:10Z", "2024-01-01 00:20Z", "2024-01-01 01:05Z"]),
        "available_at": pd.to_datetime(["2024-01-01 00:10Z", "2024-01-01 00:20Z", "2024-01-01 01:05Z"]),
        "currency": ["BTC", "BTC", "BTC"],
        "instrument_name": ["BTC-26JAN24-40000-C", "BTC-26JAN24-38000-P", "BTC-26JAN24-41000-C"],
        "option_type": ["call", "put", "call"],
        "amount": [2.0, 3.0, 1.0],
        "price": [0.02, 0.03, 0.01],
        "index_price": [42000, 42000, 42100],
        "open_interest": [10, 11, 12],
    })
    bronze_path = tmp_path / "bronze.parquet"
    bronze.to_parquet(bronze_path, index=False)

    res = build_deribit_options_history_simple_silver(
        [bronze_path], currency="BTC", start="2024-01-01", end="2024-01-01 03:00", output_root=tmp_path / "silver", interval="1h", overwrite=True
    )
    df = pd.read_parquet(res.output_path)
    assert res.row_count == 3
    assert res.trade_count == 3
    assert res.matched_bars == 2
    assert "deribit_opt_hist_trade_count" in df.columns
    assert "deribit_opt_hist_put_call_volume_ratio" in df.columns
    forbidden = [c for c in df.columns if c.startswith(("deribit_opt_atm_iv", "deribit_opt_skew", "deribit_opt_gamma", "deribit_opt_flow"))]
    assert forbidden == []
    meta = json.loads(Path(res.manifest_path).read_text())
    assert meta["schema_version"] == "deribit_options_history_simple_silver_v1"
    assert meta["pit_metadata"]["negative_age_count"] == 0
    assert meta["aggregation_policy"].startswith("simple bar-close aggregates")


def test_sprint70k_merges_simple_silver_pit_safe(tmp_path: Path):
    base_dir = tmp_path / "base" / "BTCUSDT" / "1h" / "2024" / "01"
    base_dir.mkdir(parents=True)
    base = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z", "2024-01-01 03:00Z"]),
        "close": [42000.0, 42100.0, 42200.0],
    })
    base_path = base_dir / "silver_merged_BTCUSDT_1h_2024-01.parquet"
    base.to_parquet(base_path, index=False)

    opt = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z", "2024-01-01 03:00Z"]),
        "deribit_opt_hist_available_at": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z", "2024-01-01 03:00Z"]),
        "deribit_opt_hist_source_timestamp": pd.to_datetime(["2024-01-01 00:20Z", "2024-01-01 01:05Z", pd.NaT]),
        "deribit_opt_hist_trade_count": [2, 1, 0],
    })
    opt_path = tmp_path / "opt_silver.parquet"
    opt.to_parquet(opt_path, index=False)

    res = merge_deribit_options_history_simple_silver(
        symbol="BTCUSDT", interval="1h", date_token="2024-01", base_silver_root=tmp_path / "base", options_silver_path=opt_path,
        output_root=tmp_path / "merged", tolerance="0s", overwrite=True,
    )
    merged = pd.read_parquet(res.output_path)
    assert res.matched_rows == 3
    assert res.negative_age_count == 0
    assert "deribit_opt_hist_trade_count" in merged.columns
    meta = json.loads(Path(res.manifest_path).read_text())
    assert meta["schema_version"] == "deribit_options_history_simple_merge_v1"
    assert meta["merge_safety"]["pit_safe"] is True

    assert meta["coverage_report"]["matched_rows_asof"] == 3
    assert meta["coverage_report"]["matched_trade_rows"] == 2
    assert meta["coverage_report"]["trade_coverage_fraction"] == pytest.approx(2 / 3)
    assert meta["merge_safety"]["empty_bars_do_not_count_as_trade_coverage"] is True
