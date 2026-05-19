from __future__ import annotations

import pandas as pd
import pytest

from meta_data_factory.governance.feature_registry import audit_feature_registry, load_feature_governance


def test_feature_governance_files_load():
    governance = load_feature_governance("config/feature_governance")
    assert "raw_data_catalog" in governance
    assert "feature_registry" in governance
    assert "binance_ohlcv" in governance["feature_registry"]["feature_groups"]
    assert "yfinance_cross_asset" in governance["feature_registry"]["feature_groups"]


def test_feature_registry_audit_groups_columns(tmp_path):
    pytest.importorskip("pyarrow")
    p = tmp_path / "sample.parquet"
    df = pd.DataFrame({
        "timestamp": pd.date_range("2024-01-01", periods=3, freq="h", tz="UTC"),
        "symbol": ["BTCUSDT"] * 3,
        "open": [1.0, 2.0, 3.0],
        "high": [1.1, 2.1, 3.1],
        "low": [0.9, 1.9, 2.9],
        "close": [1.0, 2.0, 3.0],
        "volume": [10, 20, 30],
        "macro_dgs10_value": [4.0, 4.0, 4.1],
        "dl_chain_tvl_primary_value": [100.0, 101.0, None],
        "yf_gspc_close": [5000.0, 5001.0, 5002.0],
        "yf_gspc_age_seconds": [3600.0, 7200.0, 10800.0],
        "custom_unregistered_alpha": [0.1, 0.2, 0.3],
    })
    df.to_parquet(p, index=False)

    result = audit_feature_registry(p, governance_root="config/feature_governance")
    d = result.to_dict()
    assert d["row_count"] == 3
    assert d["source_group_summary"]["binance_ohlcv"]["column_count"] >= 5
    assert d["source_group_summary"]["macro_fred_alfred"]["column_count"] == 1
    assert d["source_group_summary"]["defillama_onchain"]["column_count"] == 1
    assert d["source_group_summary"]["yfinance_cross_asset"]["column_count"] == 2
    assert "custom_unregistered_alpha" in d["unregistered_columns"]
