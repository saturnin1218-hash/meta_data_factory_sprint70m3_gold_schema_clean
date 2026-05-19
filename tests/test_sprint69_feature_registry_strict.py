from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.governance.feature_registry import audit_feature_registry, FeatureRegistryPolicyError


pytestmark = pytest.mark.skipif(importlib.util.find_spec("pyarrow") is None, reason="pyarrow required for parquet registry tests")


def _write_parquet(path: Path, columns: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns).to_parquet(path, index=False)


def test_sprint69_registry_strict_passes_known_gold_columns(tmp_path: Path) -> None:
    dataset = tmp_path / "gold.parquet"
    _write_parquet(
        dataset,
        {
            "timestamp": pd.date_range("2024-01-01", periods=2, tz="UTC"),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "open": [1.0, 2.0],
            "high": [2.0, 3.0],
            "low": [0.5, 1.5],
            "close": [1.5, 2.5],
            "volume": [10.0, 20.0],
            "deribit_perp_open_interest": [100.0, 101.0],
            "_gold_source_file": ["a", "b"],
        },
    )
    result = audit_feature_registry(
        dataset,
        governance_root="config/feature_governance",
        fail_on_unregistered_feature=True,
        fail_on_non_pit_source=True,
    )
    assert result.strict_pass is True
    assert result.unregistered_columns_count == 0
    assert result.source_group_summary["deribit_options_context"]["column_count"] == 1


def test_sprint69_registry_strict_fails_unknown_column(tmp_path: Path) -> None:
    dataset = tmp_path / "bad.parquet"
    _write_parquet(
        dataset,
        {
            "timestamp": pd.date_range("2024-01-01", periods=1, tz="UTC"),
            "symbol": ["BTCUSDT"],
            "open": [1.0],
            "high": [2.0],
            "low": [0.5],
            "close": [1.5],
            "volume": [10.0],
            "future_label_leak": [999.0],
        },
    )
    result = audit_feature_registry(
        dataset,
        governance_root="config/feature_governance",
        fail_on_unregistered_feature=True,
    )
    assert result.strict_pass is False
    assert "future_label_leak" in result.unregistered_columns
    with pytest.raises(FeatureRegistryPolicyError):
        audit_feature_registry(
            dataset,
            governance_root="config/feature_governance",
            enforce=True,
            fail_on_unregistered_feature=True,
        )

from meta_data_factory.governance.feature_registry import load_feature_governance, validate_feature_registry_schema, _match_column, _prefixes_from_registry


def test_sprint69_registry_schema_is_complete() -> None:
    governance = load_feature_governance("config/feature_governance")
    assert validate_feature_registry_schema(governance) == []


def test_sprint69_registry_matches_new_strict_prefixes() -> None:
    governance = load_feature_governance("config/feature_governance")
    groups = _prefixes_from_registry(governance)
    assert _match_column("deribit_perp_open_interest", groups) == "deribit_options_context"
    assert _match_column("dune_cex_netflow", groups) == "dune_onchain_flows"
    assert _match_column("_gold_source_file", groups) == "gold_lineage"


def test_sprint69_1_registry_strict_passes_aggtrades_silver_columns(tmp_path: Path) -> None:
    dataset = tmp_path / "aggtrades_silver.parquet"
    _write_parquet(
        dataset,
        {
            "timestamp": pd.date_range("2025-01-01", periods=2, freq="h", tz="UTC"),
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "close": [95000.0, 95100.0],
            "agg_trade_count": [100, 120],
            "agg_volume": [12.5, 13.2],
            "agg_notional": [1187500.0, 1255320.0],
            "agg_buy_trade_count": [60, 75],
            "agg_buy_volume": [7.5, 8.2],
            "agg_buy_notional": [712500.0, 779820.0],
            "agg_sell_trade_count": [40, 45],
            "agg_sell_volume": [5.0, 5.0],
            "agg_sell_notional": [475000.0, 475500.0],
            "agg_vwap": [95000.0, 95100.0],
            "agg_buy_vwap": [95000.0, 95100.0],
            "agg_sell_vwap": [95000.0, 95100.0],
            "agg_trade_imbalance_count": [0.2, 0.25],
            "agg_volume_imbalance": [0.2, 0.242424],
            "agg_notional_imbalance": [0.2, 0.242424],
            "_aggtrades_bar_open_time": pd.date_range("2025-01-01", periods=2, freq="h", tz="UTC"),
            "_aggtrades_bar_close_time": pd.date_range("2025-01-01 00:59:59", periods=2, freq="h", tz="UTC"),
            "_aggtrades_feature_available_at": pd.date_range("2025-01-01 01:00:00", periods=2, freq="h", tz="UTC"),
        },
    )
    result = audit_feature_registry(
        dataset,
        governance_root="config/feature_governance",
        fail_on_unregistered_feature=True,
        fail_on_non_pit_source=True,
    )
    assert result.strict_pass is True
    assert result.unregistered_columns_count == 0
    assert result.source_group_summary["binance_aggtrades"]["column_count"] == 18
