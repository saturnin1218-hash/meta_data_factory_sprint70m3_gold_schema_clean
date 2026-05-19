from pathlib import Path

import pytest

from meta_data_factory.normalization.global_export import (
    GlobalExportError,
    _candidate_monthly_files,
    _detect_forbidden_gold_alpha_columns,
    _gold70l_manifest_patch,
    _atomic_write_json,
)


def test_70l_gold_prefers_deribit_historical_options_simple_candidate(tmp_path):
    files = _candidate_monthly_files(tmp_path, "BTCUSDT", "1h", "2024-01")
    assert files[0].name == "silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"
    assert files[1].name == "silver_deribit_merged_BTCUSDT_1h_2024-01.parquet"


def test_70l_detects_alpha_columns_for_clean_gold():
    assert _detect_forbidden_gold_alpha_columns([
        "timestamp",
        "deribit_opt_hist_trade_count",
        "deribit_opt_atm_iv",
        "signal_breakout",
    ]) == ["deribit_opt_atm_iv", "signal_breakout"]


def test_70l_manifest_patch_requires_deribit_history_and_blocks_alpha(tmp_path):
    manifest = tmp_path / "gold.manifest.json"
    _atomic_write_json({
        "columns": ["timestamp", "open", "deribit_opt_hist_trade_count"],
        "source_files": ["x/silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"],
    }, manifest)
    _gold70l_manifest_patch(manifest, require_deribit_history=True, clean_gold_policy={})
    patched = manifest.read_text(encoding="utf-8")
    assert "gold_global_clean_multisource_v70l" in patched
    assert "alpha_feature_engineering_allowed" in patched

    _atomic_write_json({
        "columns": ["timestamp", "deribit_opt_atm_iv"],
        "source_files": ["x/silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"],
    }, manifest)
    with pytest.raises(GlobalExportError):
        _gold70l_manifest_patch(manifest, require_deribit_history=True, clean_gold_policy={})
