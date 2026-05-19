from pathlib import Path

import pytest

from meta_data_factory.pipeline_full import _cleanup_storage_after_success, _normalize_retention_mode


def test_normalize_retention_mode_accepts_supported_values():
    assert _normalize_retention_mode("keep_all") == "keep_all"
    assert _normalize_retention_mode("keep_raw_and_silver") == "keep_raw_and_silver"
    assert _normalize_retention_mode("keep_silver_only") == "keep_silver_only"


def test_normalize_retention_mode_rejects_invalid_value():
    with pytest.raises(ValueError):
        _normalize_retention_mode("drop_everything")


def test_cleanup_keep_raw_and_silver_removes_only_bronze(tmp_path: Path):
    raw = tmp_path / "raw"
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    raw.mkdir()
    bronze.mkdir()
    silver.mkdir()

    summary = _cleanup_storage_after_success(
        retention_mode="keep_raw_and_silver",
        raw_root=str(raw),
        bronze_root=str(bronze),
        silver_root=str(silver),
    )

    assert raw.exists()
    assert not bronze.exists()
    assert silver.exists()
    assert str(bronze) in summary["deleted"]


def test_cleanup_keep_silver_only_removes_raw_and_bronze(tmp_path: Path):
    raw = tmp_path / "raw"
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    raw.mkdir()
    bronze.mkdir()
    silver.mkdir()

    summary = _cleanup_storage_after_success(
        retention_mode="keep_silver_only",
        raw_root=str(raw),
        bronze_root=str(bronze),
        silver_root=str(silver),
    )

    assert not raw.exists()
    assert not bronze.exists()
    assert silver.exists()
    assert set(summary["deleted"]) == {str(raw), str(bronze)}
