from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.storage.bronze_store import BronzeStore, BronzeStoreError


def _sample_df() -> pd.DataFrame:
    return pd.DataFrame({
        "timestamp": pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z"]),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "open": [1.0, 2.0],
        "high": [1.1, 2.1],
        "low": [0.9, 1.9],
        "close": [1.05, 2.05],
        "volume": [10.0, 11.0],
    })


def _install_fake_parquet(monkeypatch: pytest.MonkeyPatch, df_supplier=None) -> None:
    def fake_atomic_write_parquet(self, df, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"FAKEPAR1" + bytes(str(len(df)), "utf-8"))

    def fake_read_parquet(path):
        supplier = df_supplier if df_supplier is not None else _sample_df
        return supplier().copy()

    monkeypatch.setattr(BronzeStore, "_atomic_write_parquet", fake_atomic_write_parquet, raising=True)
    monkeypatch.setattr(pd, "read_parquet", fake_read_parquet, raising=True)


def test_bronze_store_restores_previous_bundle_on_manifest_replace_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_fake_parquet(monkeypatch)
    store = BronzeStore(bronze_root=tmp_path)
    df_old = _sample_df()
    first = store.write_dataframe(df=df_old, dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")
    old_manifest = json.loads(Path(first.manifest_path).read_text(encoding="utf-8"))
    old_bytes = Path(first.output_path).read_bytes()

    real_replace = os.replace
    state = {"count": 0}

    def flaky_replace(src, dst):
        state["count"] += 1
        if state["count"] == 4:
            raise OSError("manifest replace boom")
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", flaky_replace)

    df_new = _sample_df().assign(open=[3.0, 4.0])
    with pytest.raises(BronzeStoreError, match="Erreur écriture bundle bronze"):
        store.write_dataframe(df=df_new, dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01", overwrite=True)

    assert Path(first.output_path).read_bytes() == old_bytes
    assert json.loads(Path(first.manifest_path).read_text(encoding="utf-8")) == old_manifest


def test_bronze_store_manifest_contains_strict_post_write_fields(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_fake_parquet(monkeypatch)
    store = BronzeStore(bronze_root=tmp_path)
    result = store.write_dataframe(df=_sample_df(), dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["schema_version"] == "v3"
    assert manifest["storage_layer"] == "bronze"
    assert manifest["write_state"] == "complete"
    assert manifest["writer_version"] == "bronze_store_strict_v1"
    assert manifest["file_size_bytes"] == Path(result.output_path).stat().st_size
    assert isinstance(manifest["file_sha256"], str) and len(manifest["file_sha256"]) == 64
    assert manifest["row_count"] == 2
    assert manifest["column_count"] == 7


def test_bronze_store_fails_when_post_write_validation_detects_manifest_corruption(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_fake_parquet(monkeypatch)
    store = BronzeStore(bronze_root=tmp_path)
    real_atomic_write_json = store._atomic_write_json

    def corrupting_atomic_write_json(data, path):
        payload = dict(data)
        payload["row_count"] = 999
        return real_atomic_write_json(payload, path)

    monkeypatch.setattr(store, "_atomic_write_json", corrupting_atomic_write_json)

    with pytest.raises(BronzeStoreError, match="row_count incohérent"):
        store.write_dataframe(df=_sample_df(), dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")


def test_bronze_store_fast_mode_skips_parquet_reload(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_fake_parquet(monkeypatch)

    def fail_read_parquet(path):
        raise AssertionError("pd.read_parquet should not be called in fast mode")

    monkeypatch.setattr(pd, "read_parquet", fail_read_parquet, raising=True)
    store = BronzeStore(bronze_root=tmp_path, validation_mode="fast")
    result = store.write_dataframe(df=_sample_df(), dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["validation_mode"] == "fast"
    assert manifest["writer_version"] == "bronze_store_fast_v1"


def test_bronze_store_can_disable_sha256(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_fake_parquet(monkeypatch)

    def fail_sha(self, path):
        raise AssertionError("_sha256_file should not be called when compute_file_hash=False")

    monkeypatch.setattr(BronzeStore, "_sha256_file", fail_sha, raising=True)
    store = BronzeStore(bronze_root=tmp_path, validation_mode="fast", compute_file_hash=False)
    result = store.write_dataframe(df=_sample_df(), dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["file_sha256"] is None
