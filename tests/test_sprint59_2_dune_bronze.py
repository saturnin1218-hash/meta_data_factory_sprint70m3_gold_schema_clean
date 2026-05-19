from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dune.bronze import raw_to_bronze_frame, write_many_dune_bronze
from meta_data_factory.sources.dune.config import load_dune_config
from meta_data_factory.sources.dune.schemas import BRONZE_REQUIRED_COLUMNS


def _payload(metric: str = "btc_cex_netflow") -> dict:
    return {
        "source": "dune",
        "metric": metric,
        "rows": [
            {"timestamp": "2024-01-01T00:00:00Z", "metric_name": metric, "chain": "bitcoin", "asset": "BTC", "value": "12.5", "unit": "BTC", "granularity": "1h"},
            {"timestamp": "2024-01-01T01:00:00Z", "metric_name": metric, "chain": "bitcoin", "asset": "BTC", "value": "-3.0", "unit": "BTC", "granularity": "1h"},
        ],
        "metadata": {},
    }


def _manifest(metric: str = "btc_cex_netflow") -> dict:
    return {
        "storage_layer": "raw",
        "source": "dune",
        "metric": metric,
        "granularity": "1h",
        "query_id": 0,
        "execution_id": "exec_123",
        "query_hash": "a" * 64,
        "executed_at": "2024-01-02T00:00:00Z",
        "publication_lag": "4h",
        "tolerance": "48h",
        "raw_sha256": "b" * 64,
    }


def test_dune_raw_to_bronze_frame_contract() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")["btc_cex_netflow"]
    df, diag = raw_to_bronze_frame(_payload(), _manifest(), cfg, start="2024-01-01", end="2024-02-01", granularity="1h")
    assert list(df.columns[: len(BRONZE_REQUIRED_COLUMNS)]) == BRONZE_REQUIRED_COLUMNS
    assert len(df) == 2
    assert str(df["timestamp"].dt.tz) == "UTC"
    assert str(df["available_at"].dt.tz) == "UTC"
    assert df["effective_available_at"].iloc[0] == pd.Timestamp("2024-01-02T04:00:00Z")
    assert df["value"].dtype.kind in {"f", "i"}
    assert diag["row_count"] == 2
    assert diag["negative_age_count_bronze_backfill_expected"] == 2


def test_dune_raw_to_bronze_rejects_missing_columns() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")["btc_cex_netflow"]
    bad = _payload()
    del bad["rows"][0]["value"]
    try:
        raw_to_bronze_frame(bad, _manifest(), cfg, start="2024-01-01", end="2024-02-01", granularity="1h")
    except Exception as exc:
        assert "value" in str(exc)
    else:
        raise AssertionError("missing value column should fail")


def test_dune_write_many_bronze_offline_with_monkeypatched_parquet(tmp_path: Path, monkeypatch) -> None:
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    metric = "btc_cex_netflow"
    raw_dir = raw_root / "dune" / metric / "1h" / "2024" / "01"
    raw_dir.mkdir(parents=True)
    stem = f"dune_{metric}_1h_2024-01"
    (raw_dir / f"{stem}.json").write_text(json.dumps(_payload(metric)), encoding="utf-8")
    (raw_dir / f"{stem}.manifest.json").write_text(json.dumps(_manifest(metric)), encoding="utf-8")

    def fake_to_parquet(self, path, index=False):
        Path(path).write_bytes(self.to_csv(index=index).encode("utf-8"))

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    results = write_many_dune_bronze([metric], start="2024-01-01", end="2024-02-01", raw_root=raw_root, bronze_root=bronze_root, config_path="config/dune/dune_metrics.yml", granularity="1h", overwrite=True)
    assert results[0].status == "written"
    manifest = json.loads(Path(results[0].manifest_path).read_text(encoding="utf-8"))
    assert manifest["storage_layer"] == "bronze"
    assert manifest["schema_version"] == "dune_bronze_v1"
    assert manifest["qa"]["row_count"] == 2
    assert Path(results[0].bronze_path).exists()
