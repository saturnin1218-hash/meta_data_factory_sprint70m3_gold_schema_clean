from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from meta_data_factory.normalization.dune_silver import DuneSilverIntegrator


def _patch_parquet(monkeypatch):
    def fake_to_parquet(self, path, index=False):
        self.to_pickle(path)

    def fake_read_parquet(path, *args, **kwargs):
        return pd.read_pickle(path)

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    monkeypatch.setattr(pd, "read_parquet", fake_read_parquet)


def _write_config(path: Path, metrics: list[str]) -> None:
    body = {
        "dune": {
            "defaults": {"granularity": "1h", "publication_lag": "4h", "tolerance": "48h"},
            "metrics": {
                m: {
                    "sql_path": f"config/dune/sql/{m}.sql",
                    "query_id": None,
                    "granularity": "1h",
                    "publication_lag": "4h",
                    "tolerance": "48h",
                    "unit": "USD",
                }
                for m in metrics
            },
        }
    }
    path.write_text(json.dumps(body), encoding="utf-8")


def _write_base_silver(root: Path) -> None:
    out = root / "BTCUSDT" / "1h" / "2024" / "01" / "silver_merged_BTCUSDT_1h_2024-01.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(
        {
            "timestamp": pd.date_range("2024-01-01", periods=8, freq="h", tz="UTC"),
            "close": range(8),
        }
    )
    df.to_parquet(out, index=False)


def _write_dune_bronze(root: Path, metric: str = "btc_cex_netflow") -> None:
    out = root / "dune" / metric / "1h" / "2024" / "01" / f"dune_{metric}_1h_2024-01.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"], utc=True),
            "metric_name": [metric, metric],
            "chain": ["bitcoin", "bitcoin"],
            "asset": ["BTC", "BTC"],
            "value": [10.0, -2.0],
            "unit": ["BTC", "BTC"],
            "granularity": ["1h", "1h"],
            # deliberately future execution date: reconstructed_hourly must avoid using this for historical backtests
            "available_at": pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"], utc=True),
            "effective_available_at": pd.to_datetime(["2026-01-01T04:00:00Z", "2026-01-01T04:00:00Z"], utc=True),
            "_dune_query_id": [0, 0],
            "_dune_execution_id": ["exec", "exec"],
            "_dune_query_hash": ["h", "h"],
            "_dune_executed_at": pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"], utc=True),
            "_dune_publication_lag": ["4h", "4h"],
            "_dune_source": ["dune", "dune"],
            "_dune_age_seconds": [-1.0, -1.0],
        }
    )
    df.to_parquet(out, index=False)


def test_dune_silver_merge_reconstructed_hourly_is_pit_safe(tmp_path: Path, monkeypatch) -> None:
    _patch_parquet(monkeypatch)
    silver_root = tmp_path / "silver"
    bronze_root = tmp_path / "bronze"
    output_root = tmp_path / "silver_dune"
    cfg_path = tmp_path / "dune_metrics.json"
    _write_config(cfg_path, ["btc_cex_netflow"])
    _write_base_silver(silver_root)
    _write_dune_bronze(bronze_root)

    result = DuneSilverIntegrator(
        binance_silver_root=silver_root,
        dune_bronze_root=bronze_root,
        output_root=output_root,
    ).merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        metrics=["btc_cex_netflow"],
        config_path=cfg_path,
        granularity="1h",
        availability_mode="reconstructed_hourly",
        tolerance="48h",
        overwrite=True,
    )
    assert result.negative_age_count == 0
    out = pd.read_parquet(result.output_path)
    value_col = "dune_btc_cex_netflow_bitcoin_btc_value"
    age_col = "dune_btc_cex_netflow_bitcoin_btc_age_seconds"
    assert value_col in out.columns
    assert age_col in out.columns
    # 00:00 and 03:00 cannot see the 00:00 Dune observation with a 4h lag.
    assert pd.isna(out.loc[0, value_col])
    assert pd.isna(out.loc[3, value_col])
    assert out.loc[4, value_col] == 10.0
    assert out.loc[5, value_col] == -2.0
    assert (out[age_col].dropna() >= 0).all()
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["dune"]["negative_age_count"] == 0
    assert manifest["dune"]["feature_scope"] == "raw_values_only_no_derived_features"
    assert manifest["dune"]["availability_mode"] == "reconstructed_hourly"


def test_dune_silver_merge_skips_missing_bronze_metric(tmp_path: Path, monkeypatch) -> None:
    _patch_parquet(monkeypatch)
    silver_root = tmp_path / "silver"
    output_root = tmp_path / "silver_dune"
    cfg_path = tmp_path / "dune_metrics.json"
    _write_config(cfg_path, ["eth_cex_netflow"])
    _write_base_silver(silver_root)

    result = DuneSilverIntegrator(
        binance_silver_root=silver_root,
        dune_bronze_root=tmp_path / "bronze",
        output_root=output_root,
    ).merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        metrics=["eth_cex_netflow"],
        config_path=cfg_path,
        overwrite=True,
    )
    out = pd.read_parquet(result.output_path)
    assert list(out.columns) == ["timestamp", "close"]
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    diag = manifest["dune"]["metric_diagnostics"]["eth_cex_netflow"]
    assert diag["available"] is False
    assert diag["reason"] == "no bronze parquet found"
