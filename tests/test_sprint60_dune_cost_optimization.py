from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dune.config import load_dune_config, select_metrics
from meta_data_factory.sources.dune.sql_manager import load_sql, render_sql
from meta_data_factory.sources.dune.bronze import raw_to_bronze_frame
from meta_data_factory.sources.dune.schemas import DUNE_COST_OPTIMIZED_DEFAULT_METRICS
from meta_data_factory.normalization.dune_silver import DuneSilverIntegrator


def test_sprint60_default_metric_is_single_corepack_query() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    assert DUNE_COST_OPTIMIZED_DEFAULT_METRICS == ["dune_corepack_v1"]
    selected = select_metrics(cfg, DUNE_COST_OPTIMIZED_DEFAULT_METRICS)
    assert len(selected) == 1
    assert selected[0].metric == "dune_corepack_v1"
    assert selected[0].granularity == "1d"
    assert set(selected[0].output_metrics) >= {"stablecoin_net_issuance", "cex_stablecoin_netflow", "btc_cex_netflow", "eth_cex_netflow", "whale_to_cex_flow"}


def test_sprint60_corepack_sql_renders_daily_output_granularity() -> None:
    sql = load_sql("dune_corepack_v1", "config/dune/sql/dune_corepack_v1.sql")
    rendered = render_sql(sql.sql, start="2024-01-01", end="2024-01-08", granularity="day")
    assert "{{" not in rendered
    assert "date_trunc('day'" in rendered
    assert "'1d' AS granularity" in rendered
    assert rendered.count("UNION ALL") >= 4


def test_sprint60_bronze_accepts_bundle_output_metrics() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")["dune_corepack_v1"]
    payload = {
        "source": "dune",
        "metric": "dune_corepack_v1",
        "rows": [
            {"timestamp": "2024-01-01T00:00:00Z", "metric_name": "stablecoin_net_issuance", "chain": "ethereum", "asset": "STABLECOINS", "value": "100", "unit": "USD", "granularity": "1d"},
            {"timestamp": "2024-01-01T00:00:00Z", "metric_name": "eth_cex_netflow", "chain": "ethereum", "asset": "ETH", "value": "-2", "unit": "ETH", "granularity": "1d"},
        ],
    }
    manifest = {
        "metric": "dune_corepack_v1",
        "granularity": "1d",
        "query_id": 0,
        "execution_id": "exec",
        "query_hash": "a" * 64,
        "executed_at": "2024-01-02T00:00:00Z",
        "publication_lag": "4h",
        "raw_sha256": "b" * 64,
    }
    df, diag = raw_to_bronze_frame(payload, manifest, cfg, start="2024-01-01", end="2024-02-01", granularity="1d")
    assert len(df) == 2
    assert set(df["metric_name"]) == {"stablecoin_net_issuance", "eth_cex_netflow"}
    assert diag["row_count"] == 2


def _patch_parquet(monkeypatch):
    def fake_to_parquet(self, path, index=False):
        self.to_pickle(path)

    def fake_read_parquet(path, *args, **kwargs):
        return pd.read_pickle(path)

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    monkeypatch.setattr(pd, "read_parquet", fake_read_parquet)


def test_sprint60_silver_can_read_corepack_bronze_for_individual_metrics(tmp_path: Path, monkeypatch) -> None:
    _patch_parquet(monkeypatch)
    silver_root = tmp_path / "silver"
    bronze_root = tmp_path / "bronze"
    output_root = tmp_path / "silver_dune"

    base_path = silver_root / "BTCUSDT" / "1h" / "2024" / "01" / "silver_merged_BTCUSDT_1h_2024-01.parquet"
    base_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"timestamp": pd.date_range("2024-01-01", periods=48, freq="h", tz="UTC"), "close": range(48)}).to_parquet(base_path, index=False)

    corepack_path = bronze_root / "dune" / "dune_corepack_v1" / "1d" / "2024" / "01" / "dune_dune_corepack_v1_1d_2024-01.parquet"
    corepack_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z"], utc=True),
            "metric_name": ["stablecoin_net_issuance", "eth_cex_netflow"],
            "chain": ["ethereum", "ethereum"],
            "asset": ["STABLECOINS", "ETH"],
            "value": [100.0, -2.0],
            "unit": ["USD", "ETH"],
            "granularity": ["1d", "1d"],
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
    ).to_parquet(corepack_path, index=False)

    result = DuneSilverIntegrator(binance_silver_root=silver_root, dune_bronze_root=bronze_root, output_root=output_root).merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        metrics=["stablecoin_net_issuance", "eth_cex_netflow"],
        config_path="config/dune/dune_metrics.yml",
        granularity="1d",
        availability_mode="reconstructed_hourly",
        tolerance="7D",
        overwrite=True,
    )
    out = pd.read_parquet(result.output_path)
    assert "dune_stablecoin_net_issuance_ethereum_stablecoins_value" in out.columns
    assert "dune_eth_cex_netflow_ethereum_eth_value" in out.columns
    assert result.negative_age_count == 0
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["dune"]["granularity"] == "1d"
