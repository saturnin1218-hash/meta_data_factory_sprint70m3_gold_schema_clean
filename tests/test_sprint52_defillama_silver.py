from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.defillama_silver import DefiLlamaSilverIntegrator


def _patch_parquet_to_pickle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pd.DataFrame, "to_parquet", lambda self, path, index=False, **kwargs: self.to_pickle(path))
    monkeypatch.setattr(pd, "read_parquet", lambda path, **kwargs: pd.read_pickle(path))


def _write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def test_sprint52_defillama_silver_merge_is_causal_and_non_destructive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_parquet_to_pickle(monkeypatch)
    symbol = "BTCUSDT"
    interval = "1h"
    date_token = "2024-01"
    base_path = tmp_path / "data_silver" / symbol / interval / "2024" / "01" / f"silver_merged_{symbol}_{interval}_{date_token}.parquet"
    base = pd.DataFrame({
        "timestamp": pd.date_range("2024-01-02", periods=6, freq="1h", tz="UTC"),
        "symbol": symbol,
        "open": [1, 2, 3, 4, 5, 6],
        "close": [2, 3, 4, 5, 6, 7],
        "quote_asset_volume": [1000.0] * 6,
    })
    _write_parquet(base, base_path)

    bronze_path = tmp_path / "data_bronze" / "defillama" / "stablecoins" / "2024-01-01_2024-02-01_exclusive" / "defillama_stablecoins_2024-01-01_2024-02-01_exclusive.parquet"
    bronze = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01", "2024-01-02"], utc=True),
        "circulating": [100.0, 110.0],
        "fetched_at": pd.to_datetime(["2024-02-02", "2024-02-02"], utc=True),
        "available_at": pd.to_datetime(["2024-02-02", "2024-02-02"], utc=True),
        "effective_available_at": pd.to_datetime(["2024-02-02", "2024-02-02"], utc=True),
        "_dataset": "stablecoins",
        "_source": "defillama",
    })
    _write_parquet(bronze, bronze_path)

    engine = DefiLlamaSilverIntegrator(
        binance_silver_root=tmp_path / "data_silver",
        defillama_bronze_root=tmp_path / "data_bronze",
        output_root=tmp_path / "data_silver_defillama",
    )
    result = engine.merge_symbol_period(
        symbol=symbol,
        interval=interval,
        date_token=date_token,
        datasets=["stablecoins"],
        publication_lag="1D",
        availability_mode="reconstructed_daily",
        overwrite=True,
    )
    out = pd.read_parquet(result.output_path)
    assert base_path.exists(), "la Silver Binance originale doit rester intacte"
    assert "dl_stablecoins_primary_value" in out.columns
    assert "feature_dl_stablecoin_liquidity_7d" in out.columns
    assert out["dl_stablecoins_availability_age_seconds"].dropna().ge(0).all()
    assert result.negative_age_count == 0

    with open(result.manifest_path, "r", encoding="utf-8") as f:
        manifest = json.load(f)
    assert manifest["storage_layer"] == "silver_enriched"
    assert manifest["merge_config"]["direction"] == "backward"
    assert manifest["merge_config"]["availability_mode"] == "reconstructed_daily"
    assert manifest["coverage_report"]["negative_age_count"] == 0
    assert "not true vintaged PIT" in manifest["pit_semantics"]["important_limitation"]


def test_sprint52_snapshot_strict_does_not_leak_future_snapshots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_parquet_to_pickle(monkeypatch)
    symbol = "BTCUSDT"
    interval = "1h"
    date_token = "2024-01"
    base_path = tmp_path / "data_silver" / symbol / interval / "2024" / "01" / f"silver_merged_{symbol}_{interval}_{date_token}.parquet"
    _write_parquet(pd.DataFrame({
        "timestamp": pd.date_range("2024-01-03", periods=3, freq="1h", tz="UTC"),
        "symbol": symbol,
        "close": [1.0, 2.0, 3.0],
    }), base_path)
    bronze_path = tmp_path / "data_bronze" / "defillama" / "chain_tvl" / "2024-01-01_2024-02-01_exclusive" / "defillama_chain_tvl_2024-01-01_2024-02-01_exclusive.parquet"
    _write_parquet(pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01"], utc=True),
        "tvl": [1000.0],
        "effective_available_at": pd.to_datetime(["2024-02-10"], utc=True),
    }), bronze_path)
    engine = DefiLlamaSilverIntegrator(
        binance_silver_root=tmp_path / "data_silver",
        defillama_bronze_root=tmp_path / "data_bronze",
        output_root=tmp_path / "out",
    )
    result = engine.merge_symbol_period(
        symbol=symbol,
        interval=interval,
        date_token=date_token,
        datasets=["chain_tvl"],
        availability_mode="snapshot_strict",
        pit_as_of_time="2024-01-31T00:00:00Z",
        overwrite=True,
    )
    out = pd.read_parquet(result.output_path)
    assert "dl_chain_tvl_primary_value" not in out.columns
    with open(result.manifest_path, "r", encoding="utf-8") as f:
        manifest = json.load(f)
    assert manifest["source_diagnostics"]["chain_tvl"]["reason"] == "no rows after time/pit filter"
