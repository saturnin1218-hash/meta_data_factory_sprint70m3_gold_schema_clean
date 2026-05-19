from __future__ import annotations

import json
import warnings
from pathlib import Path

import pandas as pd
import pytest

pytestmark = pytest.mark.unit

from meta_data_factory.cli import main
from meta_data_factory.normalization.defillama_silver import DefiLlamaSilverIntegrator


def _patch_parquet_to_pickle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pd.DataFrame, "to_parquet", lambda self, path, index=False, **kwargs: self.to_pickle(path))
    monkeypatch.setattr(pd, "read_parquet", lambda path, **kwargs: pd.read_pickle(path))


def _write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def _make_base_and_wide_bronze(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, str, str, str]:
    _patch_parquet_to_pickle(monkeypatch)
    symbol = "ETHUSDT"
    interval = "1h"
    date_token = "2024-01"
    silver_root = tmp_path / "silver_custom"
    bronze_root = tmp_path / "bronze_custom"
    base_path = silver_root / symbol / interval / "2024" / "01" / f"silver_merged_{symbol}_{interval}_{date_token}.parquet"
    base = pd.DataFrame({
        "timestamp": pd.date_range("2024-01-02", periods=12, freq="1h", tz="UTC"),
        "symbol": symbol,
        "quote_asset_volume": [1000.0] * 12,
    })
    _write_parquet(base, base_path)
    wide = {f"chainTvls_fake_{i}": [float(i + 1), float(i + 2)] for i in range(120)}
    wide.update({
        "timestamp": pd.to_datetime(["2024-01-01", "2024-01-02"], utc=True),
        "tvl": [100.0, 110.0],
        "available_at": pd.to_datetime(["2024-01-02", "2024-01-03"], utc=True),
        "effective_available_at": pd.to_datetime(["2024-01-02", "2024-01-03"], utc=True),
    })
    bronze_path = bronze_root / "defillama" / "protocol_tvl" / "2024-01-01_2024-02-01_exclusive" / "defillama_protocol_tvl_2024-01-01_2024-02-01_exclusive.parquet"
    _write_parquet(pd.DataFrame(wide), bronze_path)
    return silver_root, bronze_root, symbol, interval, date_token


def test_sprint54_core_feature_mode_keeps_schema_narrow_and_warning_free(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    silver_root, bronze_root, symbol, interval, date_token = _make_base_and_wide_bronze(tmp_path, monkeypatch)
    engine = DefiLlamaSilverIntegrator(binance_silver_root=silver_root, defillama_bronze_root=bronze_root, output_root=tmp_path / "out")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = engine.merge_symbol_period(symbol=symbol, interval=interval, date_token=date_token, datasets=["protocol_tvl"], feature_mode="core", overwrite=True)
    assert not [w for w in caught if "highly fragmented" in str(w.message).lower()]
    out = pd.read_parquet(result.output_path)
    assert "dl_protocol_tvl_primary_value" in out.columns
    assert not any(c.startswith("dl_protocol_tvl_chaintvls_fake_") for c in out.columns)
    with open(result.manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    assert manifest["merge_config"]["feature_mode"] == "core"
    assert manifest["source_diagnostics"]["protocol_tvl"]["feature_mode"] == "core"
    assert manifest["source_diagnostics"]["protocol_tvl"]["numeric_columns_total"] >= 100


def test_sprint54_full_feature_mode_keeps_wide_columns_when_requested(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    silver_root, bronze_root, symbol, interval, date_token = _make_base_and_wide_bronze(tmp_path, monkeypatch)
    engine = DefiLlamaSilverIntegrator(binance_silver_root=silver_root, defillama_bronze_root=bronze_root, output_root=tmp_path / "out")
    result = engine.merge_symbol_period(symbol=symbol, interval=interval, date_token=date_token, datasets=["protocol_tvl"], feature_mode="full", overwrite=True)
    out = pd.read_parquet(result.output_path)
    assert any(c.startswith("dl_protocol_tvl_chaintvls_fake_") for c in out.columns)
    with open(result.manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    assert manifest["merge_config"]["feature_mode"] == "full"


def test_sprint54_cli_accepts_silver_root_and_bronze_root_aliases(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    seen = {}

    class FakeResult:
        def to_dict(self):
            return {"ok": True}

    class FakeEngine:
        def __init__(self, **kwargs):
            seen.update(kwargs)
        def merge_symbol_period(self, **kwargs):
            seen.update(kwargs)
            return FakeResult()

    monkeypatch.setattr("meta_data_factory.cli.DefiLlamaSilverIntegrator", FakeEngine)
    code = main([
        "defillama-silver-merge",
        "--symbol", "ETHUSDT",
        "--interval", "1h",
        "--date-token", "2024-01",
        "--datasets", "stablecoins",
        "--silver-root", str(tmp_path / "s"),
        "--bronze-root", str(tmp_path / "b"),
        "--feature-mode", "full",
    ])
    assert code == 0
    assert seen["binance_silver_root"] == str(tmp_path / "s")
    assert seen["defillama_bronze_root"] == str(tmp_path / "b")
    assert seen["feature_mode"] == "full"
    assert json.loads(capsys.readouterr().out)["status"] == "ok"
