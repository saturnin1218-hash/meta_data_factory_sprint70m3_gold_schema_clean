from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.global_export import export_global_gold


pytestmark = pytest.mark.skipif(importlib.util.find_spec("pyarrow") is None, reason="pyarrow required for parquet export tests")


def _silver_path(root: Path, token: str) -> Path:
    y, m = token.split("-")
    return root / "BTCUSDT" / "1h" / y / m / f"silver_merged_BTCUSDT_1h_{token}.parquet"


def _write_silver(root: Path, token: str, close_values: list[float]) -> Path:
    path = _silver_path(root, token)
    path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({
        "timestamp": pd.date_range(f"{token}-01", periods=len(close_values), freq="h", tz="UTC"),
        "symbol": ["BTCUSDT"] * len(close_values),
        "open": close_values,
        "high": [v + 1 for v in close_values],
        "low": [v - 1 for v in close_values],
        "close": close_values,
        "volume": [100.0] * len(close_values),
    })
    df.to_parquet(path, index=False)
    path.with_suffix(".manifest.json").write_text(json.dumps({"token": token, "rows": len(df)}), encoding="utf-8")
    return path


def test_sprint68_71_cache_reuses_only_when_dependencies_are_unchanged(tmp_path: Path) -> None:
    silver_root = tmp_path / "silver"
    gold_root = tmp_path / "gold"
    src = _write_silver(silver_root, "2024-01", [1.0, 2.0])

    first = export_global_gold(symbol="BTCUSDT", interval="1h", start="2024-01-01", end="2024-02-01", silver_root=silver_root, gold_root=gold_root)
    second = export_global_gold(symbol="BTCUSDT", interval="1h", start="2024-01-01", end="2024-02-01", silver_root=silver_root, gold_root=gold_root)
    assert first.cache_hit is False
    assert second.cache_hit is True
    assert second.reused is True

    pd.DataFrame({
        "timestamp": pd.date_range("2024-01-01", periods=3, freq="h", tz="UTC"),
        "symbol": ["BTCUSDT"] * 3,
        "open": [1.0, 2.0, 3.0],
        "high": [2.0, 3.0, 4.0],
        "low": [0.0, 1.0, 2.0],
        "close": [1.0, 2.0, 3.0],
        "volume": [100.0, 100.0, 100.0],
    }).to_parquet(src, index=False)

    third = export_global_gold(symbol="BTCUSDT", interval="1h", start="2024-01-01", end="2024-02-01", silver_root=silver_root, gold_root=gold_root)
    assert third.cache_hit is False
    assert third.reused is False
    assert third.row_count == 3


def test_sprint68_71_dataset_mode_writes_monthly_parts_and_manifest(tmp_path: Path) -> None:
    silver_root = tmp_path / "silver"
    gold_root = tmp_path / "gold"
    _write_silver(silver_root, "2024-01", [1.0, 2.0])
    _write_silver(silver_root, "2024-02", [3.0])

    result = export_global_gold(
        symbol="BTCUSDT",
        interval="1h",
        start="2024-01-01",
        end="2024-03-01",
        silver_root=silver_root,
        gold_root=gold_root,
        write_mode="dataset",
    )
    out = Path(result.output_path)
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert result.write_mode == "dataset"
    assert out.is_dir()
    assert len(list(out.glob("*.parquet"))) == 2
    assert manifest["dependency_signature"]
    assert manifest["row_count"] == 3
    assert manifest["cache_policy"]["enabled"] is True
