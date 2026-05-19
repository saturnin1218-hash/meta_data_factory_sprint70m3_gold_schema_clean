from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.macro.fred import write_alfred_bronze
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def _write_raw(path: Path, series_id: str, observations: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"_source_name": "ALFRED", "_request": {"series_id": series_id, "output_type": "2"}, "observations": observations}), encoding="utf-8")


def test_env_example_is_packaged():
    root = Path(__file__).resolve().parents[1]
    env_example = root / ".env.example"
    assert env_example.exists()
    text = env_example.read_text(encoding="utf-8")
    assert "FRED_API_KEY=" in text
    assert "your_fred_or_alfred_api_key_here" in text


def test_cli_marks_api_key_as_discouraged():
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-m", "meta_data_factory.cli", "macro-alfred-fetch", "--help"],
        cwd=root,
        text=True,
        capture_output=True,
        check=True,
    )
    assert "DÉCONSEILLÉ" in result.stdout or "DÉCONSEILLÉ" in result.stderr


def test_alfred_bronze_manifest_is_atomic_enriched_and_sanitized(tmp_path):
    pytest.importorskip("pyarrow")
    raw = tmp_path / "raw" / "ALFRED" / "GDP" / "ALFRED_GDP_2025.json"
    _write_raw(raw, "GDP", [
        {"date": "2025-01-01", "value": "100.0", "realtime_start": "2025-02-01", "realtime_end": "2025-03-14"},
        {"date": "2025-01-01", "value": "101.5", "realtime_start": "2025-03-15", "realtime_end": "9999-12-31"},
    ])
    result = write_alfred_bronze([raw], bronze_root=tmp_path / "bronze", date_token="2025-03", overwrite=True)
    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["atomic_write"] is True
    assert manifest["raw_sha256"]
    assert manifest["vintage_count_by_series"]["GDP"] == 2
    assert manifest["alfred_output_types"] == ["2"]
    dumped = json.dumps(manifest)
    assert "api_key" not in dumped
    assert "config_fingerprint" in manifest


def test_macro_publication_lag_delays_intraday_availability(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2025-03"
    kdir = bronze_root / "klines" / "BTCUSDT" / "1h" / "2025" / "03"
    kdir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2025-03-15 00:00", "2025-03-16 00:00"], utc=True),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "open": [1.0, 2.0],
        "high": [1.0, 2.0],
        "low": [1.0, 2.0],
        "close": [1.0, 2.0],
        "close_time": pd.to_datetime(["2025-03-15 00:59", "2025-03-16 00:59"], utc=True),
    }).to_parquet(kdir / "klines_BTCUSDT_1h_2025-03.parquet", index=False)

    raw = tmp_path / "raw" / "ALFRED" / "GDP" / "ALFRED_GDP_2025.json"
    _write_raw(raw, "GDP", [
        {"date": "2025-01-01", "value": "101.5", "realtime_start": "2025-03-15", "realtime_end": "9999-12-31"},
    ])
    write_alfred_bronze([raw], bronze_root=bronze_root, date_token=date_token, overwrite=True)
    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=silver_root)
    result = engine.merge_symbol_period(
        "BTCUSDT", "1h", date_token, overwrite=True, fail_on_qa_error=False,
        qa_min_rows=1, macro_series=["GDP"], macro_tolerance="370D", macro_dataset="macroALFRED",
        macro_publication_lag="1D",
    )
    out = pd.read_parquet(result.output_path)
    assert pd.isna(out.loc[0, "macro_gdp_value"])
    assert out.loc[1, "macro_gdp_value"] == 101.5
    # published_at remains the raw ALFRED vintage/release date; the lagged causal
    # join key is effective_available_at = available_at + macro_publication_lag.
    assert out.loc[1, "macro_gdp_published_at"].strftime("%Y-%m-%d") == "2025-03-15"
    assert out.loc[1, "macro_gdp_effective_available_at"].strftime("%Y-%m-%d") == "2025-03-16"
    assert out.loc[1, "macro_gdp_publication_age_seconds"] >= 0
