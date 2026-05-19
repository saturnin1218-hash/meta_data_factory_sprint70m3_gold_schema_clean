import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.macro.fred import raw_fred_json_to_frame, write_alfred_bronze
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def _write_raw(path: Path, series_id: str, observations: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"_source_name": "ALFRED", "_request": {"series_id": series_id, "output_type": "2"}, "observations": observations}), encoding="utf-8")


def test_alfred_raw_preserves_multiple_vintages_for_same_observation(tmp_path):
    raw = tmp_path / "raw" / "ALFRED" / "GDP" / "ALFRED_GDP_2025.json"
    _write_raw(raw, "GDP", [
        {"date": "2025-01-01", "value": "100.0", "realtime_start": "2025-02-01", "realtime_end": "2025-03-14"},
        {"date": "2025-01-01", "value": "101.5", "realtime_start": "2025-03-15", "realtime_end": "9999-12-31"},
    ])
    df = raw_fred_json_to_frame(raw)
    assert len(df) == 2
    assert df["source"].unique().tolist() == ["ALFRED"]
    assert df["published_at"].dt.strftime("%Y-%m-%d").tolist() == ["2025-02-01", "2025-03-15"]
    assert df["value"].tolist() == [100.0, 101.5]


def test_silver_merge_uses_alfred_vintage_known_at_each_timestamp(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2025-03"
    kdir = bronze_root / "klines" / "BTCUSDT" / "1h" / "2025" / "03"
    kdir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2025-03-01 00:00", "2025-03-20 00:00"], utc=True),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "open": [1.0, 2.0],
        "high": [1.0, 2.0],
        "low": [1.0, 2.0],
        "close": [1.0, 2.0],
        "close_time": pd.to_datetime(["2025-03-01 00:59", "2025-03-20 00:59"], utc=True),
    }).to_parquet(kdir / "klines_BTCUSDT_1h_2025-03.parquet", index=False)

    raw = tmp_path / "raw" / "ALFRED" / "GDP" / "ALFRED_GDP_2025.json"
    _write_raw(raw, "GDP", [
        {"date": "2025-01-01", "value": "100.0", "realtime_start": "2025-02-01", "realtime_end": "2025-03-14"},
        {"date": "2025-01-01", "value": "101.5", "realtime_start": "2025-03-15", "realtime_end": "9999-12-31"},
    ])
    write_alfred_bronze([raw], bronze_root=bronze_root, date_token=date_token, overwrite=True)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=silver_root)
    result = engine.merge_symbol_period(
        "BTCUSDT", "1h", date_token, overwrite=True, fail_on_qa_error=False,
        qa_min_rows=1, macro_series=["GDP"], macro_tolerance="370D", macro_dataset="macroALFRED", macro_publication_lag="0s",
    )
    out = pd.read_parquet(result.output_path)
    assert out.loc[0, "macro_gdp_value"] == 100.0
    assert out.loc[1, "macro_gdp_value"] == 101.5
    assert out.loc[0, "macro_gdp_published_at"].strftime("%Y-%m-%d") == "2025-02-01"
    assert out.loc[1, "macro_gdp_published_at"].strftime("%Y-%m-%d") == "2025-03-15"
    assert (pd.to_numeric(out["macro_gdp_publication_age_seconds"], errors="coerce") >= 0).all()


def test_alfred_output_type_2_wide_vintage_schema_is_melted(tmp_path):
    raw = tmp_path / "raw" / "ALFRED" / "CPIAUCSL" / "ALFRED_CPIAUCSL_wide.json"
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text(json.dumps({
        "_source_name": "ALFRED",
        "_request": {"series_id": "CPIAUCSL", "output_type": "2"},
        "observations": [
            {"date": "2020-01-01", "CPIAUCSL_20200213": "258.82", "CPIAUCSL_20200311": "258.91"},
            {"date": "2020-02-01", "CPIAUCSL_20200213": ".", "CPIAUCSL_20200311": "259.05"},
        ],
    }), encoding="utf-8")
    df = raw_fred_json_to_frame(raw)
    assert len(df) == 3
    assert set(df["published_at"].dt.strftime("%Y-%m-%d")) == {"2020-02-13", "2020-03-11"}
    assert df["value"].notna().sum() == 3
    assert float(df.loc[(df["timestamp"].dt.strftime("%Y-%m-%d") == "2020-01-01") & (df["published_at"].dt.strftime("%Y-%m-%d") == "2020-03-11"), "value"].iloc[0]) == 258.91
