import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.macro.fred import raw_fred_json_to_frame, write_fred_bronze
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def _write_raw(path: Path, series_id: str, observations: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"_request": {"series_id": series_id}, "observations": observations}), encoding="utf-8")


def test_raw_fred_json_uses_observation_date_as_base_published_at(tmp_path):
    raw = tmp_path / "raw" / "FRED" / "FEDFUNDS" / "FRED_FEDFUNDS_2025.json"
    _write_raw(raw, "FEDFUNDS", [
        {"date": "2025-01-01", "value": "4.33", "realtime_start": "2025-02-01", "realtime_end": "9999-12-31"}
    ])
    df = raw_fred_json_to_frame(raw)
    assert list(df["series_id"]) == ["FEDFUNDS"]
    assert float(df.loc[0, "value"]) == 4.33
    assert str(df.loc[0, "timestamp"]) == "2025-01-01 00:00:00+00:00"
    # Plain FRED uses the observation timestamp as base availability.
    # Silver then adds macro_publication_lag, e.g. 1D by default.
    assert str(df.loc[0, "published_at"]) == "2025-01-01 00:00:00+00:00"
    assert str(df.loc[0, "realtime_start"]) == "2025-01-01 00:00:00+00:00"


def test_silver_merge_joins_macro_fred_causally_not_on_observation_date(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"
    date_token = "2025-01"
    kdir = bronze_root / "klines" / "BTCUSDT" / "1h" / "2025" / "01"
    kdir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2025-01-01 00:00", "2025-01-02 00:00", "2025-01-03 00:00"], utc=True),
        "symbol": ["BTCUSDT"] * 3,
        "open": [1.0, 2.0, 3.0],
        "high": [1.0, 2.0, 3.0],
        "low": [1.0, 2.0, 3.0],
        "close": [1.0, 2.0, 3.0],
        "close_time": pd.to_datetime(["2025-01-01 00:59", "2025-01-02 00:59", "2025-01-03 00:59"], utc=True),
    }).to_parquet(kdir / "klines_BTCUSDT_1h_2025-01.parquet", index=False)

    raw = tmp_path / "raw" / "FRED" / "FEDFUNDS" / "FRED_FEDFUNDS_2025.json"
    _write_raw(raw, "FEDFUNDS", [
        {"date": "2025-01-01", "value": "4.33", "realtime_start": "2026-05-05", "realtime_end": "2026-05-05"}
    ])
    write_fred_bronze([raw], bronze_root=bronze_root, date_token=date_token, overwrite=True)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=silver_root)
    result = engine.merge_symbol_period(
        "BTCUSDT", "1h", date_token, overwrite=True, fail_on_qa_error=False,
        qa_min_rows=1, macro_series=["FEDFUNDS"], macro_tolerance="10D", macro_publication_lag="1D",
    )
    out = pd.read_parquet(result.output_path)
    # Plain FRED observation Jan 1 becomes available Jan 2 with a 1D publication lag.
    assert pd.isna(out.loc[0, "macro_fedfunds_value"])
    assert out.loc[1, "macro_fedfunds_value"] == 4.33
    assert out.loc[2, "macro_fedfunds_value"] == 4.33
    assert (pd.to_numeric(out["macro_fedfunds_publication_age_seconds"], errors="coerce").dropna() >= 0).all()
