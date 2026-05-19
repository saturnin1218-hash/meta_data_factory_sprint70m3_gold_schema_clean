import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.macro.fred import raw_fred_json_to_frame
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_alfred_wide_parser_drops_blank_future_vintage_cells(tmp_path):
    raw = tmp_path / "ALFRED_CPIAUCSL.json"
    raw.write_text(json.dumps({
        "_request": {"series_id": "CPIAUCSL"},
        "_source_name": "ALFRED",
        "observations": [
            {"date": "2023-11-01", "CPIAUCSL_20231213": "307.051"},
            {"date": "2023-12-01", "CPIAUCSL_20231213": "."},
        ],
    }), encoding="utf-8")
    df = raw_fred_json_to_frame(raw)
    assert len(df) == 1
    assert df.iloc[0]["timestamp"] == pd.Timestamp("2023-11-01", tz="UTC")
    assert df.iloc[0]["published_at"] == pd.Timestamp("2023-12-13", tz="UTC")
    assert float(df.iloc[0]["value"]) == 307.051


def test_macro_merge_does_not_let_null_latest_observation_mask_previous_known_value():
    left = pd.DataFrame({"timestamp": pd.date_range("2024-01-01", periods=3, freq="h", tz="UTC"), "symbol": "BTCUSDT"})
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2023-11-01", tz="UTC"), pd.Timestamp("2023-12-01", tz="UTC")],
        "series_id": ["CPIAUCSL", "CPIAUCSL"],
        "value": [307.051, pd.NA],
        "published_at": [pd.Timestamp("2023-12-13", tz="UTC"), pd.Timestamp("2023-12-13", tz="UTC")],
        "source": ["ALFRED", "ALFRED"],
        "_macro_dataset": ["macroALFRED", "macroALFRED"],
    })
    merger = SilverMergeEngine(bronze_root="unused", silver_root="unused")
    out, diag = merger._merge_macro_fred_causal(left, macro, tolerance=None, pit_as_of=None, publication_lag="1D")
    assert out["macro_cpiaucsl_value"].notna().all()
    assert set(out["macro_cpiaucsl_value"].astype(float)) == {307.051}
    assert diag["series"]["CPIAUCSL"]["coverage"] == 1.0
