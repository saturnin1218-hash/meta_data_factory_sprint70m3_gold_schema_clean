import pandas as pd
import pytest

from meta_data_factory.normalization.silver_merge import SilverMergeEngine
from meta_data_factory.cli import _route_macro_series_for_source


class Args:
    macro_source = "AUTO"
    macro_series = ["CPIAUCSL", "UNRATE", "FEDFUNDS", "DGS10", "DGS2", "VIXCLS", "SP500", "M2SL"]
    macro_alfred_series = None
    macro_fred_series = None


def test_auto_macro_routing_splits_alfred_and_fred_series():
    alfred, fred, routing = _route_macro_series_for_source(Args())
    assert alfred == ["CPIAUCSL", "UNRATE", "FEDFUNDS", "M2SL"]
    assert fred == ["DGS10", "DGS2", "VIXCLS", "SP500"]
    assert routing["CPIAUCSL"] == "ALFRED"
    assert routing["DGS10"] == "FRED"
    assert routing["M2SL"] == "ALFRED"


def test_silver_loads_macro_alfred_and_fred_in_auto_mode(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    date_token = "2024-01"
    for dataset, rows in {
        "macroALFRED": [
            {"timestamp": pd.Timestamp("2023-12-01", tz="UTC"), "series_id": "CPIAUCSL", "value": 307.917, "published_at": pd.Timestamp("2023-12-13", tz="UTC"), "source": "ALFRED"},
        ],
        "macroFRED": [
            {"timestamp": pd.Timestamp("2024-01-02", tz="UTC"), "series_id": "DGS10", "value": 3.95, "published_at": pd.Timestamp("2024-01-02", tz="UTC"), "source": "FRED"},
        ],
    }.items():
        d = bronze_root / dataset / "GLOBAL" / "na" / "2024" / "01"
        d.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_parquet(d / f"{dataset}_GLOBAL_2024-01.parquet", index=False)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=tmp_path / "silver")
    macro = engine._load_optional_macro_vintages(
        date_token,
        request_start=pd.Timestamp("2024-01-01", tz="UTC"),
        request_end=pd.Timestamp("2024-02-01", tz="UTC"),
        macro_series=["CPIAUCSL", "DGS10"],
        macro_dataset="auto",
    )
    assert set(macro["series_id"]) == {"CPIAUCSL", "DGS10"}
    assert set(macro["_macro_dataset"]) == {"macroALFRED", "macroFRED"}

    left = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 00:00", "2024-01-03 00:00"], utc=True),
        "symbol": ["BTCUSDT", "BTCUSDT"],
    })
    out, diag = engine._merge_macro_fred_causal(left, macro, tolerance="370D", pit_as_of=None, publication_lag="1D")
    assert "macro_cpiaucsl_value" in out.columns
    assert "macro_dgs10_value" in out.columns
    assert out.loc[0, "macro_cpiaucsl_value"] == 307.917
    assert pd.isna(out.loc[0, "macro_dgs10_value"])
    assert out.loc[1, "macro_dgs10_value"] == 3.95
    assert diag["dataset"] == "macroALFRED+macroFRED"


def test_strict_macro_rejects_revised_series_forced_to_fred():
    class FredArgs:
        macro_source = "FRED"
        macro_series = ["CPIAUCSL"]
        macro_alfred_series = None
        macro_fred_series = None
        allow_fred_revised_proxy = False

    from meta_data_factory.sources.macro.fred import MacroFredError
    with pytest.raises(MacroFredError):
        _route_macro_series_for_source(FredArgs())


def test_macro_dataset_auto_is_case_insensitive(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    d = bronze_root / "macroFRED" / "GLOBAL" / "na" / "2024" / "01"
    d.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([{
        "timestamp": pd.Timestamp("2024-01-02", tz="UTC"),
        "series_id": "DGS10",
        "value": 3.95,
        "published_at": pd.Timestamp("2024-01-02", tz="UTC"),
        "available_at": pd.Timestamp("2024-01-02", tz="UTC"),
        "availability_policy": "FRED_OBSERVATION_DATE_PROXY",
        "source": "FRED",
    }]).to_parquet(d / "macroFRED_GLOBAL_2024-01.parquet", index=False)
    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=tmp_path / "silver")
    macro = engine._load_optional_macro_vintages(
        "2024-01",
        request_start=pd.Timestamp("2024-01-01", tz="UTC"),
        request_end=pd.Timestamp("2024-02-01", tz="UTC"),
        macro_series=["DGS10"],
        macro_dataset="AUTO",
    )
    assert set(macro["series_id"]) == {"DGS10"}
