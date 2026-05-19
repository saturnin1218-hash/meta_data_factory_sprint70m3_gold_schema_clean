import pandas as pd
import pytest

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError


def _engine(tmp_path=None):
    if tmp_path is None:
        return SilverMergeEngine(bronze_root="unused", silver_root="unused")
    return SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")


def _left(times):
    return pd.DataFrame({
        "timestamp": pd.to_datetime(times, utc=True),
        "symbol": ["BTCUSDT"] * len(times),
    })


def test_alfred_release_is_invisible_before_effective_available_at_and_visible_after():
    merger = _engine()
    left = _left([
        "2024-01-14 23:59:00",  # before published_at + 1D
        "2024-01-15 00:00:00",  # exactly at effective availability
        "2024-01-15 12:00:00",
    ])
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2023-12-01", tz="UTC")],
        "series_id": ["CPIAUCSL"],
        "value": [310.0],
        "published_at": [pd.Timestamp("2024-01-14 00:00:00", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-14 00:00:00", tz="UTC")],
        "vintage_date": [pd.Timestamp("2024-01-14 00:00:00", tz="UTC")],
        "availability_policy": ["ALFRED_VINTAGE_DATE"],
        "source": ["ALFRED"],
        "_macro_dataset": ["macroALFRED"],
    })

    out, _ = merger._merge_macro_fred_causal(left, macro, tolerance="370D", pit_as_of=None, publication_lag="1D")

    assert pd.isna(out.loc[0, "macro_cpiaucsl_value"])
    assert out.loc[1, "macro_cpiaucsl_value"] == 310.0
    assert out.loc[2, "macro_cpiaucsl_publication_age_seconds"] >= 0


def test_alfred_revision_does_not_contaminate_rows_before_revision_release():
    merger = _engine()
    left = _left(["2024-02-01 00:00:00", "2024-03-01 00:00:00"])
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2023-12-01", tz="UTC"), pd.Timestamp("2023-12-01", tz="UTC")],
        "series_id": ["CPIAUCSL", "CPIAUCSL"],
        "value": [100.0, 110.0],
        "published_at": [pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-02-15", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-02-15", tz="UTC")],
        "vintage_date": [pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-02-15", tz="UTC")],
        "revision_index": [0, 1],
        "is_revision": [False, True],
        "availability_policy": ["ALFRED_VINTAGE_DATE", "ALFRED_VINTAGE_DATE"],
        "source": ["ALFRED", "ALFRED"],
        "_macro_dataset": ["macroALFRED", "macroALFRED"],
    })

    out, _ = merger._merge_macro_fred_causal(left, macro, tolerance="370D", pit_as_of=None, publication_lag="0s")

    assert out.loc[0, "macro_cpiaucsl_value"] == 100.0
    assert out.loc[0, "macro_cpiaucsl_is_revision"] is False or out.loc[0, "macro_cpiaucsl_is_revision"] == False
    assert out.loc[1, "macro_cpiaucsl_value"] == 110.0
    assert out.loc[1, "macro_cpiaucsl_is_revision"] is True or out.loc[1, "macro_cpiaucsl_is_revision"] == True


def test_pit_as_of_blocks_future_macro_revision_even_for_later_market_rows():
    merger = _engine()
    left = _left(["2024-03-01 00:00:00"])
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2023-12-01", tz="UTC"), pd.Timestamp("2023-12-01", tz="UTC")],
        "series_id": ["CPIAUCSL", "CPIAUCSL"],
        "value": [100.0, 110.0],
        "published_at": [pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-02-15", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-02-15", tz="UTC")],
        "availability_policy": ["ALFRED_VINTAGE_DATE", "ALFRED_VINTAGE_DATE"],
        "source": ["ALFRED", "ALFRED"],
        "_macro_dataset": ["macroALFRED", "macroALFRED"],
    })

    out, _ = merger._merge_macro_fred_causal(
        left,
        macro,
        tolerance="370D",
        pit_as_of=pd.Timestamp("2024-02-01", tz="UTC"),
        publication_lag="0s",
    )

    assert out.loc[0, "macro_cpiaucsl_value"] == 100.0
    assert out.loc[0, "macro_cpiaucsl_published_at"] == pd.Timestamp("2024-01-15", tz="UTC")


def test_fred_proxy_series_respects_publication_lag_boundary():
    merger = _engine()
    left = _left([
        "2024-01-02 23:59:00",
        "2024-01-03 00:00:00",
    ])
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2024-01-02", tz="UTC")],
        "series_id": ["DGS10"],
        "value": [3.95],
        "published_at": [pd.Timestamp("2024-01-02", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-02", tz="UTC")],
        "availability_policy": ["FRED_OBSERVATION_DATE_PROXY"],
        "availability_quality": ["proxy_requires_lag"],
        "source": ["FRED"],
        "_macro_dataset": ["macroFRED"],
    })

    out, _ = merger._merge_macro_fred_causal(left, macro, tolerance="30D", pit_as_of=None, publication_lag="1D")

    assert pd.isna(out.loc[0, "macro_dgs10_value"])
    assert out.loc[1, "macro_dgs10_value"] == 3.95
    assert out.loc[1, "macro_dgs10_availability_policy"] == "FRED_OBSERVATION_DATE_PROXY"


def test_negative_macro_publication_lag_is_rejected():
    merger = _engine()
    left = _left(["2024-01-03 00:00:00"])
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2024-01-02", tz="UTC")],
        "series_id": ["DGS10"],
        "value": [3.95],
        "published_at": [pd.Timestamp("2024-01-02", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-02", tz="UTC")],
        "source": ["FRED"],
        "_macro_dataset": ["macroFRED"],
    })

    with pytest.raises(SilverMergeError, match="publication_lag négatif"):
        merger._merge_macro_fred_causal(left, macro, tolerance="30D", pit_as_of=None, publication_lag="-1D")


def test_macro_loader_drops_rows_not_yet_available_for_requested_month(tmp_path):
    pytest.importorskip("pyarrow")
    bronze_root = tmp_path / "bronze"
    d = bronze_root / "macroALFRED" / "GLOBAL" / "na" / "2024" / "01"
    d.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([
        {
            "timestamp": pd.Timestamp("2023-12-01", tz="UTC"),
            "series_id": "CPIAUCSL",
            "value": 100.0,
            "published_at": pd.Timestamp("2024-01-15", tz="UTC"),
            "available_at": pd.Timestamp("2024-01-15", tz="UTC"),
            "source": "ALFRED",
        },
        {
            "timestamp": pd.Timestamp("2024-01-01", tz="UTC"),
            "series_id": "CPIAUCSL",
            "value": 999.0,
            "published_at": pd.Timestamp("2024-02-15", tz="UTC"),
            "available_at": pd.Timestamp("2024-02-15", tz="UTC"),
            "source": "ALFRED",
        },
    ]).to_parquet(d / "macroALFRED_GLOBAL_2024-01.parquet", index=False)

    macro = _engine(tmp_path)._load_optional_macro_vintages(
        "2024-01",
        request_start=pd.Timestamp("2024-01-01", tz="UTC"),
        request_end=pd.Timestamp("2024-02-01", tz="UTC"),
        macro_series=["CPIAUCSL"],
        macro_dataset="macroALFRED",
    )

    assert set(macro["value"].astype(float)) == {100.0}
