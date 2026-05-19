from pathlib import Path

import pandas as pd

from meta_data_factory.sources.yfinance.bronze import raw_to_bronze_yfinance, validate_yfinance_bronze


def _sample_raw() -> pd.DataFrame:
    ts = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-02-01"], utc=True)
    return pd.DataFrame(
        {
            "timestamp": ts,
            "ticker": ["^GSPC", "^GSPC", "^GSPC"],
            "open": [1.0, 2.0, 3.0],
            "high": [2.0, 3.0, 4.0],
            "low": [0.5, 1.5, 2.5],
            "close": [1.5, 2.5, 3.5],
            "adj_close": [1.5, 2.5, 3.5],
            "volume": [100, 110, 120],
            "source": ["yfinance"] * 3,
            "dataset": ["market_ohlcv"] * 3,
            "interval": ["1d"] * 3,
            "fetched_at": [pd.Timestamp("2024-03-01", tz="UTC")] * 3,
            "published_at": ts,
            "available_at": ts + pd.Timedelta("1D"),
            "availability_policy": ["timestamp_plus_1D_conservative"] * 3,
            "revision_policy": ["latest_snapshot_non_vintage"] * 3,
        }
    )


def test_yfinance_bronze_validation_ok():
    qa = validate_yfinance_bronze(_sample_raw())
    assert qa["status"] in {"ok", "warning"}
    assert qa["duplicate_timestamp_count"] == 0
    assert qa["negative_price_count"] == 0


def test_yfinance_raw_to_bronze_monthly_manifest(tmp_path: Path):
    raw_path = tmp_path / "raw.parquet"
    _sample_raw().to_parquet(raw_path, index=False)

    results = raw_to_bronze_yfinance(raw_paths=[raw_path], bronze_root=tmp_path / "bronze", overwrite=True)

    assert len(results) == 2
    assert {r.date_token for r in results} == {"2024-01", "2024-02"}
    for result in results:
        assert Path(result.bronze_path).exists()
        assert Path(result.manifest_path).exists()
        assert result.qa_status in {"ok", "warning"}
