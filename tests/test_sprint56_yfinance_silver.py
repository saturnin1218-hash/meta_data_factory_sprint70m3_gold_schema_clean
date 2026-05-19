import json
import pandas as pd

from meta_data_factory.normalization.yfinance_silver import YFinanceSilverIntegrator


def test_yfinance_silver_merge_is_causal(tmp_path):
    silver_root = tmp_path / "data_silver"
    yf_root = tmp_path / "data_raw"
    out_root = tmp_path / "data_silver_yfinance"

    base_dir = silver_root / "BTCUSDT" / "1h" / "2024" / "01"
    base_dir.mkdir(parents=True)
    base = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 12:00Z", "2024-01-02 12:00Z", "2024-01-03 12:00Z"], utc=True),
        "symbol": ["BTCUSDT"] * 3,
        "close": [100.0, 101.0, 102.0],
    })
    base.to_parquet(base_dir / "silver_merged_BTCUSDT_1h_2024-01.parquet", index=False)

    yf_dir = yf_root / "yfinance" / "_GSPC" / "1d" / "2024-01-01_2024-01-04_exclusive"
    yf_dir.mkdir(parents=True)
    yf = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01", "2024-01-02"], utc=True),
        "ticker": ["^GSPC", "^GSPC"],
        "open": [10.0, 20.0],
        "high": [11.0, 21.0],
        "low": [9.0, 19.0],
        "close": [10.5, 20.5],
        "adj_close": [10.5, 20.5],
        "volume": [1000, 2000],
        "source": ["yfinance", "yfinance"],
        "dataset": ["market_ohlcv", "market_ohlcv"],
        "interval": ["1d", "1d"],
        "fetched_at": pd.to_datetime(["2024-01-04", "2024-01-04"], utc=True),
        "published_at": pd.to_datetime(["2024-01-01", "2024-01-02"], utc=True),
        "available_at": pd.to_datetime(["2024-01-02", "2024-01-03"], utc=True),
        "availability_policy": ["timestamp_plus_1D_conservative"] * 2,
        "revision_policy": ["latest_snapshot_non_vintage"] * 2,
    })
    yf.to_parquet(yf_dir / "yfinance__GSPC_1d_2024-01-01_2024-01-04_exclusive.parquet", index=False)

    result = YFinanceSilverIntegrator(
        binance_silver_root=silver_root,
        yfinance_root=yf_root,
        output_root=out_root,
    ).merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        tickers=["^GSPC"],
        overwrite=True,
    )

    assert result.negative_age_count == 0
    out = pd.read_parquet(result.output_path)
    assert pd.isna(out.loc[0, "yf_gspc_close"])
    assert out.loc[1, "yf_gspc_close"] == 10.5
    assert out.loc[2, "yf_gspc_close"] == 20.5
    assert (out["yf_gspc_age_seconds"].dropna() >= 0).all()
    meta = json.loads(open(result.manifest_path, encoding="utf-8").read())
    assert meta["diagnostics"]["negative_age_count"] == 0
