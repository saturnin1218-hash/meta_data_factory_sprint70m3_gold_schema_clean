from pathlib import Path

import pandas as pd
import pytest


def test_sprint45_silver_engine_exposes_memory_guard(tmp_path: Path) -> None:
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError

    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    engine.max_memory_percent = -1.0
    with pytest.raises(SilverMergeError):
        engine._memory_guard("unit-test")


def test_sprint45_bookticker_polars_partition_by_partition(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    bronze_root = tmp_path / "bronze"
    d = bronze_root / "bookTicker" / "BTCUSDT" / "na" / "2024" / "02"
    d.mkdir(parents=True)
    # Two daily partitions with one event each hour. The loader should aggregate
    # each partition independently and return bar-level rows without materializing
    # a month-wide event concat.
    for day in ["01", "02"]:
        ts = pd.date_range(f"2024-02-{day} 00:00:00", periods=3, freq="1h", tz="UTC")
        df = pd.DataFrame({
            "timestamp": ts,
            "symbol": ["BTCUSDT"] * len(ts),
            "best_bid_price": [42000.0, 42001.0, 42002.0],
            "best_bid_qty": [1.0, 1.1, 1.2],
            "best_ask_price": [42000.5, 42001.5, 42002.5],
            "best_ask_qty": [1.4, 1.5, 1.6],
        })
        df.to_parquet(d / f"bookTicker_BTCUSDT_2024-02-{day}.parquet", index=False)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=tmp_path / "silver", parquet_engine="polars")
    out = engine._load_optional_bookticker_polars(
        "BTCUSDT",
        "2024-02",
        "1h",
        pd.Timestamp("2024-02-01", tz="UTC"),
        pd.Timestamp("2024-03-01", tz="UTC"),
    )
    assert out is not None
    assert len(out) == 6
    assert "book_update_count" in out.columns
    assert int(out["book_update_count"].sum()) == 6


def test_sprint45_aggtrades_polars_partition_by_partition(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    bronze_root = tmp_path / "bronze"
    d = bronze_root / "aggTrades" / "BTCUSDT" / "na" / "2024" / "02"
    d.mkdir(parents=True)
    for day in ["01", "02"]:
        ts = pd.date_range(f"2024-02-{day} 00:00:00", periods=4, freq="15min", tz="UTC")
        df = pd.DataFrame({
            "timestamp": ts,
            "symbol": ["BTCUSDT"] * len(ts),
            "price": [42000.0, 42001.0, 42002.0, 42003.0],
            "quantity": [1.0, 2.0, 3.0, 4.0],
            "notional": [42000.0, 84002.0, 126006.0, 168012.0],
            "aggressor_side": ["buy", "sell", "buy", "sell"],
        })
        df.to_parquet(d / f"aggTrades_BTCUSDT_2024-02-{day}.parquet", index=False)

    engine = SilverMergeEngine(bronze_root=bronze_root, silver_root=tmp_path / "silver", parquet_engine="polars", aggtrades_engine="polars")
    out = engine._load_optional_aggtrades_polars(
        "BTCUSDT",
        "2024-02",
        "1h",
        pd.Timestamp("2024-02-01", tz="UTC"),
        pd.Timestamp("2024-03-01", tz="UTC"),
    )
    assert out is not None
    assert len(out) == 2
    assert int(out["agg_trade_count"].sum()) == 8
    assert ((out["agg_buy_trade_count"] + out["agg_sell_trade_count"]) == out["agg_trade_count"]).all()
