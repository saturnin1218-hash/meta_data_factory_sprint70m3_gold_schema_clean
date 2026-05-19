from pathlib import Path

import pandas as pd
import pytest


def test_sprint70h_aggtrades_pandas_partitioned_fallback_no_monthwide_concat(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("pyarrow")
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    bronze = tmp_path / "bronze"
    d = bronze / "aggTrades" / "BTCUSDT" / "na" / "2024" / "02"
    d.mkdir(parents=True)
    for day in ["01", "02"]:
        ts = pd.date_range(f"2024-02-{day} 00:00:00", periods=4, freq="15min", tz="UTC")
        pd.DataFrame({
            "timestamp": ts,
            "symbol": ["BTCUSDT"] * 4,
            "price": [100.0, 101.0, 102.0, 103.0],
            "quantity": [1.0, 2.0, 3.0, 4.0],
            "notional": [100.0, 202.0, 306.0, 412.0],
            "aggressor_side": ["buy", "sell", "buy", "sell"],
        }).to_parquet(d / f"aggTrades_BTCUSDT_2024-02-{day}.parquet", index=False)

    engine = SilverMergeEngine(bronze_root=bronze, silver_root=tmp_path / "silver")

    def forbidden(*args, **kwargs):  # pragma: no cover - should never run
        raise AssertionError("month-wide _load_partitioned_dataset must not be used for aggTrades fallback")

    monkeypatch.setattr(engine, "_load_partitioned_dataset", forbidden)
    out = engine._load_optional_aggtrades_pandas_partitioned(
        "BTCUSDT", "2024-02", "1h", pd.Timestamp("2024-02-01", tz="UTC"), pd.Timestamp("2024-03-01", tz="UTC")
    )
    assert out is not None
    assert len(out) == 2
    assert int(out["agg_trade_count"].sum()) == 8
    assert float(out["agg_volume"].sum()) == pytest.approx(20.0)


def test_sprint70h_bookticker_pandas_partitioned_fallback_no_monthwide_concat(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("pyarrow")
    from meta_data_factory.normalization.silver_merge import SilverMergeEngine

    bronze = tmp_path / "bronze"
    d = bronze / "bookTicker" / "BTCUSDT" / "na" / "2024" / "02"
    d.mkdir(parents=True)
    for day in ["01", "02"]:
        ts = pd.date_range(f"2024-02-{day} 00:00:00", periods=3, freq="20min", tz="UTC")
        pd.DataFrame({
            "timestamp": ts,
            "symbol": ["BTCUSDT"] * 3,
            "best_bid_price": [100.0, 101.0, 102.0],
            "best_bid_qty": [1.0, 1.1, 1.2],
            "best_ask_price": [100.5, 101.5, 102.5],
            "best_ask_qty": [1.4, 1.5, 1.6],
        }).to_parquet(d / f"bookTicker_BTCUSDT_2024-02-{day}.parquet", index=False)

    engine = SilverMergeEngine(bronze_root=bronze, silver_root=tmp_path / "silver")

    def forbidden(*args, **kwargs):  # pragma: no cover - should never run
        raise AssertionError("month-wide _load_partitioned_dataset must not be used for bookTicker fallback")

    monkeypatch.setattr(engine, "_load_partitioned_dataset", forbidden)
    out = engine._load_optional_bookticker_pandas_partitioned(
        "BTCUSDT", "2024-02", "1h", pd.Timestamp("2024-02-01", tz="UTC"), pd.Timestamp("2024-03-01", tz="UTC")
    )
    assert out is not None
    assert len(out) == 2
    assert int(out["book_update_count"].sum()) == 6
