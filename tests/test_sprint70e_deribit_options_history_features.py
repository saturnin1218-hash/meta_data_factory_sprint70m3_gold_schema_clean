from __future__ import annotations

from pathlib import Path

import pandas as pd

from meta_data_factory.sources.deribit.options_history import (
    build_deribit_options_hourly_features,
    merge_deribit_options_features,
)


def _sample_trades(path: Path) -> None:
    df = pd.DataFrame(
        {
            "trade_id": ["t1", "t2", "t3"],
            "timestamp": [
                int(pd.Timestamp("2024-01-01T00:10:00Z").timestamp() * 1000),
                int(pd.Timestamp("2024-01-01T00:20:00Z").timestamp() * 1000),
                int(pd.Timestamp("2024-01-01T04:15:00Z").timestamp() * 1000),
            ],
            "price": [0.10, 0.20, 0.15],
            "iv": [60.0, 70.0, 80.0],
            "index_price": [40000.0, 40000.0, 41000.0],
            "direction": ["buy", "sell", "buy"],
            "contracts": [1.0, 2.0, 3.0],
            "instrument_name": ["BTC-26JAN24-40000-C", "BTC-26JAN24-38000-P", "BTC-26JAN24-41000-C"],
            "option_type": ["call", "put", "call"],
            "strike": [40000.0, 38000.0, 41000.0],
            "ttm_days": [25.0, 25.0, 25.0],
            "moneyness_strike_over_index": [1.0, 0.95, 1.0],
            "block_trade_id": [None, "b1", None],
            "combo_trade_id": [None, None, None],
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def test_sprint70e_options_hourly_no_trade_nan_and_limited_ffill(tmp_path: Path):
    trades_path = tmp_path / "trades.parquet"
    _sample_trades(trades_path)
    res = build_deribit_options_hourly_features(
        [trades_path],
        currency="BTC",
        start="2024-01-01",
        end="2024-01-01T05:00:00Z",
        output_root=tmp_path / "silver_opts",
        ffill_limit_hours=2,
        overwrite=True,
    )
    df = pd.read_parquet(res.output_path)
    assert len(df) == 5
    # 00:00-01:00 bar is available at 01:00 and has two trades.
    first = df.iloc[0]
    assert first["timestamp"] == pd.Timestamp("2024-01-01T01:00:00Z")
    assert first["deribit_opt_trade_count"] == 2
    assert first["deribit_opt_contracts"] == 3.0
    assert pd.notna(first["deribit_opt_atm_iv_observed"])
    # 01:00-02:00 has no trades: counts are zero, observed IV is NaN, ffill is allowed from past only.
    no_trade = df.iloc[1]
    assert no_trade["deribit_opt_trade_count"] == 0
    assert no_trade["deribit_opt_contracts"] == 0
    assert pd.isna(no_trade["deribit_opt_atm_iv_observed"])
    assert no_trade["deribit_opt_atm_iv_ffill_2h"] == first["deribit_opt_atm_iv_observed"]
    assert no_trade["deribit_opt_atm_iv_age_hours"] == 1.0
    assert not bool(no_trade["deribit_opt_atm_iv_is_stale"])
    # After the 2h limit, stale features must not be blindly forward-filled.
    stale = df.iloc[3]
    assert pd.isna(stale["deribit_opt_atm_iv_ffill_2h"])
    assert bool(stale["deribit_opt_atm_iv_is_stale"])


def test_sprint70e_options_merge_is_pit_safe_exact_available_at(tmp_path: Path):
    trades_path = tmp_path / "trades.parquet"
    _sample_trades(trades_path)
    feat = build_deribit_options_hourly_features(
        [trades_path],
        currency="BTC",
        start="2024-01-01",
        end="2024-01-01T03:00:00Z",
        output_root=tmp_path / "silver_opts",
        ffill_limit_hours=2,
        overwrite=True,
    )
    base_dir = tmp_path / "base" / "BTCUSDT" / "1h" / "2024" / "01"
    base_dir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01T01:00:00Z", "2024-01-01T02:00:00Z"], utc=True),
        "close": [40000.0, 40100.0],
    }).to_parquet(base_dir / "silver_merged_BTCUSDT_1h_2024-01.parquet", index=False)
    merged = merge_deribit_options_features(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        base_silver_root=tmp_path / "base",
        options_silver_path=feat.output_path,
        output_root=tmp_path / "merged",
        tolerance="0s",
        overwrite=True,
    )
    out = pd.read_parquet(merged.output_path)
    assert merged.negative_age_count == 0
    assert merged.matched_rows == 2
    assert out.loc[0, "deribit_opt_trade_count"] == 2
    assert out.loc[1, "deribit_opt_trade_count"] == 0
