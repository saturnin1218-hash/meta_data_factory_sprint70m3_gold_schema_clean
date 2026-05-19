from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyarrow")

from meta_data_factory.sources.deribit import build_deribit_silver_context


def test_deribit_silver_context_builds_aggregated_features(tmp_path: Path):
    bronze_root = tmp_path / "bronze"
    token = "2026-05-12T112354Z"
    fut_dir = bronze_root / "deribit" / "futures_snapshot" / "BTC" / token
    opt_dir = bronze_root / "deribit" / "options_snapshot" / "BTC" / token
    fut_dir.mkdir(parents=True)
    opt_dir.mkdir(parents=True)
    ts = pd.Timestamp("2026-05-12T11:23:54Z")
    avail = pd.Timestamp("2026-05-12T11:23:55Z")
    futures = pd.DataFrame([
        {"timestamp": ts, "available_at": avail, "instrument_name": "BTC-PERPETUAL", "mark_price": 100.0, "index_price": 99.0, "basis": 1.0, "basis_pct": 1/99, "open_interest": 1000.0, "volume": 10.0, "volume_usd": 10000.0, "bid_ask_spread": 1.0, "bid_ask_spread_pct": 0.01},
        {"timestamp": ts, "available_at": avail, "instrument_name": "BTC-30MAY26", "mark_price": 101.0, "index_price": 99.0, "basis": 2.0, "basis_pct": 2/99, "open_interest": 500.0, "volume": 1.0, "volume_usd": 1000.0, "bid_ask_spread": 2.0, "bid_ask_spread_pct": 0.02},
    ])
    options = pd.DataFrame([
        {"timestamp": ts, "available_at": avail, "instrument_name": "BTC-30MAY26-95000-P", "option_type": "put", "strike": 95.0, "underlying_price": 100.0, "expiration_timestamp": pd.Timestamp("2026-05-30T08:00:00Z"), "mark_iv": 70.0, "bid_iv": 65.0, "ask_iv": 75.0, "delta": -0.25, "gamma": 0.01, "vega": 2.0, "theta": -1.0, "open_interest": 4.0, "volume_usd": 100.0, "moneyness": 0.95},
        {"timestamp": ts, "available_at": avail, "instrument_name": "BTC-30MAY26-100000-C", "option_type": "call", "strike": 100.0, "underlying_price": 100.0, "expiration_timestamp": pd.Timestamp("2026-05-30T08:00:00Z"), "mark_iv": 60.0, "bid_iv": 55.0, "ask_iv": 65.0, "delta": 0.5, "gamma": 0.02, "vega": 3.0, "theta": -2.0, "open_interest": 6.0, "volume_usd": 200.0, "moneyness": 1.0},
        {"timestamp": ts, "available_at": avail, "instrument_name": "BTC-30MAY26-105000-C", "option_type": "call", "strike": 105.0, "underlying_price": 100.0, "expiration_timestamp": pd.Timestamp("2026-05-30T08:00:00Z"), "mark_iv": 55.0, "bid_iv": 50.0, "ask_iv": 60.0, "delta": 0.3, "gamma": 0.03, "vega": 4.0, "theta": -3.0, "open_interest": 2.0, "volume_usd": 50.0, "moneyness": 1.05},
        {"timestamp": ts, "available_at": avail, "instrument_name": "BAD-IV", "option_type": "call", "strike": 120.0, "underlying_price": 100.0, "expiration_timestamp": pd.Timestamp("2026-05-30T08:00:00Z"), "mark_iv": 999.0, "bid_iv": 0.0, "ask_iv": 999.0, "delta": 0.1, "gamma": 0.0, "vega": 0.0, "theta": 0.0, "open_interest": 100.0, "volume_usd": 0.0, "moneyness": 1.2},
    ])
    futures.to_parquet(fut_dir / "f.parquet", index=False)
    options.to_parquet(opt_dir / "o.parquet", index=False)

    result = build_deribit_silver_context(currency="BTC", bronze_root=bronze_root, output_root=tmp_path / "silver", date_token=token, overwrite=True)
    out = pd.read_parquet(result.output_path)
    assert result.qa_status == "ok"
    assert out.loc[0, "deribit_perp_mark_price"] == 100.0
    assert out.loc[0, "deribit_options_contract_count_valid"] == 3
    assert out.loc[0, "deribit_options_contract_count_liquid"] == 3
    assert out.loc[0, "deribit_options_put_call_oi_ratio"] == 0.5
    assert out.loc[0, "deribit_options_atm_mark_iv"] == 60.0
    assert out.loc[0, "deribit_options_95p_105c_skew"] == 15.0
    manifest = json.loads(Path(result.manifest_path).read_text())
    assert manifest["schema_version"] == "deribit_silver_context_v1"
    assert manifest["merge_safety"]["negative_age_count"] == 0
