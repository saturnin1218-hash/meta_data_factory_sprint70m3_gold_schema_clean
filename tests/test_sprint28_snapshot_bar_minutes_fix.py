import pandas as pd
from pathlib import Path

from meta_data_factory.sources.binance.cm_snapshot_multicontract import (
    aggregate_multicontract_snapshot,
    _infer_snapshot_contract_symbol_from_path,
)


def test_binance_15m_interval_is_minutes_not_month_end():
    df = pd.DataFrame({
        "timestamp": pd.to_datetime([
            "2024-10-01T00:50:00Z",
            "2024-10-01T01:04:00Z",
            "2024-10-01T01:16:00Z",
        ], utc=True),
        "side": ["BUY", "SELL", "BUY"],
        "_contract_is_perp": [True, True, True],
        "_contract_symbol": ["ETHUSD_PERP"] * 3,
        "event_notional": [100.0, 200.0, 300.0],
    })
    out = aggregate_multicontract_snapshot(df, bar_size="15m")
    assert len(out) >= 3
    assert out["timestamp"].max() < pd.Timestamp("2024-10-02", tz="UTC")
    assert out["liq_event_count_total"].sum() == 3
    assert out["liq_notional_total"].sum() == 600.0


def test_snapshot_contract_symbol_extracted_from_hyphen_filename():
    assert _infer_snapshot_contract_symbol_from_path(
        Path("ETHUSD_PERP-liquidationSnapshot-2024-10-02.zip"),
        "PERPliquidationSnapshot",
    ) == "ETHUSD_PERP"
