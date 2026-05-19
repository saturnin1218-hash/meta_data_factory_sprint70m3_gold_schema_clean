from __future__ import annotations

from pathlib import Path
import json

import pandas as pd

from meta_data_factory.sources.deribit.options_history import build_deribit_options_hourly_features


def test_sprint70i_deribit_options_v2_required_aliases_gamma_flow_oi(tmp_path: Path):
    trades_path = tmp_path / "trades_v2.parquet"
    ts0 = int(pd.Timestamp("2024-01-01T00:10:00Z").timestamp() * 1000)
    ts1 = int(pd.Timestamp("2024-01-01T00:20:00Z").timestamp() * 1000)
    pd.DataFrame(
        {
            "trade_id": ["c1", "p1"],
            "timestamp": [ts0, ts1],
            "price": [0.10, 0.20],
            "iv": [60.0, 75.0],
            "index_price": [40000.0, 40000.0],
            "direction": ["buy", "sell"],
            "contracts": [2.0, 1.0],
            "instrument_name": ["BTC-26JAN24-40000-C", "BTC-26JAN24-38000-P"],
            "open_interest": [101.0, 103.0],
        }
    ).to_parquet(trades_path, index=False)

    res = build_deribit_options_hourly_features(
        [trades_path],
        currency="BTC",
        start="2024-01-01",
        end="2024-01-01T03:00:00Z",
        output_root=tmp_path / "silver_opts",
        ffill_limit_hours=2,
        overwrite=True,
    )
    df = pd.read_parquet(res.output_path)
    first = df.iloc[0]
    required = [
        "deribit_opt_atm_iv",
        "deribit_opt_skew",
        "deribit_opt_gamma",
        "deribit_opt_put_call_ratio",
        "deribit_opt_flow",
        "deribit_opt_oi",
    ]
    for col in required:
        assert col in df.columns
    assert pd.notna(first["deribit_opt_gamma"])
    assert first["deribit_opt_gamma"] > 0
    assert first["deribit_opt_flow"] == (0.10 * 40000.0 * 2.0) - (0.20 * 40000.0 * 1.0)
    assert first["deribit_opt_oi"] == 103.0
    assert df.iloc[1]["deribit_opt_oi"] == 103.0

    manifest = json.loads(Path(res.manifest_path).read_text(encoding="utf-8"))
    assert manifest["schema_version"] == "deribit_options_history_features_v2"
    assert manifest["v2_features"]["required_aliases"] == required
    assert manifest["merge_safety"]["pit_safe"] is True
    assert manifest["feature_lineage"]["deribit_opt_gamma"]["pit_policy"] == "bar-close backward-only"
