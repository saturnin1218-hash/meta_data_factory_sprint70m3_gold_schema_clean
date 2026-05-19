from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyarrow")

from meta_data_factory.normalization.deribit_silver_merge import DeribitSilverContextIntegrator


def test_sprint65_deribit_merge_is_pit_safe_and_casts_numeric(tmp_path: Path):
    base_root = tmp_path / "data_silver"
    deribit_root = tmp_path / "data_silver_deribit"
    out_root = tmp_path / "data_silver_deribit_merged"

    base_dir = base_root / "BTCUSDT" / "1h" / "2026" / "05"
    base_dir.mkdir(parents=True)
    base = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2026-05-12T11:00:00Z", "2026-05-12T12:00:00Z"], utc=True),
            "close": [80000.0, 81000.0],
        }
    )
    base.to_parquet(base_dir / "silver_merged_BTCUSDT_1h_2026-05.parquet", index=False)

    ctx_dir = deribit_root / "deribit" / "context" / "BTC" / "2026-05-12T112354Z"
    ctx_dir.mkdir(parents=True)
    ctx = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "available_at": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "source_timestamp": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "published_at": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "source": ["deribit"],
            "currency": ["BTC"],
            "deribit_options_put_call_oi_ratio": ["1.25"],
            "deribit_options_95p_105c_skew": [None],
            "deribit_options_call_105_mark_iv": ["42.5"],
            "deribit_options_atm_instrument": ["BTC-TEST"],
        }
    )
    ctx.to_parquet(ctx_dir / "silver_deribit_context_BTC_2026-05-12T112354Z.parquet", index=False)

    engine = DeribitSilverContextIntegrator(
        binance_silver_root=base_root,
        deribit_silver_root=deribit_root,
        output_root=out_root,
    )
    result = engine.merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2026-05",
        currency="BTC",
        tolerance="2H",
        overwrite=True,
    )
    assert result.matched_rows == 1
    assert result.negative_age_count == 0

    merged = pd.read_parquet(result.output_path)
    assert pd.isna(merged.loc[0, "deribit_available_at"])
    assert pd.notna(merged.loc[1, "deribit_available_at"])
    assert str(merged["deribit_options_put_call_oi_ratio"].dtype).startswith("float")
    assert str(merged["deribit_options_call_105_mark_iv"].dtype).startswith("float")

    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["merge_config"]["direction"] == "backward"
    assert manifest["merge_safety"]["negative_age_count"] == 0
    assert manifest["coverage_report"]["matched_rows"] == 1


def test_sprint65_forward_debug_matches_future_context_but_marks_not_pit_safe(tmp_path: Path):
    base_root = tmp_path / "data_silver"
    deribit_root = tmp_path / "data_silver_deribit"
    out_root = tmp_path / "data_silver_deribit_merged"

    base_dir = base_root / "BTCUSDT" / "1h" / "2026" / "05"
    base_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2026-05-11T23:00:00Z"], utc=True),
            "close": [80000.0],
        }
    ).to_parquet(base_dir / "silver_merged_BTCUSDT_1h_2026-05.parquet", index=False)

    ctx_dir = deribit_root / "deribit" / "context" / "BTC" / "2026-05-12T112354Z"
    ctx_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "available_at": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "source_timestamp": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "published_at": pd.to_datetime(["2026-05-12T11:24:00Z"], utc=True),
            "source": ["deribit"],
            "currency": ["BTC"],
            "deribit_options_put_call_oi_ratio": ["1.25"],
        }
    ).to_parquet(ctx_dir / "silver_deribit_context_BTC_2026-05-12T112354Z.parquet", index=False)

    engine = DeribitSilverContextIntegrator(
        binance_silver_root=base_root,
        deribit_silver_root=deribit_root,
        output_root=out_root,
    )
    result = engine.merge_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2026-05",
        currency="BTC",
        tolerance="30D",
        allow_forward_debug=True,
        overwrite=True,
    )
    assert result.matched_rows == 1
    assert result.negative_age_count == 1

    merged = pd.read_parquet(result.output_path)
    assert bool(merged.loc[0, "deribit_forward_debug_enabled"]) is True
    assert merged.loc[0, "deribit_context_age_seconds"] < 0

    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["merge_config"]["direction"] == "forward"
    assert manifest["merge_config"]["allow_forward_debug"] is True
    assert manifest["merge_safety"]["pit_safe"] is False
