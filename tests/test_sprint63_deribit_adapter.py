from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.deribit.adapter import (
    normalize_deribit_raw_payload,
    validate_deribit_bronze,
    write_deribit_bronze,
)


def _sample_payload(dataset="options_snapshot"):
    return {
        "source": "deribit",
        "storage_layer": "raw",
        "schema_version": "deribit_raw_snapshot_v1",
        "dataset": dataset,
        "currency": "BTC",
        "kind": "option" if dataset == "options_snapshot" else "future",
        "date_token": "2026-05-12T070000Z",
        "fetched_at": "2026-05-12T07:00:00+00:00",
        "available_at": "2026-05-12T07:00:00+00:00",
        "instruments": [
            {
                "instrument_name": "BTC-12MAY26-81000-C" if dataset == "options_snapshot" else "BTC-12MAY26",
                "kind": "option" if dataset == "options_snapshot" else "future",
                "instrument_id": 123,
                "strike": 81000.0 if dataset == "options_snapshot" else None,
                "option_type": "call" if dataset == "options_snapshot" else None,
                "expiration_timestamp": 1778572800000,
                "creation_timestamp": 1778400000000,
                "base_currency": "BTC",
                "quote_currency": "USD",
                "settlement_currency": "BTC",
                "contract_size": 1.0,
                "tick_size": 0.0001,
                "is_active": True,
                "state": "open",
            }
        ],
        "snapshots": [
            {
                "instrument_name": "BTC-12MAY26-81000-C" if dataset == "options_snapshot" else "BTC-12MAY26",
                "result": {
                    "timestamp": 1778569706929,
                    "state": "open",
                    "stats": {"volume": 76.3, "volume_usd": 29452.98, "volume_notional": 29452.98},
                    "greeks": {"delta": 0.33418, "gamma": 0.00182, "vega": 2.92924, "theta": -36.39934, "rho": 0.02671},
                    "instrument_name": "BTC-12MAY26-81000-C" if dataset == "options_snapshot" else "BTC-12MAY26",
                    "change_id": 1,
                    "index_price": 80914.02,
                    "underlying_price": 80914.02 if dataset == "options_snapshot" else None,
                    "underlying_index": "index_price" if dataset == "options_snapshot" else None,
                    "bids": [[0.0003, 11.7]] if dataset == "options_snapshot" else [[80722.5, 1880.0]],
                    "asks": [[0.0007, 17.8]] if dataset == "options_snapshot" else [[81000.0, 6560.0]],
                    "last_price": 0.0005 if dataset == "options_snapshot" else 81000.0,
                    "open_interest": 271.5 if dataset == "options_snapshot" else 133700,
                    "mark_price": 0.0005 if dataset == "options_snapshot" else 80972.52,
                    "best_ask_price": 0.0007 if dataset == "options_snapshot" else 81000.0,
                    "best_bid_price": 0.0003 if dataset == "options_snapshot" else 80722.5,
                    "mark_iv": 24.85 if dataset == "options_snapshot" else None,
                    "bid_iv": 17.83 if dataset == "options_snapshot" else None,
                    "ask_iv": 29.07 if dataset == "options_snapshot" else None,
                },
            }
        ],
        "errors": [],
    }


def test_deribit_options_normalization_computes_core_features():
    df = normalize_deribit_raw_payload(_sample_payload("options_snapshot"))
    assert len(df) == 1
    row = df.iloc[0]
    assert row["dataset"] == "options_snapshot"
    assert row["mark_iv"] == 24.85
    assert row["delta"] == 0.33418
    assert row["iv_spread"] == 29.07 - 17.83
    assert 0.99 < row["moneyness"] < 1.02
    assert pd.notna(row["available_at"])


def test_deribit_futures_normalization_computes_basis():
    df = normalize_deribit_raw_payload(_sample_payload("futures_snapshot"))
    assert len(df) == 1
    row = df.iloc[0]
    assert row["dataset"] == "futures_snapshot"
    assert round(row["basis"], 2) == round(80972.52 - 80914.02, 2)
    assert row["open_interest"] == 133700
    qa = validate_deribit_bronze(df, dataset="futures_snapshot")
    assert qa["status"] == "ok"


def test_write_deribit_bronze_outputs_manifest(tmp_path: Path):
    pytest.importorskip("pyarrow")
    raw = tmp_path / "raw.json"
    raw.write_text(json.dumps(_sample_payload("options_snapshot")), encoding="utf-8")
    results = write_deribit_bronze([raw], bronze_root=tmp_path / "bronze", fail_on_qa_error=True)
    assert len(results) == 1
    result = results[0]
    assert Path(result.output_path).exists()
    assert Path(result.manifest_path).exists()
    meta = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert meta["source"] == "deribit"
    assert meta["schema_version"] == "deribit_bronze_snapshot_v1"
    assert meta["qa"]["status"] == "ok"
