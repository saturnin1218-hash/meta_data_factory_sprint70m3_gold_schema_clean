from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytestmark = pytest.mark.unit

from meta_data_factory.sources.defillama import fetch_defillama_dataset, write_defillama_bronze


class _FakeResponse:
    status_code = 200
    text = "OK"

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload

    def get(self, url, params=None, timeout=None):
        return _FakeResponse(self.payload)


def test_stablecoins_bronze_accepts_defillama_list_of_dict_rows(tmp_path: Path):
    pytest.importorskip("pyarrow")
    payload = [
        {"date": 1704067200, "totalCirculatingUSD": {"peggedUSD": 100.0}, "totalCirculating": {"peggedUSD": 101.0}},
        {"date": 1704153600, "totalCirculatingUSD": {"peggedUSD": 110.0}, "totalCirculating": {"peggedUSD": 111.0}},
    ]
    raw = fetch_defillama_dataset("stablecoins", start="2024-01-01", end="2024-01-03", raw_root=tmp_path / "raw", session=_FakeSession(payload))
    bronze = write_defillama_bronze([raw.raw_path], bronze_root=tmp_path / "bronze", start="2024-01-01", end="2024-01-03")
    df = pd.read_parquet(bronze.output_path)
    assert bronze.row_count == 2
    assert "stablecoin_total_supply_usd" in df.columns
    assert df["stablecoin_total_supply_usd"].tolist() == [100.0, 110.0]


def test_stablecoins_bronze_accepts_defillama_list_of_pair_rows(tmp_path: Path):
    pytest.importorskip("pyarrow")
    payload = [
        [1704067200, {"totalCirculatingUSD": {"peggedUSD": 100.0}}],
        [1704153600, {"totalCirculatingUSD": {"peggedUSD": 110.0}}],
        [1704240000, {"totalCirculatingUSD": {"peggedUSD": 999.0}}],
    ]
    raw = fetch_defillama_dataset("stablecoins", start="2024-01-01", end="2024-01-03", raw_root=tmp_path / "raw", session=_FakeSession(payload))
    bronze = write_defillama_bronze([raw.raw_path], bronze_root=tmp_path / "bronze", start="2024-01-01", end="2024-01-03")
    df = pd.read_parquet(bronze.output_path)
    assert bronze.row_count == 2
    assert df["timestamp"].max() < pd.Timestamp("2024-01-03", tz="UTC")
    assert df["stablecoin_total_supply"].tolist() == [100.0, 110.0]


def test_stablecoins_records_from_payload_accepts_real_free_api_shapes():
    from meta_data_factory.sources.defillama.adapter import _records_from_payload
    rows = _records_from_payload("stablecoins", [
        {"date": 1704067200, "totalCirculatingUSD": {"peggedUSD": 100.0}},
        [1704153600, {"totalCirculatingUSD": {"peggedUSD": 110.0}}],
        [1704240000, 120.0],
    ])
    assert len(rows) == 3
    assert rows[0]["stablecoin_total_supply_usd"] == 100.0
    assert rows[1]["stablecoin_total_supply_usd"] == 110.0
    assert rows[2]["stablecoin_total_supply_usd"] == 120.0


def test_stablecoins_bronze_accepts_unix_day_dates(tmp_path: Path):
    pytest.importorskip("pyarrow")
    payload = [
        {"date": 19723, "totalCirculatingUSD": {"peggedUSD": 100.0}},
        {"date": "19724", "totalCirculatingUSD": {"peggedUSD": 110.0}},
    ]
    raw = fetch_defillama_dataset("stablecoins", start="2024-01-01", end="2024-01-03", raw_root=tmp_path / "raw", session=_FakeSession(payload))
    bronze = write_defillama_bronze([raw.raw_path], bronze_root=tmp_path / "bronze", start="2024-01-01", end="2024-01-03")
    df = pd.read_parquet(bronze.output_path)
    assert bronze.row_count == 2
    assert df["timestamp"].min() == pd.Timestamp("2024-01-01", tz="UTC")
    assert df["stablecoin_total_supply_usd"].tolist() == [100.0, 110.0]
