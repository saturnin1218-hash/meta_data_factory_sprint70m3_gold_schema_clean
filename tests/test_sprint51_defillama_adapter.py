from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytestmark = pytest.mark.unit

from meta_data_factory.cli import main
from meta_data_factory.sources.defillama import DEFILLAMA_DATASETS, fetch_defillama_dataset, run_defillama_e2e, write_defillama_bronze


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
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        return _FakeResponse(self.payload)


def test_defillama_dataset_registry_covers_sprint51_contract():
    expected = {"stablecoins", "chain_tvl", "protocol_tvl", "dex_volumes", "perp_volumes", "fees_revenue", "yields", "bridges", "hacks"}
    assert expected.issubset(set(DEFILLAMA_DATASETS))
    assert all("url" in spec and spec["url"].startswith("https://") for spec in DEFILLAMA_DATASETS.values())


def test_defillama_fetch_writes_raw_snapshot_with_pit_metadata(tmp_path: Path):
    session = _FakeSession([{"date": 1704067200, "tvl": 123.0}, {"date": 1704153600, "tvl": 456.0}])
    res = fetch_defillama_dataset("chain_tvl", start="2024-01-01", end="2024-01-03", raw_root=tmp_path, session=session)
    raw = json.loads(Path(res.raw_path).read_text(encoding="utf-8"))
    assert raw["source"] == "defillama"
    assert raw["time_contract"] == "[start, end)"
    assert raw["available_at"] == raw["fetched_at"]
    assert raw["availability_quality"] == "snapshot_api_not_true_vintage"
    assert raw["content_sha256"] == res.content_sha256
    assert session.calls[0]["url"] == DEFILLAMA_DATASETS["chain_tvl"]["url"]


def test_defillama_bronze_filters_start_end_exclusive_and_writes_manifest(tmp_path: Path):
    pytest.importorskip("pyarrow")
    session = _FakeSession([{"date": 1704067200, "tvl": 123.0}, {"date": 1704153600, "tvl": 456.0}, {"date": 1704240000, "tvl": 999.0}])
    res = fetch_defillama_dataset("chain_tvl", start="2024-01-01", end="2024-01-03", raw_root=tmp_path / "raw", session=session)
    bronze = write_defillama_bronze([res.raw_path], bronze_root=tmp_path / "bronze", start="2024-01-01", end="2024-01-03")
    assert bronze.row_count == 2
    df = pd.read_parquet(bronze.output_path)
    assert df["timestamp"].max() < pd.Timestamp("2024-01-03", tz="UTC")
    manifest = json.loads(Path(bronze.manifest_path).read_text(encoding="utf-8"))
    assert manifest["pit_semantics"]["merge_direction"] == "backward only when consumed by silver/features"
    assert manifest["write_state"] == "complete"


def test_defillama_e2e_offline_fake_session(tmp_path: Path):
    pytest.importorskip("pyarrow")
    session = _FakeSession({"totalDataChart": [[1704067200, 10.0], [1704153600, 20.0]]})
    result = run_defillama_e2e(datasets=["dex_volumes"], start="2024-01-01", end="2024-01-03", raw_root=tmp_path / "raw", bronze_root=tmp_path / "bronze", session=session)
    assert result["status"] == "ok"
    assert result["bronze"][0]["row_count"] == 2


def test_defillama_cli_lists_commands_and_rejects_bad_dates(tmp_path: Path):
    code = main(["defillama-fetch", "--dataset", "chain_tvl", "--start", "2024-01-03", "--end", "2024-01-01", "--raw-root", str(tmp_path)])
    assert code == 1
