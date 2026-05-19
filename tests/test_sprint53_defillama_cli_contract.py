from __future__ import annotations

import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

from meta_data_factory.cli import main
from meta_data_factory.sources.defillama.adapter import DefiLlamaFetchResult, fetch_many_defillama_datasets, run_defillama_e2e


class _FakeResponse:
    status_code = 200
    text = "OK"

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class _FakeSession:
    def __init__(self):
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        # Works for chart-like datasets and produces one historical row.
        return _FakeResponse({"totalDataChart": [[1704067200, 42.0]], "peggedUSD": [[1704067200, 123.0]]})


def test_sprint53_defillama_fetch_accepts_datasets_multi(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[str] = []

    def fake_fetch_many(datasets, **kwargs):
        calls.extend(list(datasets))
        return [
            DefiLlamaFetchResult(ds, str(tmp_path / f"{ds}.json"), f"https://example.com/{ds}", "downloaded", 1, "2026-01-01T00:00:00Z", f"sha-{ds}")
            for ds in datasets
        ]

    monkeypatch.setattr("meta_data_factory.cli.fetch_many_defillama_datasets", fake_fetch_many)
    code = main([
        "defillama-fetch",
        "--datasets", "stablecoins", "chain_tvl",
        "--start", "2024-01-01",
        "--end", "2024-01-03",
        "--raw-root", str(tmp_path),
        "--defillama-workers", "2",
    ])
    assert code == 0
    assert calls == ["stablecoins", "chain_tvl"]
    out = json.loads(capsys.readouterr().out)
    assert out["datasets"] == ["stablecoins", "chain_tvl"]
    assert "results" in out and len(out["results"]) == 2


def test_sprint53_defillama_fetch_keeps_legacy_dataset_alias(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def fake_fetch_many(datasets, **kwargs):
        assert list(datasets) == ["stablecoins"]
        return [DefiLlamaFetchResult("stablecoins", str(tmp_path / "s.json"), "https://example.com", "downloaded", 1, "now", "sha")]

    monkeypatch.setattr("meta_data_factory.cli.fetch_many_defillama_datasets", fake_fetch_many)
    code = main(["defillama-fetch", "--dataset", "stablecoins", "--start", "2024-01-01", "--end", "2024-01-02"])
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["datasets"] == ["stablecoins"]
    assert "result" in out


def test_sprint53_fetch_many_deduplicates_and_preserves_order(tmp_path: Path) -> None:
    session = _FakeSession()
    results = fetch_many_defillama_datasets(
        ["dex_volumes", "stablecoins", "dex_volumes"],
        start="2024-01-01",
        end="2024-01-02",
        raw_root=tmp_path,
        session=session,
        overwrite=True,
        workers=4,
    )
    assert [r.dataset for r in results] == ["dex_volumes", "stablecoins"]
    assert len(session.calls) == 2


def test_sprint53_run_e2e_reports_workers_and_datasets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("pyarrow")
    session = _FakeSession()
    result = run_defillama_e2e(
        datasets=["dex_volumes", "dex_volumes"],
        start="2024-01-01",
        end="2024-01-02",
        raw_root=tmp_path / "raw",
        bronze_root=tmp_path / "bronze",
        session=session,
        workers=3,
        overwrite=True,
    )
    assert result["datasets"] == ["dex_volumes"]
    assert result["defillama_workers"] == 3
    assert result["bronze"][0]["row_count"] == 1


def test_sprint53_1_stablecoins_uses_dedicated_host():
    from meta_data_factory.sources.defillama.adapter import DEFILLAMA_DATASETS
    assert DEFILLAMA_DATASETS["stablecoins"]["url"] == "https://stablecoins.llama.fi/stablecoincharts/all"
