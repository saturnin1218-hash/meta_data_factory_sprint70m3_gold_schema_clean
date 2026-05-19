from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from meta_data_factory.cli import build_parser, _cmd_binance_macro_defillama_e2e
from meta_data_factory.sources.defillama.adapter import DefiLlamaFetchResult, fetch_defillama_dataset


class _Resp402:
    status_code = 402
    text = "Upgrade to the paid API plan"
    def json(self):
        return {}


class _Session402:
    def get(self, *args, **kwargs):
        return _Resp402()


def test_sprint55_cli_exposes_multisource_and_reuse_flags():
    parser = build_parser()
    ns = parser.parse_args([
        "binance-macro-defillama-e2e",
        "--symbol", "ETHUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-03",
        "--defillama-datasets", "stablecoins", "chain_tvl",
        "--reuse-raw",
        "--reuse-bronze",
        "--reuse-silver",
    ])
    assert ns.command == "binance-macro-defillama-e2e"
    assert ns.reuse_raw is True
    assert ns.reuse_bronze is True
    assert ns.reuse_silver is True
    assert ns.defillama_datasets == ["stablecoins", "chain_tvl"]


def test_sprint55_defillama_402_skips_paid_api_by_default(tmp_path):
    result = fetch_defillama_dataset(
        "perp_volumes",
        start="2024-01-01",
        end="2024-01-02",
        raw_root=tmp_path / "raw",
        session=_Session402(),
    )
    assert result.status == "skipped_requires_paid_api"
    assert result.requires_paid_api is True
    assert result.raw_path == ""


def test_sprint55_defillama_402_can_fail_when_requested(tmp_path):
    with pytest.raises(Exception):
        fetch_defillama_dataset(
            "perp_volumes",
            start="2024-01-01",
            end="2024-01-02",
            raw_root=tmp_path / "raw",
            session=_Session402(),
            skip_paid_api=False,
        )


def test_sprint55_multisource_orchestrator_calls_stages(monkeypatch, capsys):
    calls = {"macro": 0, "defi": 0, "merge": 0}

    def fake_macro(args):
        calls["macro"] += 1
        return 0

    def fake_defi(**kwargs):
        calls["defi"] += 1
        assert kwargs["reuse_raw"] is True
        assert kwargs["reuse_bronze"] is True
        return {"status": "ok", "active_datasets": ["stablecoins"], "skipped_datasets": [], "fetch": [], "bronze": []}

    class FakeIntegrator:
        def __init__(self, **kwargs):
            pass
        def merge_symbol_period(self, **kwargs):
            calls["merge"] += 1
            assert kwargs["overwrite"] is False  # overwrite + reuse_silver => reuse wins
            return SimpleNamespace(to_dict=lambda: {"status": "ok", "date_token": kwargs["date_token"]})

    monkeypatch.setattr("meta_data_factory.cli._cmd_binance_macro_e2e", fake_macro)
    monkeypatch.setattr("meta_data_factory.cli.run_defillama_e2e", fake_defi)
    monkeypatch.setattr("meta_data_factory.cli.DefiLlamaSilverIntegrator", FakeIntegrator)

    parser = build_parser()
    args = parser.parse_args([
        "binance-macro-defillama-e2e",
        "--symbol", "ETHUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-03",
        "--defillama-datasets", "stablecoins",
        "--overwrite",
        "--reuse-raw",
        "--reuse-bronze",
        "--reuse-silver",
    ])
    assert _cmd_binance_macro_defillama_e2e(args) == 0
    assert calls == {"macro": 1, "defi": 1, "merge": 1}
    body = json.loads(capsys.readouterr().out)
    assert body["status"] == "ok"
    assert body["command"] == "binance-macro-defillama-e2e"
