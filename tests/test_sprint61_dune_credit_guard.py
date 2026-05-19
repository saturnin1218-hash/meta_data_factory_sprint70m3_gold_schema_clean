from __future__ import annotations

import json
from pathlib import Path

import pytest

from meta_data_factory.sources.dune.cost_guard import DuneCostGuardError, build_dune_cost_plan, output_paths
from meta_data_factory.sources.dune.fetch import fetch_many_dune_metrics
from meta_data_factory.sources.dune.sql_manager import load_sql


def test_sprint61_dry_run_plan_does_not_require_api_key(tmp_path: Path) -> None:
    plan = fetch_many_dune_metrics(
        ["dune_corepack_v1"],
        start="2024-01-01",
        end="2024-01-08",
        raw_root=tmp_path,
        granularity="1d",
        dry_run_cost_plan=True,
    )
    assert isinstance(plan, dict)
    assert plan["dune_api_executions_planned"] == 1
    assert plan["day_count"] == 7
    assert plan["items"][0]["metric"] == "dune_corepack_v1"


def test_sprint61_cache_hit_when_manifest_matches_hash_and_params(tmp_path: Path) -> None:
    raw_path, manifest_path = output_paths(tmp_path, "dune_corepack_v1", "1d", "2024-01-01")
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_text(json.dumps({"source": "dune", "metric": "dune_corepack_v1", "rows": []}), encoding="utf-8")
    h = load_sql("dune_corepack_v1", "config/dune/sql/dune_corepack_v1.sql").query_hash
    manifest_path.write_text(
        json.dumps({"query_hash": h, "start": "2024-01-01", "end": "2024-01-08", "granularity": "1d", "parameters": {"granularity": "day"}, "row_count": 7}),
        encoding="utf-8",
    )
    plan = build_dune_cost_plan(["dune_corepack_v1"], start="2024-01-01", end="2024-01-08", raw_root=tmp_path, granularity="1d")
    assert plan["dune_api_executions_planned"] == 0
    assert plan["cache_hits"] == 1
    assert plan["items"][0]["action"] == "reuse_raw"


def test_sprint61_blocks_many_queries_without_force(tmp_path: Path) -> None:
    with pytest.raises(DuneCostGuardError, match="requêtes Dune"):
        build_dune_cost_plan(
            ["stablecoin_net_issuance", "cex_stablecoin_netflow"],
            start="2024-01-01",
            end="2024-01-08",
            raw_root=tmp_path,
            granularity="1d",
            max_dune_queries_per_run=1,
        )


def test_sprint61_allows_many_queries_with_force(tmp_path: Path) -> None:
    plan = build_dune_cost_plan(
        ["stablecoin_net_issuance", "cex_stablecoin_netflow"],
        start="2024-01-01",
        end="2024-01-08",
        raw_root=tmp_path,
        granularity="1d",
        max_dune_queries_per_run=1,
        force_dune_execute=True,
    )
    assert plan["dune_api_executions_planned"] == 2


def test_sprint61_blocks_long_ranges_without_force(tmp_path: Path) -> None:
    with pytest.raises(DuneCostGuardError, match="jours demandés"):
        build_dune_cost_plan(["dune_corepack_v1"], start="2024-01-01", end="2024-04-01", raw_root=tmp_path, granularity="1d", max_dune_days_per_run=31)
