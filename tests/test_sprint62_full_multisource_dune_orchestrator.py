from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from meta_data_factory.cli import build_parser
from meta_data_factory.normalization.global_export import _candidate_monthly_files


def test_sprint62_command_is_registered_and_defaults_are_safe() -> None:
    parser = build_parser()
    args = parser.parse_args([
        "binance-macro-defillama-yfinance-dune-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-08",
    ])
    assert args.command == "binance-macro-defillama-yfinance-dune-e2e"
    assert args.dune_metrics == ["dune_corepack_v1"]
    assert args.dune_granularity == "1d"
    assert args.max_dune_queries_per_run == 1
    assert args.max_dune_days_per_run == 31
    assert args.yfinance_output_root == "data_silver_all"
    assert args.output_root == "data_silver_all_final"


def test_sprint62_dry_run_cost_plan_does_not_require_api_key() -> None:
    cmd = [
        sys.executable,
        "run.py",
        "binance-macro-defillama-yfinance-dune-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-08",
        "--dry-run-cost-plan",
    ]
    result = subprocess.run(cmd, cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=30)
    assert result.returncode == 0
    assert '"dry_run_cost_plan": true' in result.stdout
    assert '"dune_api_executions_planned": 1' in result.stdout
    assert "Aucune source n'a été exécutée" in result.stdout


def test_sprint62_gold_export_prefers_most_enriched_silver_candidate(tmp_path: Path) -> None:
    candidates = _candidate_monthly_files(tmp_path, "BTCUSDT", "1h", "2024-01")
    names = [p.name for p in candidates]
    assert names[0] == "silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"
    assert names[1] == "silver_deribit_merged_BTCUSDT_1h_2024-01.parquet"
    assert names[2] == "silver_dune_merged_BTCUSDT_1h_2024-01.parquet"
    assert "silver_yfinance_merged_BTCUSDT_1h_2024-01.parquet" in names
