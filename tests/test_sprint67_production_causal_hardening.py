from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from meta_data_factory.cli import build_parser, _apply_sprint67_causal_guards


def test_sprint67_strict_feature_availability_default_on_silver_merge() -> None:
    parser = build_parser()
    args = parser.parse_args([
        "silver-merge",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--date-token", "2024-01",
    ])
    ok, err = _apply_sprint67_causal_guards(args)
    assert ok, err
    assert args.strict_feature_availability is True
    assert args.research_safe is True


def test_sprint67_legacy_mode_can_explicitly_disable_strict_for_debug() -> None:
    parser = build_parser()
    args = parser.parse_args([
        "silver-merge",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--date-token", "2024-01",
        "--legacy-unsafe-mode",
        "--legacy-non-strict-feature-availability",
    ])
    ok, err = _apply_sprint67_causal_guards(args)
    assert ok, err
    assert args.research_safe is False
    assert args.strict_feature_availability is False


def test_sprint67_research_safe_forces_strict_even_if_legacy_non_strict_requested() -> None:
    parser = build_parser()
    args = parser.parse_args([
        "silver-merge",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--date-token", "2024-01",
        "--legacy-non-strict-feature-availability",
    ])
    ok, err = _apply_sprint67_causal_guards(args)
    assert ok, err
    assert args.research_safe is True
    assert args.strict_feature_availability is True


def test_sprint67_cli_blocks_deribit_forward_debug_without_explicit_non_pit_confirmation() -> None:
    cmd = [
        sys.executable,
        "run.py",
        "binance-macro-defillama-yfinance-dune-deribit-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-02",
        "--allow-forward-debug",
        "--dry-run-cost-plan",
    ]
    result = subprocess.run(cmd, cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=30)
    assert result.returncode == 2
    payload = json.loads(result.stdout)
    assert payload["error_type"] == "Sprint67CausalGuardError"
    assert "non PIT-safe" in payload["message"]
