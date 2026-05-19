from meta_data_factory.cli import build_parser
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_cli_accepts_polars_flags_on_silver_merge() -> None:
    parser = build_parser()
    args = parser.parse_args([
        "silver-merge",
        "--symbol", "ETHUSDT",
        "--interval", "1h",
        "--date-token", "2025-01",
        "--parquet-engine", "auto",
        "--aggtrades-engine", "polars",
    ])
    assert args.parquet_engine == "auto"
    assert args.aggtrades_engine == "polars"


def test_engine_auto_falls_back_cleanly_without_polars() -> None:
    engine = SilverMergeEngine(parquet_engine="auto", aggtrades_engine="auto")
    assert engine._wants_polars("pandas") is False
    # In the test container Polars is not installed; auto should remain safe.
    assert engine._wants_polars("auto") is False
