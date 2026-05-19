from meta_data_factory.cli import build_parser, PROD_SAFE_COMMANDS


def test_sprint70m_institutional_full_e2e_parser_contract():
    parser = build_parser()
    args = parser.parse_args([
        "institutional-full-e2e",
        "--symbol", "BTCUSDT",
        "--currency", "BTC",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-08",
        "--datasets", "klines", "aggTrades", "bookTicker",
        "--raw-root", "raw",
        "--bronze-root", "bronze",
        "--silver-root", "silver",
        "--dune-output-root", "silver_dune",
        "--output-root", "silver_final",
        "--gold-root", "gold",
        "--include-deribit-live-context",
    ])
    assert args.command == "institutional-full-e2e"
    assert args.currency == "BTC"
    assert args.datasets == ["klines", "aggTrades", "bookTicker"]
    assert args.include_deribit_live_context is True
    assert args.require_deribit_history is True
    assert args.dune_output_root == "silver_dune"
    assert args.output_root == "silver_final"


def test_sprint70m_is_research_safe_command():
    assert "institutional-full-e2e" in PROD_SAFE_COMMANDS
