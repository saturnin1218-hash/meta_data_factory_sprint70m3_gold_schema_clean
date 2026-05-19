from meta_data_factory.cli import build_parser


def test_binance_e2e_default_datasets_include_price_context_branches():
    parser = build_parser()
    args = parser.parse_args([
        "binance-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2025-01-01",
        "--end", "2025-01-31",
    ])

    assert args.datasets == [
        "klines",
        "metrics",
        "fundingRate",
        "aggTrades",
        "markPriceKlines",
        "indexPriceKlines",
        "premiumIndexKlines",
        "bookTicker",
        "spotKlines",
    ]
