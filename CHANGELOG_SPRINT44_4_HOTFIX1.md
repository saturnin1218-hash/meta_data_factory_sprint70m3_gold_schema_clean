# Sprint 44.4 hotfix 1 — Silver aggTrades Polars additivity

## Fix

The optimized Polars silver path for `aggTrades` could fail strict silver QA with:

`SILVER_AGGTRADES_ADDITIVITY`

The hotfix keeps the strict QA unchanged and normalizes the additive invariant at the event-source boundary after Polars aggregation:

- `agg_trade_count = agg_buy_trade_count + agg_sell_trade_count`
- `agg_volume = agg_buy_volume + agg_sell_volume`
- `agg_notional = agg_buy_notional + agg_sell_notional`

Derived VWAP and imbalance columns are recomputed after normalization.

## Validation commands

```powershell
pytest -q
pytest -q tests/test_sprint44_4_silver_event_polars.py -v
```

Benchmark command:

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-02-01 `
  --end 2024-02-03 `
  --datasets klines aggTrades bookTicker fundingRate metrics `
  --parser-engine polars `
  --parquet-engine polars `
  --aggtrades-engine polars `
  --strict-feature-availability `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --overwrite
```
