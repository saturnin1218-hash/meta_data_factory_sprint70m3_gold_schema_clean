$ErrorActionPreference = "Stop"
python "$PSScriptRoot\..\run.py" binance-e2e `
  --symbol ETHUSDT `
  --interval 1h `
  --start 2025-01-01 `
  --end 2025-06-30 `
  --datasets klines metrics fundingRate aggTrades `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --fetch-workers 6 `
  --bronze-workers 4
