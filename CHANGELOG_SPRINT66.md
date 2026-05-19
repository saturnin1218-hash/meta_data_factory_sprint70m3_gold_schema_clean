# Sprint 66 — Orchestrateur global Deribit

Ajouts :

- Nouvelle commande `binance-macro-defillama-yfinance-dune-deribit-e2e`.
- Chaînage complet : Binance/Macro/DefiLlama/YFinance/Dune puis Deribit.
- Deribit RAW + Bronze via `deribit-e2e`.
- Deribit Silver Context via `deribit-silver-context`.
- Merge final Deribit PIT-safe via `deribit-silver-merge`.
- Sortie finale séparée : `data_silver_all_deribit` par défaut.
- `--allow-forward-debug` reste explicitement non-PIT-safe et uniquement diagnostic.

Commande exemple :

```powershell
python run.py binance-macro-defillama-yfinance-dune-deribit-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2026-05-01 `
  --end 2026-05-13 `
  --datasets klines `
  --defillama-datasets stablecoins chain_tvl `
  --dune-metrics cex_flows_summary `
  --deribit-currency BTC `
  --deribit-max-instruments 50 `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --yfinance-output-root data_silver_all `
  --dune-output-root data_silver_all_dune `
  --deribit-silver-root data_silver_deribit `
  --output-root data_silver_all_deribit `
  --overwrite
```
