# Sprint 56.5 — Orchestrateur all-in-one Binance + Macro/FRED/ALFRED + DefiLlama + YFinance

Ce patch ajoute la commande :

```powershell
python run.py binance-macro-defillama-yfinance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets chain_tvl stablecoins perp_volumes `
  --yfinance-tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "TLT" "GC=F" "CL=F" "^FCHI" "^GDAXI" "^N225" `
  --raw-root data_raw_all_test `
  --bronze-root data_bronze_all_test `
  --silver-root data_silver_base_test `
  --defillama-output-root data_silver_defillama_test `
  --output-root data_silver_all_test `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --defillama-workers 1 `
  --yfinance-workers 1 `
  --overwrite
```

## Sorties

- `data_silver_base_test` : Silver Binance + Macro
- `data_silver_defillama_test` : Silver Binance + Macro + DefiLlama
- `data_silver_all_test` : Silver finale Binance + Macro + DefiLlama + YFinance

## Contrat temporel

- Période `[start, end)`.
- Merge `backward_asof_only`.
- Macro : lag contrôlé par `--macro-publication-lag`.
- DefiLlama : lag contrôlé par `--defillama-publication-lag`.
- YFinance : `available_at` conservateur déjà matérialisé en Bronze, puis option `--yfinance-publication-lag` si besoin.

## Vérification

```powershell
Get-ChildItem -Recurse data_silver_all_test -Filter *.parquet
Get-ChildItem -Recurse data_silver_all_test -Filter *.manifest.json
```

Puis :

```powershell
python -c "import pandas as pd; p=r'data_silver_all_test\BTCUSDT\1h\2024\01\silver_yfinance_merged_BTCUSDT_1h_2024-01.parquet'; df=pd.read_parquet(p); print(df.shape); print([c for c in df.columns if c.startswith('yf_')][:20]); print(df.head())"
```
