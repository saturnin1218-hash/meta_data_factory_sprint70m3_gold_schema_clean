# Sprint 56.3 — YFinance Silver PIT-safe

Ce patch ajoute l'enrichissement Silver yfinance sans écraser la Silver Binance existante.

## Nouvelle commande

```powershell
python run.py yfinance-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "^FCHI" "^GDAXI" "^N225" `
  --silver-root data_silver `
  --yfinance-root data_raw `
  --output-root data_silver_yfinance `
  --overwrite
```

## Entrées attendues

- Silver Binance existante :

```text
data_silver/BTCUSDT/1h/2024/01/silver_merged_BTCUSDT_1h_2024-01.parquet
```

- Données yfinance issues de `yfinance-fetch` :

```text
data_raw/yfinance/<ticker_safe>/1d/<start>_<end>_exclusive/yfinance_*.parquet
```

## Sortie

```text
data_silver_yfinance/BTCUSDT/1h/2024/01/silver_yfinance_merged_BTCUSDT_1h_2024-01.parquet
```

Le manifest JSON contient les diagnostics par ticker, la couverture, la tolérance et `negative_age_count`.

## Sémantique anti-lookahead

Le merge est causal :

```text
left timestamp = timestamp crypto Silver
right timestamp = yf_effective_available_at
merge_asof direction = backward
negative_age_count doit rester à 0
```

Par défaut, le fetcher yfinance écrit déjà :

```text
available_at = timestamp + 1D
```

La commande Silver peut ajouter un lag additionnel avec :

```powershell
--yfinance-publication-lag 0s
```

## Colonnes ajoutées

Pour chaque ticker, par exemple `^GSPC` :

```text
yf_gspc_open
yf_gspc_high
yf_gspc_low
yf_gspc_close
yf_gspc_adj_close
yf_gspc_volume
yf_gspc_effective_available_at
yf_gspc_observation_timestamp
yf_gspc_age_seconds
yf_gspc_observation_age_seconds
```
