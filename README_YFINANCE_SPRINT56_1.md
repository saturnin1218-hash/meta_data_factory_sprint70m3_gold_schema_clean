# Sprint 56.1 — YFinance Fetch Layer

Ce patch ajoute une commande autonome de collecte Yahoo Finance sans modifier les pipelines Binance, Macro/FRED/ALFRED ou DefiLlama.

## Commande

```powershell
python run.py yfinance-fetch `
  --tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "TLT" "GC=F" "CL=F" "^FCHI" "^GDAXI" "^N225" `
  --interval 1d `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --raw-root data_raw `
  --workers 1 `
  --overwrite
```

## Sortie

Les fichiers sont écrits sous :

```text
data_raw/yfinance/<ticker_safe>/<interval>/<start>_<end>_exclusive/
```

Chaque ticker produit :

- un parquet normalisé ;
- un manifest JSON.

## Colonnes normalisées

```text
timestamp, ticker, open, high, low, close, adj_close, volume,
source, dataset, interval, fetched_at, published_at, available_at,
availability_policy, revision_policy
```

## Politique PIT Sprint 56.1

```text
available_at = timestamp + 1D
```

Cette règle est volontairement conservatrice pour éviter le lookahead dans les futures fusions Silver.
