# Sprint 56.2 — YFinance Bronze + manifest

Ce sprint ajoute la couche Bronze yfinance sans modifier les pipelines Binance, Macro/FRED ou DefiLlama.

## Nouvelles commandes

### Convertir des RAW yfinance existants en Bronze

```powershell
python -m meta_data_factory.cli yfinance-raw-to-bronze `
  --raw-paths data_raw/yfinance/GSPC/1d/2024-01-01_2024-03-01_exclusive/yfinance_GSPC_1d_2024-01-01_2024-03-01_exclusive.parquet `
  --bronze-root data_bronze `
  --overwrite
```

### Pipeline complet fetch → Bronze

```powershell
python -m meta_data_factory.cli yfinance-e2e `
  --tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "TLT" "GC=F" "CL=F" "^FCHI" "^GDAXI" "^N225" `
  --interval 1d `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --overwrite
```

## Sortie Bronze

```text
data_bronze/yfinance/GSPC/1d/2024/01/yfinance_GSPC_1d_2024-01.parquet
data_bronze/yfinance/GSPC/1d/2024/01/yfinance_GSPC_1d_2024-01.manifest.json
```

Les tickers sont rendus sûrs pour les chemins Windows : `^GSPC` devient `GSPC`.

## Colonnes Bronze

```text
timestamp, ticker, open, high, low, close, adj_close, volume,
source, dataset, interval, fetched_at, published_at, available_at,
availability_policy, revision_policy
```

## Politique PIT

La politique conservatrice reste :

```text
available_at = timestamp + 1D
```

Cela évite le lookahead lors d'un merge Silver intraday crypto.

## QA Bronze

Contrôles ajoutés :

- colonnes critiques présentes ;
- timestamps monotones ;
- doublons timestamp ;
- prix négatifs ;
- volume négatif ;
- cohérence OHLC simple ;
- manifest JSON strict avec `coverage`, `available_at_min/max`, `qa` et `content_sha256`.

## Silver 56.3 ajusté

La commande `yfinance-silver-merge` lit maintenant par défaut `data_bronze/yfinance/...` au lieu du raw.
