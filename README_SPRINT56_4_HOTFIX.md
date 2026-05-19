# Sprint 56.4 hotfix — YFinance Bronze/Silver hardening

Patch ciblé sans ajout de features.

## Corrections

1. Manifest Bronze yfinance
   - `raw_paths` référence désormais uniquement le ou les fichiers raw réellement utilisés pour le ticker/mois écrit.
   - Exemple: le manifest `GSPC/2024/01` ne liste plus `IXIC`, `VIX`, `TLT`, etc.

2. Merge Silver yfinance
   - Suppression du warning pandas `DataFrame is highly fragmented`.
   - Les colonnes yfinance sont construites par blocs puis concaténées avec `pd.concat(axis=1)`.
   - La logique PIT/causale reste inchangée: `merge_asof backward`, `negative_age_count = 0` obligatoire.

## Validation recommandée

```powershell
python run.py yfinance-e2e `
  --tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "TLT" "GC=F" "CL=F" "^FCHI" "^GDAXI" "^N225" `
  --interval 1d `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --raw-root data_raw_yf_test `
  --bronze-root data_bronze_yf_test `
  --overwrite
```

Puis vérifier que `raw_paths` dans un manifest ne contient qu'un seul ticker attendu.

```powershell
python run.py yfinance-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --tickers "^GSPC" "^IXIC" "^VIX" "DX-Y.NYB" "TLT" "GC=F" "CL=F" "^FCHI" "^GDAXI" "^N225" `
  --binance-silver-root data_silver_binance_yf_test `
  --yfinance-root data_bronze_yf_test `
  --output-root data_silver_yf_test `
  --overwrite
```

Résultat attendu:

- pas de `PerformanceWarning: DataFrame is highly fragmented`
- `negative_age_count = 0`
