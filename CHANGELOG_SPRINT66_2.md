# Sprint 66.2 — Global export path hotfix

## Correctif

- `silver-global-export` reconnaît maintenant les fichiers mensuels :
  - `silver_deribit_merged_<SYMBOL>_<INTERVAL>_<YYYY-MM>.parquet`
- Priorité de résolution des fichiers Silver mensuels :
  1. Deribit-enriched Silver
  2. Dune-enriched Silver
  3. YFinance-enriched Silver
  4. DefiLlama-enriched Silver
  5. Silver Binance/Macro de base

## Gouvernance

- Ajout du préfixe `deribit_` dans la couverture par source du manifest Gold.
