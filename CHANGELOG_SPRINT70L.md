# Sprint 70L — Gold final multi-source propre

Objectif : produire un Gold final institutionnel, multi-source, PIT-safe, sans intégrer encore de feature engineering alpha avancé.

## Ajouts

- Nouvelle commande CLI : `gold-final-multisource-clean`.
- Priorité Gold mise à jour : le Gold préfère maintenant les fichiers mensuels `silver_deribit_options_history_merged_*` issus du merge Deribit historique simple 70K/70K2.
- Manifest Gold renforcé avec :
  - `schema_version = gold_global_clean_multisource_v70l`,
  - `gold_policy`,
  - `gold70l_validation`,
  - interdiction explicite des colonnes alpha avancées.
- Option `--require-deribit-history` pour bloquer l’export si le Gold ne contient pas le merge Deribit historique simple.

## Politique 70L

Le Gold 70L accepte les données sources propres et les agrégats simples :

- Binance,
- Macro FRED/ALFRED,
- DefiLlama,
- yfinance,
- Dune,
- Deribit live,
- Deribit historique options simple.

Le Gold 70L refuse encore les signaux/recherches avancées :

- `signal_*`,
- `target_*`,
- `label_*`,
- `regime_*`,
- `zscore_*`,
- `deribit_opt_atm_iv`,
- `deribit_opt_skew`,
- `deribit_opt_gamma`,
- `deribit_opt_flow`.

Ces éléments devront aller dans une future couche séparée : `feature_engineering_pipeline`, `data_feature_lab`, `data_ml_ready`, `factor_store` ou `alpha_store`.

## Exemple

```powershell
python run.py gold-final-multisource-clean `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --silver-root data_silver_all_deribit_options `
  --gold-root data_gold `
  --gold-write-mode single-file `
  --require-deribit-history `
  --overwrite
```
