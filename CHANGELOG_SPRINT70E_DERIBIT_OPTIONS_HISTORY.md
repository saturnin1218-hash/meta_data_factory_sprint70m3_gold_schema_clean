# Sprint 70E — Deribit Historical Options Trades Engine

## Objectif

Intégrer proprement les trades options historiques Deribit comme source PIT-safe exploitable en backtest, sans confondre absence de trade et valeur nulle.

## Ajouts

- Nouvelle commande `deribit-options-history-features` : agrège un ou plusieurs fichiers parquet/CSV de trades options historiques Deribit en features horaires.
- Nouvelle commande `deribit-options-silver-merge` : merge PIT-safe des features options horaires dans une Silver existante.
- Politique NaN robuste :
  - counts / volumes / notionnels = `0` si aucun trade dans l’heure ;
  - IV / skew / term structure observés = `NaN` si aucune observation ;
  - forward-fill limité uniquement depuis le passé, avec `age_hours` et `is_stale`.
- Manifests explicites : disponibilité à la clôture de barre, `pit_safe=true`, `negative_age_count=0`.
- Feature Registry : groupe `deribit_historical_option_trades` avec préfixe `deribit_opt_`.
- Tests de non-régression : absence de trade, ffill limité, merge exact à `feature_available_at`.

## Commandes type

```powershell
python run.py deribit-options-history-features `
  --trade-paths data_deribit_history\deribit_options_trades_BTC_2024-01-01_2024-02-01.parquet `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --interval 1h `
  --output-root data_silver_deribit_options `
  --ffill-limit-hours 6 `
  --overwrite
```

```powershell
python run.py deribit-options-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --base-silver-root data_silver_all_deribit `
  --options-silver-path data_silver_deribit_options\BTC\1h\2024-01-01_2024-02-01_exclusive\silver_deribit_options_features_BTC_1h_2024-01-01_2024-02-01_exclusive.parquet `
  --output-root data_silver_all_deribit_options `
  --tolerance 0s `
  --overwrite
```
