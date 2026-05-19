# Feature Governance — Sprint 58

Cette couche sert à documenter explicitement les données et features du pipeline.

Elle couvre deux niveaux :

1. **Données brutes / normalisées** : ce que la source représente économiquement.
2. **Features Silver/Gold** : colonnes utilisées par le ML, avec famille économique, PIT, warmup et NaN policy.

## Fichiers

- `raw_data_catalog.yml` : catalogue des sources brutes Binance, FRED/ALFRED, DefiLlama, yfinance.
- `feature_registry.yml` : groupes de colonnes Silver/Gold par famille économique.
- `feature_taxonomy.yml` : familles officielles : macro, cross-asset, on-chain, derivatives, etc.
- `warmup_policy.yml` : règles de NaN de début de période pour rolling/momentum.
- `nan_policy.yml` : NaN autorisés vs interdits.
- `calendar_policy.yml` : contrats temporels, calendriers et disponibilité.

## Audit rapide d'un dataset final

```powershell
python run.py feature-registry-audit `
  --dataset-path data_silver_all\BTCUSDT\1h\2024\01\silver_yfinance_merged_BTCUSDT_1h_2024-01.parquet `
  --governance-root config\feature_governance
```

Avec export JSON :

```powershell
python run.py feature-registry-audit `
  --dataset-path data_silver_all\BTCUSDT\1h\2024\01\silver_yfinance_merged_BTCUSDT_1h_2024-01.parquet `
  --governance-root config\feature_governance `
  --output-path reports\feature_audit_BTCUSDT_1h_2024-01.json `
  --overwrite
```

## Philosophie

Une feature n'est pas seulement une colonne. Elle doit avoir :

- une source,
- une signification économique,
- une règle de disponibilité,
- un risque de leakage,
- une politique de NaN,
- un warmup explicite,
- une famille de recherche.
