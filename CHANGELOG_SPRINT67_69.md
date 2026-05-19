# Sprint 69 — Feature Registry strict

## Objectif
Verrouiller la gouvernance des colonnes Silver/Gold avant usage ML/backtest : aucune feature inconnue ne doit passer silencieusement si le mode strict est activé.

## Ajouts

- `FeatureRegistryPolicyError` dédié.
- Validation de schéma de la registry : chaque groupe doit déclarer `family`, `source`, `pit_safe`, `ml_usage`, `leakage_risk`, `nan_policy` et au moins un matcher (`exact_columns`, `prefixes` ou `regex_patterns`).
- Matching étendu : colonnes exactes, préfixes et regex.
- Audit enrichi : `strict_pass`, `errors`, `registry_version`, `ml_usage`, `leakage_risk`, `nan_policy` par groupe.
- Flags CLI sur `feature-registry-audit` :
  - `--enforce-feature-registry`
  - `--fail-on-unregistered-feature`
  - `--fail-on-non-pit-source`
- Flags CLI sur `silver-global-export` :
  - `--governance-root`
  - `--enforce-feature-registry`
  - `--fail-on-unregistered-feature`
  - `--fail-on-non-pit-source`
- Manifest Gold enrichi avec `feature_registry_audit`.
- Registry complétée pour : Deribit, Dune, aggTrades, bookTicker, mark/index/premium, lineage Gold, lineage interne.

## Usage recommandé

```powershell
python run.py silver-global-export `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-04-01 `
  --silver-root data_silver_all_deribit `
  --gold-root data_gold `
  --enforce-feature-registry `
  --fail-on-unregistered-feature `
  --fail-on-non-pit-source `
  --overwrite
```

Audit seul :

```powershell
python -m meta_data_factory.cli feature-registry-audit `
  --dataset-path data_gold\BTCUSDT\1h\gold_BTCUSDT_1h_2024-01-01_2024-04-01_all_sources.parquet `
  --enforce-feature-registry `
  --fail-on-unregistered-feature `
  --fail-on-non-pit-source
```

## Tests

```text
tests/test_sprint69_feature_registry_schema.py: 2 passed
tests/test_sprint67_production_causal_hardening.py: 4 passed
```

Les tests parquet stricts sont présents mais skip automatiquement si `pyarrow` n'est pas installé dans l'environnement de test.
