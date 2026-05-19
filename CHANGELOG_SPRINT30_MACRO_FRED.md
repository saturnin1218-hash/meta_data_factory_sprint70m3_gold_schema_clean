# Sprint 30 — Macro data V1: FRED → raw → bronze → silver PIT-safe

## Objectif

Ajouter une première intégration macro robuste au pipeline, sans casser l'architecture Binance existante.

## Source intégrée

- `FRED` via endpoint `fred/series/observations`.
- Séries par défaut :
  - `FEDFUNDS`
  - `DGS2`
  - `DGS10`
  - `T10Y2Y`
  - `CPIAUCSL`
  - `UNRATE`
  - `DTWEXBGS`
  - `VIXCLS`

## Nouvelles commandes CLI

### Télécharger les raw JSON FRED

```powershell
$env:FRED_API_KEY="VOTRE_CLE_API"
python -m meta_data_factory.cli macro-fred-fetch `
  --series FEDFUNDS DGS10 CPIAUCSL UNRATE DTWEXBGS VIXCLS `
  --start 2024-01-01 `
  --end 2024-12-31 `
  --raw-root data_raw_macro
```

### Convertir FRED raw → bronze

```powershell
python -m meta_data_factory.cli macro-fred-to-bronze `
  --raw-paths data_raw_macro\FRED\FEDFUNDS\FRED_FEDFUNDS_2024-01-01_2024-12-31.json `
              data_raw_macro\FRED\DGS10\FRED_DGS10_2024-01-01_2024-12-31.json `
  --bronze-root data_bronze `
  --date-token 2024-01
```

### E2E macro FRED

```powershell
python -m meta_data_factory.cli macro-fred-e2e `
  --series FEDFUNDS DGS10 CPIAUCSL UNRATE DTWEXBGS VIXCLS `
  --start 2023-01-01 `
  --end 2024-01-31 `
  --date-token 2024-01 `
  --raw-root data_raw_macro `
  --bronze-root data_bronze
```

### Joindre macroFRED au silver Binance

```powershell
python -m meta_data_factory.cli silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --macro-series FEDFUNDS DGS10 CPIAUCSL UNRATE DTWEXBGS VIXCLS `
  --macro-tolerance 370D `
  --overwrite
```

## Sémantique PIT

- `timestamp` macro = date d'observation économique.
- `published_at` macro = `realtime_start` FRED.
- Le merge silver utilise uniquement `published_at` en `merge_asof backward`.
- Une valeur macro observée le 1er janvier mais publiée le 2 janvier ne peut pas être visible sur une ligne Binance du 1er janvier.

## Colonnes silver générées

Exemple pour `FEDFUNDS` :

- `macro_fedfunds_value`
- `macro_fedfunds_published_at`
- `macro_fedfunds_observation_date`
- `macro_fedfunds_publication_age_seconds`
- `macro_fedfunds_observation_age_seconds`

## Tests ajoutés

- `tests/test_sprint30_macro_fred.py`
- Vérifie que `realtime_start` devient `published_at`.
- Vérifie que le merge silver macro est causal et ne fuite pas via la date d'observation.

## Limites assumées de la V1

- FRED nécessite une clé API via `--api-key` ou `FRED_API_KEY`.
- Pas encore d'intégration Yahoo Finance / FRED bulk / ALFRED complet.
- Le silver E2E Binance ne télécharge pas automatiquement la macro : on prépare d'abord `macroFRED` bronze, puis `silver-merge` le joint.
