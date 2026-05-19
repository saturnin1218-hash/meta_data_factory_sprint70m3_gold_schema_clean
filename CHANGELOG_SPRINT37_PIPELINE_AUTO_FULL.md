# Sprint 37 — Pipeline auto full Binance + Macro

## Objectif
Ajouter une commande unique pour exécuter la chaîne complète :

1. téléchargement macro FRED/ALFRED,
2. matérialisation bronze macro sur chaque mois demandé,
3. téléchargement Binance Vision,
4. conversion raw → bronze,
5. silver merge PIT-safe crypto + macro.

## Nouvelle commande

```powershell
python -m meta_data_factory.cli binance-macro-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines metrics fundingRate aggTrades `
  --macro-series CPIAUCSL UNRATE FEDFUNDS `
  --macro-source ALFRED `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver
```

## Sécurité temporelle

- ALFRED reste la source recommandée pour les backtests PIT.
- Les vintages macro sont fusionnés avec `published_at = realtime_start + macro_publication_lag`.
- Le lag macro par défaut reste `1D`.
- La commande matérialise les fichiers bronze macro pour chaque `date_token` silver demandé afin que `silver-merge` trouve bien `macroALFRED/GLOBAL/na/YYYY/MM`.

## Secret manager

La clé FRED/ALFRED n'est pas codée en dur. Elle est lue via :

- `.env` local,
- variable d'environnement `FRED_API_KEY`,
- ou `--api-key` uniquement pour debug ponctuel.

## Tests

Suite complète validée : `97 passed`.
