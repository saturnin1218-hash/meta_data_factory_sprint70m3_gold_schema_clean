# Sprint 40 — Macro multi-source fusion ALFRED + FRED

## Objectif
Permettre au pipeline `binance-macro-e2e` de construire un silver unique contenant simultanément :

- des séries `macroALFRED` avec vintages/révisions PIT, par exemple `CPIAUCSL`, `UNRATE`, `FEDFUNDS` ;
- des séries `macroFRED` daily/marché avec convention PIT conservatrice, par exemple `DGS10`, `DGS2`, `VIXCLS`, `SP500`, `BAMLH0A0HYM2`, `DTWEXBGS`.

## Changements

- Ajout de `--macro-source AUTO` à `binance-macro-e2e`.
- Routage automatique :
  - ALFRED : séries macro révisées connues (`CPIAUCSL`, `UNRATE`, `FEDFUNDS`, `M2SL`, etc.).
  - FRED : autres séries daily/marché.
- Ajout des overrides :
  - `--macro-alfred-series ...`
  - `--macro-fred-series ...`
- `silver-merge --macro-dataset auto` charge désormais `macroALFRED` **et** `macroFRED` quand les deux partitions existent.
- Le merge reste causal : `merge_asof(direction="backward")`, sans `nearest`.
- Diagnostic macro : dataset `macroALFRED+macroFRED` quand les deux sources sont chargées.

## Règles PIT

- ALFRED : `published_at/available_at = realtime_start` du vintage, puis le silver applique `macro_publication_lag`.
- FRED : `available_at = observation timestamp` proxy, puis le silver applique `macro_publication_lag`.
- Le merge utilise `effective_available_at = available_at + macro_publication_lag` en `backward` uniquement.
- Les séries révisables forcées vers FRED sont rejetées par défaut ; `--allow-fred-revised-proxy` existe seulement pour debug/non strict.
- Lag par défaut : `1D`, volontairement conservateur pour du backtest horaire.

## Commande recommandée

```powershell
python -m meta_data_factory.cli binance-macro-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines metrics fundingRate aggTrades `
  --macro-series CPIAUCSL UNRATE FEDFUNDS DGS10 DGS2 VIXCLS SP500 BAMLH0A0HYM2 DTWEXBGS M2SL `
  --macro-source AUTO `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver
```

## Tests

Tests ciblés macro exécutés :

```text
tests macro ciblés : 4 passed, 2 skipped dans cet environnement sans pyarrow.
```
