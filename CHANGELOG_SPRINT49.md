# Sprint 49 — Fetch reuse + bookTicker Fast V2

Objectif: réduire le temps total après le benchmark Sprint 48 en ciblant les deux goulots restants mesurés:

- fetch Binance Vision encore autour de 23 minutes sur 2 mois lorsqu'on relance avec `--overwrite`;
- bronze bookTicker encore autour de 33 minutes malgré le fast aggregator Sprint 48.

## Ajouts

### 1. `--reuse-raw`

Permet de régénérer Bronze/Silver avec `--overwrite` sans retélécharger les ZIP RAW déjà présents.

Exemple:

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw_bt48_2m `
  --bronze-root data_bronze_bt49_2m `
  --silver-root data_silver_bt49_2m `
  --fetch-workers 1 `
  --bronze-workers 2 `
  --parser-engine polars `
  --bookticker-streaming `
  --bookticker-fast `
  --bookticker-no-std `
  --bookticker-engine auto `
  --reuse-raw `
  --overwrite
```

Le fetch passe alors en `skipped_exists` pour les ZIP déjà présents.

### 2. `--bookticker-engine auto|pandas|polars`

Le Sprint 48 forçait le reducer Polars quand `--parser-engine polars` était actif. Sur Windows, le coût de conversion `pandas chunk -> polars chunk` peut dominer. Le Sprint 49 ajoute un choix explicite:

- `auto`: privilégie le reducer pandas vectorisé, généralement plus rapide dans ce pipeline chunké Windows;
- `pandas`: force le reducer pandas vectorisé;
- `polars`: force le reducer Polars Sprint 48.

## Compatibilité

- Le mode Polars reste disponible.
- Les manifests conservent `bookticker_streaming_stats.engine`.
- Les flags Sprint 47/48 restent compatibles.

## Tests ciblés exécutés

```text
tests/test_sprint48_bookticker_fast.py
tests/test_sprint47_bookticker_streaming.py

2 passed, 3 skipped
```
