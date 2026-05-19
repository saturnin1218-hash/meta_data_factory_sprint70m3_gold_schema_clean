# Sprint 48 — bookTicker Fast Aggregator

## Objectif

Accélérer le traitement Bronze du dataset event-driven `bookTicker` sans revenir à un chargement complet en mémoire.

## Changements principaux

- Ajout du mode `--bookticker-fast`.
- Ajout du mode `--bookticker-no-std` pour désactiver les écarts-types coûteux dans le fast path.
- Agrégation streaming bookTicker vectorisée par chunk.
- Réduction chunk -> états horaires avant fusion Python.
- Support d'un reducer Polars lorsque `--parser-engine polars` et `--bookticker-fast` sont utilisés, avec fallback pandas vectorisé sûr.
- Passage possible en `ProcessPoolExecutor` pour le bronze bookTicker fast quand `--bronze-workers > 1`.
- Manifest enrichi : `fast_mode`, `compute_std`, `engine` dans `bookticker_streaming_stats`.

## Commande recommandée

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw_bt48_2m `
  --bronze-root data_bronze_bt48_2m `
  --silver-root data_silver_bt48_2m `
  --fetch-workers 1 `
  --bronze-workers 2 `
  --parser-engine polars `
  --bookticker-streaming `
  --bookticker-fast `
  --bookticker-no-std `
  --overwrite
```

## Tests ciblés validés dans l'environnement de patch

```text
tests/test_sprint45_memory_safe_silver.py
tests/test_sprint46_fetch_hardening.py
tests/test_sprint47_bookticker_streaming.py
tests/test_sprint48_bookticker_fast.py

6 passed, 5 skipped
```

Le test complet `pytest -q` a été lancé mais n'a pas terminé dans la fenêtre d'exécution disponible ici.
