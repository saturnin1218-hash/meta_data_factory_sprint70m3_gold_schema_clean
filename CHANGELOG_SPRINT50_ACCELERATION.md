# Sprint 50 — Accélération et réutilisation validée

## Ajouts

- `--reuse-bronze` : saute Raw→Bronze si le parquet et le manifest Bronze existent et sont cohérents (`storage_layer=bronze`, `write_state=complete`, dataset/symbol/interval/date_token, `row_count>0`).
- `--reuse-silver` : saute le merge mensuel Silver si le bundle Silver mensuel est complet et cohérent.
- `--reuse-raw-mode {fast,verified}` :
  - `fast` conserve le fast-skip existant mais utilise un cache de validation ZIP si disponible ;
  - `verified` force la validation ZIP + SHA puis met à jour le cache.
- Cache RAW persistant : `.raw_zip_validation_cache.json` sous `raw_root`, indexé par chemin + taille + mtime.
- `--bookticker-direct-bronze` : alias explicite pour le chemin direct ZIP→barres Bronze, sans charger tout le CSV événementiel en mémoire.
- Benchmarks dans les manifests Bronze/Silver : durée de stage, reuse activé/réutilisé, timestamp d’annotation.

## Compatibilité

- Les anciens flags restent valides.
- Le mode par défaut de `--reuse-raw` reste `fast` pour ne pas casser les performances existantes.
- Les tests existants passent : `119 passed, 15 skipped`.

## Commande recommandée rapide

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --fetch-workers 1 `
  --bronze-workers 3 `
  --parser-engine polars `
  --bookticker-direct-bronze `
  --bookticker-fast `
  --bookticker-no-std `
  --reuse-raw `
  --reuse-raw-mode fast `
  --reuse-bronze `
  --reuse-silver
```

## Commande stricte RAW

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --parser-engine polars `
  --bookticker-direct-bronze `
  --bookticker-fast `
  --bookticker-no-std `
  --reuse-raw `
  --reuse-raw-mode verified `
  --reuse-bronze `
  --reuse-silver
```
