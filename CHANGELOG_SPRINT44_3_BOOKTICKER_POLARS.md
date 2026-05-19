# Sprint 44.3 — Optimisation bookTicker Polars

Objectif : réduire le goulot bronze identifié par les logs Sprint 44.2 sur `bookTicker`.

## Changements

- `binance-e2e` ne force plus `bookTicker` en Pandas quand `--parser-engine polars` est demandé.
- En mode `--parser-engine auto`, `bookTicker` est résolu automatiquement en `polars` si Polars est installé.
- Ajout de l'adapter bronze Polars natif pour `bookTicker` : `mid_price`, `spread`, `imbalance` sont calculés sans conversion Pandas.
- Ajout d'une QA raw Polars dédiée pour `bookTicker` afin d'éviter le `df.to_pandas()` sur les flux volumineux.
- Ajout de tests de non-régression Sprint 44.3.

## Compatibilité

- Schéma bronze `bookTicker` conservé.
- Aucun changement de sémantique PIT/silver.
- Si Polars n'est pas installé, `auto` reste compatible avec le chemin existant.

## Commande benchmark recommandée

```powershell
Remove-Item -Recurse -Force data_raw_test,data_bronze_test,data_silver_test -ErrorAction SilentlyContinue

python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-02-01 `
  --end 2024-02-03 `
  --datasets klines aggTrades bookTicker fundingRate metrics `
  --strict-feature-availability `
  --parser-engine auto `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --overwrite
```

Dans les logs, vérifier :

```text
Parser engine auto résolu en polars pour bookTicker
Bronze dataset bookTicker terminé ... parser_engine=polars
```
