# Sprint 46 — AggTrades Streaming + Fetch Hardening

## Inclus dans ce ZIP

- Fetch Binance Vision durci pour Windows.
- Cap de sécurité automatique sur `fetch-workers` sous Windows : par défaut max 2 workers.
- Opt-out possible : `MDF_ALLOW_UNSAFE_FETCH_WORKERS=1`.
- Retry HTTP plus robuste sur statuts temporaires : 408, 425, 429, 500, 502, 503, 504.
- Backoff avec jitter pour éviter les collisions de retries.
- Shutdown propre du pool de workers fetch en cas d'interruption.
- Résultats d'erreurs worker structurés avec contexte dataset/symbol/date/url.
- Manifest download enrichi : tentative, durée, max_retries.
- Tests Sprint 46 ajoutés.

## Note importante

Le Sprint 46 est volontairement conservateur : il sécurise le fetch parallèle instable observé sous Windows, sans changer la sémantique PIT/QA validée au Sprint 45. L'optimisation profonde `aggTrades` streaming/chunk-by-chunk reste la suite logique si le bronze `aggTrades` devient le goulet principal.

## Configuration stable recommandée Windows

```powershell
--fetch-workers 2 `
--bronze-workers 2 `
--parser-engine polars `
--parquet-engine polars `
--aggtrades-engine polars `
--strict-feature-availability
```

Pour forcer 4 workers malgré le garde-fou :

```powershell
$env:MDF_ALLOW_UNSAFE_FETCH_WORKERS="1"
```

