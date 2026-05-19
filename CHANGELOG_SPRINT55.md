# Sprint 55 — Orchestrateur multisource + reuse + paid API + performance

## Ajouté

- Nouvelle commande unique : `binance-macro-defillama-e2e`.
- Reuse harmonisé :
  - `--reuse-raw`
  - `--reuse-bronze`
  - `--reuse-silver`
- DefiLlama HTTP 402 : les endpoints payants sont skippés proprement par défaut avec `status=skipped_requires_paid_api`.
- Option `--fail-on-paid-api-required` pour transformer un 402 en erreur bloquante.
- Métriques de performance ajoutées aux résultats/manifests DefiLlama : durée, rows/sec, reused.

## Validé

- Tests ciblés Sprint 55 : `4 passed`.
- Tests rapides hors integration/slow : `140 passed, 21 skipped`.

## Exemple

```powershell
python run.py binance-macro-defillama-e2e `
  --symbol ETHUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-15 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets stablecoins chain_tvl perp_volumes `
  --feature-mode core `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --output-root data_silver_defillama `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --defillama-workers 1 `
  --overwrite
```

`perp_volumes` sera automatiquement marqué `skipped_requires_paid_api` si l'API gratuite renvoie HTTP 402.
