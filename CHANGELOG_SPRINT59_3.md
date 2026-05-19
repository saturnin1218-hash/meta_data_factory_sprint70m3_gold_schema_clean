# Sprint 59.3 — Dune Silver Merge

## Ajouts

- Nouveau module `meta_data_factory.normalization.dune_silver`.
- Nouvelle commande CLI `dune-silver-merge`.
- Merge causal `merge_asof(..., direction="backward")` depuis Bronze Dune vers une Silver existante.
- Export séparé sous `data_silver_dune` pour préserver la Silver originale.
- Diagnostics Dune ajoutés au manifest Silver enrichi.
- Skip propre des métriques Dune sans Bronze disponible.
- Contrôle bloquant `negative_age_count == 0`.
- Scope volontairement limité aux valeurs brutes : aucune feature dérivée en Sprint 59.3.

## Modes d'availability

- `reconstructed_hourly` par défaut : `effective_available_at = timestamp + publication_lag`.
  - Mode recommandé pour backtests historiques causal-safe avec exports Dune backfill.
- `bronze_strict` : utilise `effective_available_at` issu du Bronze.
  - Mode strict API/execution-time, utile en production live mais souvent sans couverture sur historique backfill.

## Commande

```powershell
python run.py dune-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --metrics stablecoin_net_issuance cex_stablecoin_netflow btc_cex_netflow eth_cex_netflow whale_to_cex_flow `
  --binance-silver-root data_silver_all `
  --dune-bronze-root data_bronze `
  --output-root data_silver_dune `
  --granularity 1h `
  --tolerance 48h `
  --availability-mode reconstructed_hourly `
  --overwrite
```

## Tests

```powershell
pytest -q tests/test_sprint59_dune_fetch_skeleton.py tests/test_sprint59_2_dune_bronze.py tests/test_sprint59_3_dune_silver.py
```

Résultat attendu : `9 passed`.
