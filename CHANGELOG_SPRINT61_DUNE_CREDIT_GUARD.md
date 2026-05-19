# Sprint 61 — Dune Credit Guard + Incremental Cache

Objectif: réduire la consommation de crédits Dune sans dégrader la qualité des données.

## Ajouts

- `--dry-run-cost-plan` sur `dune-fetch`: affiche le plan coût/cache sans appel API.
- `--max-dune-queries-per-run` par défaut à `1`: force l'usage du corepack mutualisé sauf override explicite.
- `--max-dune-days-per-run` par défaut à `31`: évite les longues fenêtres coûteuses.
- `--force-dune-execute`: requis pour relancer volontairement l'API Dune lorsque les garde-fous bloquent.
- Cache strict par manifest: si `query_hash`, `start`, `end` et granularité concordent, le RAW est réutilisé automatiquement.
- Protection overwrite: `--overwrite` ne relance plus Dune si un RAW existe, sauf avec `--force-dune-execute`.

## Commande recommandée

```powershell
python run.py dune-fetch `
  --metrics dune_corepack_v1 `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --granularity 1d `
  --raw-root data_raw_dune `
  --dry-run-cost-plan
```

Puis exécution réelle seulement si le plan est acceptable:

```powershell
python run.py dune-fetch `
  --metrics dune_corepack_v1 `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --granularity 1d `
  --raw-root data_raw_dune
```

## Tests

```powershell
pytest -q tests/test_sprint59_dune_fetch_skeleton.py tests/test_sprint59_2_dune_bronze.py tests/test_sprint59_3_dune_silver.py tests/test_sprint60_dune_cost_optimization.py tests/test_sprint61_dune_credit_guard.py
```

Résultat attendu: `18 passed`.
