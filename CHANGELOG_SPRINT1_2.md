# Sprint 1 + 2

## Sprint 1
- `pipeline.py` : batch résilient, erreurs normalisées par étape, résultats batch structurés.
- `cli.py` : validation du JSON batch, payload batch enrichi, code de sortie `2` en succès partiel.

## Sprint 2
- `bronze_store.py` : écriture bundle parquet+manifest via staging temporaire, détection des états partiels.
- `silver_merge.py` : même logique côté silver, manifest enrichi avec couverture/staleness, détection des bundles incohérents.
