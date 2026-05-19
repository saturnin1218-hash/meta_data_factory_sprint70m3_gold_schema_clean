# Sprint 45 Hotfix 1 — Memory guard validation

## Correctif

- Validation stricte de `max_memory_percent` dans `SilverMergeEngine`.
- `0` ou `None` désactive le garde-fou mémoire.
- Les valeurs négatives ou supérieures à 100 déclenchent une erreur explicite.
- La validation est également appliquée côté orchestration `pipeline_full.py`.

## Raison

Le test `test_sprint45_silver_engine_exposes_memory_guard` attendait qu'une valeur invalide (`-1.0`) soit refusée. Le garde-fou mémoire ne validait pas explicitement cette configuration.

## Validation

```powershell
pytest -q tests/test_sprint45_memory_safe_silver.py -v
pytest -q
```
