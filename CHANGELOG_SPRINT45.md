# Sprint 45 — Memory Safe Silver

Objectif: éviter les crashs machine observés sur `bookTicker`/`aggTrades` en stress test multi-mois.

## Changements

- Agrégation silver `bookTicker` partition-par-partition au lieu d'un concat global des évènements.
- Agrégation silver `aggTrades` partition-par-partition au lieu d'un concat global des évènements.
- Utilisation `scan_parquet()` + `collect(engine="streaming")` sur chaque partition événementielle.
- Libération mémoire explicite après chaque partition (`del` + `gc.collect()`).
- Logs mémoire best-effort via `psutil` si disponible.
- Garde-fou mémoire avant chaque mois silver via `--max-memory-percent`.
- Warning automatique pour les runs longs avec datasets événementiels.
- Tests dédiés Sprint 45 pour le mode partition-by-partition.

## Nouvelle option CLI

```powershell
--max-memory-percent 88
```

- Défaut: `88`
- Mettre `0` pour désactiver le garde-fou.

## Validation recommandée

```powershell
pytest -q
pytest -q tests/test_sprint45_memory_safe_silver.py -v
```

Puis lancer un stress test progressif par 1 à 3 mois avant de retenter des périodes multi-années.
