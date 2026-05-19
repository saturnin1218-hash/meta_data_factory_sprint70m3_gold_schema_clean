# Sprint 68 + 71 — Incremental Gold Export & Dependency Cache

## Objectif
Rendre l'export global Gold plus robuste, plus rapide et moins gourmand en RAM, tout en évitant les réutilisations dangereuses quand les Silver d'entrée changent.

## Ajouts
- `dependency_graph` dans le manifest Gold.
- `dependency_signature` calculée sur fichiers Silver sources + manifests Silver associés.
- Cache sûr : un Gold existant n'est réutilisé que si la signature des dépendances est identique.
- Nouveau `--gold-write-mode single-file|dataset`.
- Mode `dataset` : écrit des parts mensuelles indépendantes pour éviter le `pd.concat` massif.
- Nouveau `--no-cache` pour forcer le recalcul logique sans utiliser la signature.
- `GlobalExportResult` enrichi : `write_mode`, `cache_hit`.

## Commande recommandée scalable
```powershell
python run.py silver-global-export `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2026-01-01 `
  --silver-root data_silver_all_deribit `
  --gold-root data_gold `
  --gold-write-mode dataset `
  --enforce-feature-registry `
  --fail-on-unregistered-feature `
  --fail-on-non-pit-source
```

## Notes
- `single-file` reste le mode par défaut pour compatibilité arrière.
- `dataset` est recommandé pour longues périodes, multi-années et multi-sources.
