# Sprint 49.2 — Reuse Raw Fast Skip Hotfix

## Objectif
Réduire le temps de fetch en mode `--reuse-raw` lorsque les ZIP Binance Vision existent déjà localement.

## Corrections
- `--reuse-raw` garde la priorité sur `--overwrite` pour l'étape fetch via `fetch_overwrite = overwrite and not reuse_raw`.
- Ajout d'un fast path `skip_existing_validation=True` côté downloader pour éviter, en reuse, la réouverture ZIP + SHA256 de centaines de gros fichiers.
- Les enregistrements manifest indiquent `reuse_raw_fast_skip=true`, `sha256=null`, `zip_valid=null`, `csv_count=null` pour signaler le skip metadata-only.
- Compatibilité conservée avec les tests/monkeypatches historiques de `download_item(item, overwrite=...)`.

## Résultat attendu
Sur un raw-root déjà rempli :

```text
downloaded = 0
skipped_exists = 122
fetch reuse << 5m27, typiquement quelques secondes à dizaines de secondes selon disque/antivirus
```

## Commande recommandée
Ne pas utiliser `--overwrite` pour un benchmark reuse pur ; si présent, `--reuse-raw` protège tout de même le raw fetch.
