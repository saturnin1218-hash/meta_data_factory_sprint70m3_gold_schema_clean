# Sprint 33 — Macro hardening & secret-manager finalisation

## Corrections livrées

- Ajout réel de `.env.example` au package.
- Ajout d'un test de packaging qui vérifie la présence de `.env.example`.
- `--api-key` reste supporté pour compatibilité, mais il est marqué comme déconseillé dans l'aide CLI.
- Ajout de `--macro-publication-lag` sur `silver-merge`.
  - Défaut: `1D`, plus conservateur pour les séries FRED/ALFRED dont `realtime_start` est daté au jour sans heure de publication exacte.
  - `0s` reste disponible pour debug/reproduction de l'ancien comportement.
- Le merge macro utilise maintenant `published_at = realtime_start + macro_publication_lag`.
- Écriture bronze macro atomique: parquet temporaire + `os.replace`, manifest temporaire + `os.replace`.
- Manifest macro enrichi: hash SHA-256 des raw inputs, vintages par série, output_type ALFRED, requêtes sans clé API, config fingerprint.

## Sécurité

- La clé API n'est pas stockée dans les raw JSON.
- La clé API n'est pas stockée dans les manifests.
- Les requêtes consignées dans le manifest sont explicitement sanitizées.
