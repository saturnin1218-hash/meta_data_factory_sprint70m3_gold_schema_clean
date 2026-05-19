# CHANGELOG Sprint 5 - Hardening final

## Correctifs principaux
- fetcher: un ZIP existant invalide n'est plus silencieusement marqué `skipped_exists`; il remonte désormais `error_existing_invalid`.
- fetcher: append manifest protégé par verrou de fichier best-effort pour réduire les corruptions en concurrence légère.
- pipeline/cli: validation sémantique renforcée des items batch et du mode single (`dataset`, `interval`, `date_token`, `zip_path`, `symbol`).
- CLI fetch: sortie `partial` + code retour 2 si des erreurs de téléchargement sont détectées.
- pyproject: dépendances de dev et configuration pytest ajoutées.

## Tests ajoutés
- invalid existing ZIP -> erreur coercitive
- valid existing ZIP -> skip normal
- validation batch interval/dataset
- batch continue après une entrée invalide
- surface d'erreur parquet backend côté bronze
