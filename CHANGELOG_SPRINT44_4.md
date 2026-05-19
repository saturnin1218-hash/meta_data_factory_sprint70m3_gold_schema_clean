# Sprint 44.4 — optimisation silver bookTicker/aggTrades

## Objectif
Réduire le temps silver quand `bookTicker` et `aggTrades` sont présents, sans changer la sémantique anti-lookahead.

## Modifications
- Ajout d'un chemin silver Polars direct pour `bookTicker` : lecture Parquet projetée, filtrage temporel, agrégation dynamique, conversion Pandas uniquement après agrégation.
- Ajout d'un chemin silver Polars direct pour `aggTrades` : lecture Parquet projetée, filtrage temporel, agrégation dynamique, conversion Pandas uniquement après agrégation.
- Suppression du coût principal : matérialisation complète des flux évènementiels denses en Pandas avant agrégation.
- Préservation des colonnes silver existantes et des colonnes de disponibilité stricte : `_bookticker_feature_available_at`, `_aggtrades_feature_available_at`, etc.
- Préservation de la causalité : les merges continuent d'utiliser `feature_available_at` en mode `--strict-feature-availability`.

## Point important
Le chemin rapide conserve les événements avec timestamps dupliqués avant agrégation. C'est plus correct pour les flux évènementiels que le dédoublonnage timestamp-level utilisé par le loader générique.

## Tests
- `tests/test_sprint44_4_silver_event_polars.py`
