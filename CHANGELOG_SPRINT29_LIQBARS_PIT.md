# Sprint 29 — Liqbars PIT hardening

## Objectif
Sécuriser le merge des `liquidationSnapshotBars` / `PERPliquidationSnapshotBars` contre le lookahead.

## Changements

### 1. Merge liqbars causal-only
- Suppression du merge exact sur `timestamp` pour les liqbars.
- Suppression du fallback `direction="nearest"`.
- Le merge Silver utilise maintenant uniquement un `merge_asof(..., direction="backward")` sur le temps de publication causal.

### 2. Convention temporelle explicite
Pour les bars agrégées de liquidation :

- `timestamp` = ouverture de la barre agrégée ;
- `liq_bar_open_time` = ouverture de la barre ;
- `liq_bar_close_time` = fermeture / fin de connaissance de la barre ;
- `liq_published_at` = instant causal de disponibilité utilisé par le merge Silver.

Conséquence : une barre 10:00-10:15 ne peut enrichir la ligne Silver 10:00. Elle devient disponible à 10:15.

### 3. Tests ajustés
Les tests qui validaient implicitement un enrichissement à l'ouverture de la bougie ont été corrigés pour refléter le comportement PIT-safe.

## Validation
- Tests ciblés liqbars/bookTicker/snapshot/15m : `10 passed`.
- Suite complète lancée mais interrompue par timeout dans l'environnement d'exécution autour d'un test Polars non lié au patch ; les tests ciblés du périmètre modifié passent.
