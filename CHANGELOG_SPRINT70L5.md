# Sprint 70L5 — Event Bar Final Order Rescue Hotfix

## Correction

Le garde-fou anti silent-drop aggTrades/bookTicker est conservé, mais un dernier fallback déterministe est exécuté **avant** l'exception.

Quand le merge exact/bucket retourne 0 ligne alors que l'agrégation événementielle produit bien les mêmes barres que les klines, le moteur peut rattacher les colonnes event-driven par ordre si toutes les conditions sont vraies :

- même nombre de lignes gauche/droite ;
- même symbole unique ;
- timestamps monotones ;
- source déjà agrégée en barres ;
- aucune feature alpha ajoutée.

## Objectif

Éviter un faux `agg_trade_count=0 partout`, tout en empêchant un silent-drop complet lorsque le problème vient uniquement d'un drift de label/timestamp entre Polars/Pandas/Parquet.
