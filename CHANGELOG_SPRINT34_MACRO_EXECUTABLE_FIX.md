# Sprint 34 — Macro executable hardening fix

Corrections appliquées après audit du ZIP Sprint 33.

## Corrections

- Ajout réel de `.env.example` dans le package livré.
- Ajout de `macroALFRED` dans les hints de projection/parquet du silver merge.
- Correction de la traçabilité manifest : distinction entre `macro`, `macroFRED` et `macroALFRED` dans `source_presence`, `coverage_report` et `source_diagnostics`.
- Correction du chargement macro : les observations macro ne sont plus filtrées par `timestamp` d'observation uniquement. Le chargement tient compte de `published_at`, afin de conserver une ancienne observation macro encore connue pendant le mois crypto courant.
- Correction de la lecture parquet avec pyarrow : fallback propre en lecture complète si une projection demande une colonne optionnelle absente.

## Anti-lookahead

- Macro : merge causal backward sur `published_at = realtime_start + macro_publication_lag`.
- ALFRED : les vintages sont conservés ; à chaque timestamp crypto, seule la dernière vintage publiée est visible.
- Liqbars : la convention précédente est conservée ; une barre agrégée n'est disponible qu'après son close/publication time.
- Aucun fallback `nearest` n'est réintroduit.

## Validation

Suite complète lancée avec `pyarrow` disponible :

```text
96 passed in 16.51s
```
