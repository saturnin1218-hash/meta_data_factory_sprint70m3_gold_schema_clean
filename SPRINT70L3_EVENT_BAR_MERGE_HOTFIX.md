# Sprint 70L3 — Event-driven bar merge hotfix

Objectif: corriger le cas où `aggTrades`/`bookTicker` sont bien agrégés en barres horaires mais ne matchent aucune ligne Silver.

## Correctifs

- Conservation du merge exact `timestamp + symbol` en premier.
- Ajout d'un fallback strict pour sources event-driven uniquement (`aggTrades`, `bookTicker`).
- Le fallback n'accepte pas les timestamps intrabar arbitraires.
- Il ne sauve que le cas sûr où les barres source sont alignées sur une frontière horaire mais labellisées à la clôture au lieu de l'ouverture.
- Le fallback shift alors la source de `-1 bar` et merge sur bucket temporel canonique.
- Les diagnostics `merge_semantics`, `matched_rows`, `coverage` permettent de voir si le fallback a été utilisé.

## Tests ajoutés

- `test_sprint70l3_event_bar_close_label_merge.py`

Validation locale sandbox:

```text
11 passed, 2 skipped
```
