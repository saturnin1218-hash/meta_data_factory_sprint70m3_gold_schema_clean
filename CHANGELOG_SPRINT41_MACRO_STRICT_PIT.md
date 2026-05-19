# Sprint 41 — Macro strict PIT anti-lookahead

## Objectif
Durcir la Priorité 1 : empêcher qu'une série macro révisable soit utilisée en backtest avec une vue FRED current/revised non PIT.

## Changements principaux

- Ajout des métadonnées de disponibilité macro :
  - `available_at`
  - `vintage_date`
  - `availability_policy`
  - `availability_quality`
  - `revision_policy`
  - `revision_index`
  - `is_initial_release`
  - `is_revision`
- Le silver merge utilise maintenant `effective_available_at = available_at + macro_publication_lag`.
- `merge_asof` reste strictement `direction="backward"`.
- `macro_dataset` est normalisé de façon insensible à la casse (`AUTO`, `auto`, etc.).
- Les séries macro révisables sont routées vers ALFRED en mode strict : `CPIAUCSL`, `UNRATE`, `FEDFUNDS`, `M2SL`, `WM2NS`, `GDP`, etc.
- Si l'utilisateur force une série révisable via FRED, le pipeline échoue par défaut avec une erreur explicite.
- Nouveau flag de debug/non strict : `--allow-fred-revised-proxy`.
- Correction de la configuration `binance-macro-e2e` : le silver reçoit maintenant l'union effective des séries routées ALFRED + FRED, et pas seulement `args.macro_series`.

## Règle anti-lookahead

- ALFRED : disponibilité basée sur le vintage historique (`realtime_start`).
- FRED : disponibilité proxy basée sur l'observation, réservée aux séries daily/marché ou au debug explicite.
- Aucune valeur macro ne peut être jointe avant `effective_available_at`.

## Tests exécutés

```text
PYTHONPATH=src pytest -q \
  tests/test_sprint40_macro_multisource_fusion.py::test_auto_macro_routing_splits_alfred_and_fred_series \
  tests/test_sprint40_macro_multisource_fusion.py::test_strict_macro_rejects_revised_series_forced_to_fred \
  tests/test_sprint38_macro_non_null_pit.py::test_alfred_wide_parser_drops_blank_future_vintage_cells \
  tests/test_sprint38_macro_non_null_pit.py::test_macro_merge_does_not_let_null_latest_observation_mask_previous_known_value

4 passed
```
