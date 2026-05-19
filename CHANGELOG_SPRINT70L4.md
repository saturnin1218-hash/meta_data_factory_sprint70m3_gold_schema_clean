# Sprint 70L4 — Event Bar Ordinal Rescue Hotfix

## Objectif
Corriger le cas où `aggTrades` / `bookTicker` produisent bien des barres horaires, mais où le merge Silver retourne `matched_rows=0` à cause d'un désalignement de labels temporels.

## Changements
- Ajout d'un fallback `bucket_on_epoch_interval_no_shift` avant le fallback `right_shifted_minus_one_bar`.
- Sélection du meilleur fallback au lieu d'arrêter au premier match partiel.
- Ajout d'un dernier recours strictement borné : `ordinal_position_same_symbol_same_length_same_bar_delta`.
- Ce fallback n'est activé que si :
  - exact merge = 0,
  - bucket merge = 0,
  - même symbole unique,
  - même nombre de lignes,
  - timestamps monotones,
  - pas de trous dans la grille horaire,
  - même pas de temps inféré.
- Le garde-fou anti silent-drop reste actif.

## Tests
- `tests/test_sprint70l3_event_bar_close_label_merge.py`
- `tests/test_sprint70g_aggtrades_silent_drop.py`

Résultat sandbox : `4 passed`.
