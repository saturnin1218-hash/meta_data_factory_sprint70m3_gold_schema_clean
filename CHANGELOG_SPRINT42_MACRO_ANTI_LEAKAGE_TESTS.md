# Sprint 42 — Macro anti-leakage tests

Ajout d’une batterie de tests anti-leakage macro PIT :

- une observation ALFRED n’est pas visible avant `available_at + macro_publication_lag` ;
- une révision ALFRED future ne contamine pas les lignes de marché antérieures à sa publication ;
- `pit_as_of` bloque les révisions futures même pour des lignes de marché plus tardives ;
- les séries FRED proxy respectent exactement la frontière du `macro_publication_lag` ;
- les lags négatifs sont rejetés ;
- le loader macro ignore les rows non encore disponibles pour le mois demandé ;
- correction défensive : le `merge_asof` macro trie maintenant explicitement sur `effective_available_at`, c’est-à-dire la clé réelle du merge causal.

