# Sprint 38 — Macro ALFRED null vintage PIT fix

## Bug corrigé
ALFRED `output_type=2` renvoie un format wide avec des cellules vides (`.`) pour les observations qui n'étaient pas encore connues à une date de vintage. Les versions précédentes pouvaient matérialiser ces cellules en lignes `published_at` non nulles mais `value` nulles.

Impact : au merge silver PIT, une ligne vide pouvait masquer la dernière valeur macro réellement connue, produisant `macro_*_published_at` rempli mais `macro_*_value` à `NaN`.

## Correctifs
- Le parser ALFRED/FRED ne matérialise plus les lignes macro sans valeur exploitable.
- Le chargeur macro silver filtre aussi défensivement les lignes `value` nulles.
- Le merge macro PIT filtre également les valeurs nulles avant `merge_asof`.
- Ajout de tests de non-régression pour empêcher qu'une cellule ALFRED vide masque une valeur macro précédente.

## Tests
- Suite complète locale : `95 passed, 4 skipped`.
- Les skips sont liés aux dépendances optionnelles/environnement.
