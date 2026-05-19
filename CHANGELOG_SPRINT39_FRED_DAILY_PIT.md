# Sprint 39 — Correction PIT macroFRED daily + README explicite

## Corrections

- `macroFRED` n'utilise plus `realtime_start/realtime_end` de la réponse FRED classique comme date de disponibilité historique.
- Pour les séries FRED classiques daily/market (`DGS10`, `DGS2`, `VIXCLS`, `SP500`, etc.), le bronze pose maintenant :
  - `timestamp = date d'observation`,
  - `published_at = timestamp`,
  - `realtime_start = timestamp`,
  - `realtime_end = NaT`.
- Le Silver ajoute ensuite `--macro-publication-lag` avant le merge causal. Avec le défaut `1D`, une observation daily du 2024-01-02 devient disponible le 2024-01-03.
- ALFRED reste inchangé : `published_at = realtime_start` car `realtime_start` représente le vintage.

## Pourquoi

FRED classique peut renvoyer des champs `realtime_start/realtime_end` correspondant à la fenêtre actuelle de récupération. Utiliser cette date comme `published_at` rendait les séries daily historiques inutilisables en backtest, car une observation 2024 pouvait être considérée disponible seulement à la date d'exécution 2026.

## Tests

- Tests ciblés macro : `5 passed, 2 skipped` dans l'environnement de patch.
