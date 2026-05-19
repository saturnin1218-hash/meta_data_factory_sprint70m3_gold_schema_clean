# Sprint 43 — Logs de fallback explicites

Objectif: supprimer les fallbacks silencieux qui masquaient les retours Polars→Pandas ou projection→lecture complète.

## Changements

- Ajout de logs `WARNING` sur les fallbacks parser Binance Polars→Pandas.
- Ajout de logs `WARNING` sur `bookTickerBars` Polars→Pandas.
- Ajout de logs `WARNING` sur lecture parquet projetée→lecture complète dans `silver_merge`.
- Ajout de logs `WARNING` sur scan parquet Polars→Pandas dans `silver_merge`.
- Ajout de tests de non-régression via `caplog`.

## Règle production

Un fallback reste autorisé pour préserver la robustesse, mais il ne doit plus être invisible: la cause, le chemin/fichier et le contexte minimal doivent apparaître dans les logs.
