# Sprint 67 — Production Causal Hardening

Objectif : verrouiller le pipeline pour un usage recherche/backtest/ML sans fuite temporelle involontaire.

## Changements principaux

- `--strict-feature-availability` est maintenant actif par défaut sur les commandes Silver/e2e.
- Nouveau mode par défaut `--research-safe` / `--prod-safe`.
- Nouveau mode d'opt-out explicite `--legacy-unsafe-mode` + `--legacy-non-strict-feature-availability` pour debug uniquement.
- `--allow-forward-debug` Deribit est bloqué par défaut hors confirmation `--debug-allow-non-pit`.
- Les manifests Silver incluent désormais `causality_verdict` :
  - `causality_status`
  - `lookahead_risk`
  - `research_safe`
  - `pit_safe`
  - `negative_age_count`
  - `forward_debug_used`
- Le full pipeline config utilise `strict_feature_availability=True` par défaut.
- Le test Gold Sprint 62 est corrigé pour refléter l'ordre Sprint 66.2 : Deribit > Dune > YFinance > DefiLlama > Base Silver.

## Commande recommandée

```powershell
python run.py binance-macro-defillama-yfinance-dune-deribit-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines metrics fundingRate aggTrades bookTicker `
  --macro-source AUTO `
  --strict-feature-availability `
  --bar-publication-lag 0s
```

Depuis Sprint 67, les deux derniers flags sont le comportement par défaut pour les commandes de recherche/backtest, mais les garder dans les commandes rend l'intention explicite.

## Tests exécutés

```text
pytest -q tests/test_sprint67_production_causal_hardening.py tests/test_sprint62_full_multisource_dune_orchestrator.py
7 passed

pytest -q tests/test_sprint44_strict_feature_availability.py tests/test_sprint65_deribit_silver_merge.py
5 passed, 1 skipped

pytest -q
169 passed, 25 skipped, 2 failed
```

Les 2 échecs full-suite observés dans cet environnement viennent de dépendances parquet absentes (`pyarrow`/`fastparquet`) dans des tests yfinance, pas du patch Sprint 67.
