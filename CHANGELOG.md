# Changelog

## 0.1.1 - Sprint 13 Windows Stable

### Ajouts et durcissements
- lock par artefact dans `fetcher.py`
- stale lock recovery dans `utils/locking.py`
- suppression de l'imputation silencieuse dans `adapter.py`
- QA raw explicite sur colonnes manquantes / imputées dans `raw_qa.py`
- exceptions métier plus propres dans `pipeline_full.py`
- assertions et logs renforcés dans `silver_merge.py`
- écriture bronze plus stricte avec validation post-write et hash SHA-256
- parser Binance Vision multi-layout plus robuste

### Compatibilité Windows
- suite de tests validée sous Windows avec `35 passed, 1 skipped`
- `test_cross_process_lock` ignoré sous Windows pour éviter un blocage du harness pytest


## Sprint 54.1 — Test-suite hotfix

- Tests historiques alignés sur la sémantique half-open `[start, end)`.
- Parser DefiLlama stablecoins: normalisation de la colonne brute `date` quand l'API mélange Unix days numériques et chaînes numériques.
- Objectif: `pytest -q` local ne doit plus échouer sur les tests Sprint 22/26/53.2.
