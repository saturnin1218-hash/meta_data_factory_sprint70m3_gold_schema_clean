# Sprint 6 — Hardening avancé

## Ajouts principaux
- verrou cross-process réel par lockfile atomique (`utils/locking.py`)
- centralisation de la politique QA (`qa_policy.py`)
- fondation PIT avec `as_of_time` + lags de publication (`pit.py`)
- merge silver PIT-aware : jointure backward sur `published_at`
- QA silver enrichie pour détecter les joints non publiés / violations `as_of`
- écriture bronze/silver sous verrou cross-process
- nouvelles options CLI pour `silver-merge`
- extension de la suite de tests : parser, QA policy, PIT, causalité, lock cross-process

## Tests
- `pytest -q` -> 13 passed
