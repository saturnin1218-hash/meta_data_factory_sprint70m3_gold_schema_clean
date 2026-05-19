# Sprint 43.1 — Macro publication lag test semantics hotfix

## Correction

- Updated `tests/test_sprint33_macro_hardening.py::test_macro_publication_lag_delays_intraday_availability` to match Sprint 41+ strict PIT semantics:
  - `macro_<series>_published_at` remains the raw source publication/vintage timestamp.
  - `macro_<series>_effective_available_at` is the causal merge key after applying `macro_publication_lag`.

## Why

The previous assertion expected `published_at` to be shifted by the lag. That is no longer the correct contract after the strict PIT hardening: raw publication time and lagged effective availability are intentionally separate to preserve lineage and auditability.

## Validation

Targeted tests:

```text
pytest tests/test_sprint33_macro_hardening.py::test_macro_publication_lag_delays_intraday_availability tests/test_sprint42_macro_anti_leakage.py -q
5 passed, 2 skipped
```
