# Sprint 50.1 — Hardening reuse, temporal semantics and CI

## Added

- Official half-open period contract: `[start, end)`.
- `reuse_fingerprint` for Silver manifests.
- Strict `--reuse-silver` validation against datasets, Silver/PIT configuration, execution options and code hashes.
- `tests/test_sprint50_contracts.py`.
- Pytest markers: `unit`, `integration`, `network`, `slow`.
- GitHub Actions CI split into unit, integration and slow jobs.

## Changed

- `date_range_daily(start, end)` now yields daily tokens with `end` excluded.
- `date_range_monthly(start, end)` and `_month_tokens_between(start, end)` now yield only months intersecting `[start, end)`.
- `build_items()` and `run_full_pipeline()` reject `start >= end`.
- Reused Silver bundles must have `write_state=complete` and matching fingerprint.

## Rationale

The previous Sprint 50 acceleration mode could reuse existing Silver files based on manifest presence and basic identity fields only. That was too permissive for institutional backtesting because a cached Silver file could have been generated with different datasets, tolerances, PIT settings or code. Sprint 50.1 makes reuse deterministic and auditable.
