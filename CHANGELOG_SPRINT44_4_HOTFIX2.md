# Sprint 44.4 Hotfix 2

- Enforce `aggTrades` additive invariants on the final post-merge silver frame before strict QA.
- Keeps `SILVER_AGGTRADES_ADDITIVITY` strict; does not weaken QA policy.
- Fixes E2E failure where the Polars silver path passed unit tests but failed on real merged frames.
