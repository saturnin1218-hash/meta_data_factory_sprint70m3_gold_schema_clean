# Sprint 57 — Gold global export + feature governance basics

This sprint keeps the robust monthly Silver layout and adds a global Gold export for research/backtests.

## What changed

1. **Option A output organization**
   - Keep monthly Silver files for incremental pipeline safety.
   - Add a global Gold export:
     `data_gold/<SYMBOL>/<INTERVAL>/gold_<SYMBOL>_<INTERVAL>_<START>_<END>_all_sources.parquet`

2. **Warmup policy**
   - Rolling/momentum NaNs are declared explicitly.
   - Stored in Gold manifests and `docs/governance/warmup_policy.yml`.

3. **NaN policy**
   - Expected NaNs are separated from true errors.
   - Stored in Gold manifests and `docs/governance/nan_policy.yml`.

4. **YFinance calendar semantics**
   - Bronze/Silver manifests now document exchange-calendar semantics.
   - Conservative causal contract remains: `available_at = timestamp + 1D` in Bronze, then backward as-of merge.

## Standalone Gold export

```powershell
python run.py silver-global-export `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --silver-root data_silver_all `
  --gold-root data_gold `
  --overwrite
```

## All-in-one

The all-in-one command now writes monthly Silver and a global Gold export by default.
Use `--skip-gold-export` to disable the Gold export.

