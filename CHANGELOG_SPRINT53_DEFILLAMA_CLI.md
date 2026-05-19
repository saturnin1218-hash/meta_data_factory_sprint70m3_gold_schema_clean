# Sprint 53 — DefiLlama CLI Harmonization

## Added

- `defillama-fetch --datasets ...` with `nargs=+`, aligned with Binance multi-dataset ergonomics.
- Optional `--defillama-workers` for independent DefiLlama dataset fetches.
- Deterministic deduplication of requested datasets while preserving user order.
- Sprint 53 offline tests for CLI contract and multi-dataset fetch routing.

## Changed

- `defillama-e2e` forwards `--defillama-workers` to the source adapter.
- Fetch results remain ordered by requested dataset, even when workers > 1.
- README updated with Sprint 53 commands.

## Compatibility

- `defillama-fetch --dataset <name>` remains accepted as a deprecated alias for one dataset.
- Existing Binance/Macro/Silver logic remains untouched.

## Included hotfix

- Stablecoins historical endpoint is `https://stablecoins.llama.fi/stablecoincharts/all`, avoiding empty Bronze on historical windows.
