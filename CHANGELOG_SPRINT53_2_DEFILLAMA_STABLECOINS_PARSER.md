# Sprint 53.2 — DefiLlama stablecoins parser hardening

## Fixed
- Hardened the DefiLlama `stablecoins` Bronze parser for the free historical endpoint `https://stablecoins.llama.fi/stablecoincharts/all`.
- Supports list-of-dict rows and list-of-pair rows such as `[date, {totalCirculatingUSD: {peggedUSD: ...}}]`.
- Adds stable feature aliases:
  - `stablecoin_total_supply_usd`
  - `stablecoin_total_supply`
  - `stablecoin_total_bridged_usd` when available.
- Prevents valid historical stablecoin rows from being silently dropped before Bronze filtering.

## Notes
- `perp_volumes` may require DefiLlama paid API access and should be excluded from free smoke tests unless a paid endpoint/key is configured.
