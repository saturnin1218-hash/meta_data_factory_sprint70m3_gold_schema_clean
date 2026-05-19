# Sprint 53.3 — DefiLlama Stablecoins Timestamp Hotfix

- Hardened DefiLlama timestamp parsing for numeric string dates and Unix-day dates.
- Fixes stablecoin historical charts that can otherwise be parsed as 1970 timestamps, producing an empty Bronze after `[start, end)` filtering.
