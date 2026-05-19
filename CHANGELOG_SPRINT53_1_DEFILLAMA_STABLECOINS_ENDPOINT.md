# Sprint 53.1 — DefiLlama stablecoins endpoint hotfix

## Fixed

- `stablecoins` historical chart endpoint now uses the dedicated DefiLlama stablecoins host:
  `https://stablecoins.llama.fi/stablecoincharts/all`.
- The previous host `https://api.llama.fi/stablecoincharts/all` can return HTTP 404.
- Keeps Sprint 53 CLI contract: `--datasets stablecoins chain_tvl dex_volumes ...`.

## Validation intent

- `defillama-e2e --datasets stablecoins ...` should fetch RAW and materialize non-empty Bronze for historical windows.
