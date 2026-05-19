# Sprint 43.2 — README + YAML refresh

Documentation update only.

## README

- Updated title and scope to Sprint 43.1 / macro PIT strict.
- Added validated `binance-macro-e2e` command using:
  - `klines`
  - `metrics`
  - `fundingRate`
  - `markPriceKlines`
  - `macro-source AUTO`
  - `macro-publication-lag 1D`
- Clarified that macro options are available on `binance-macro-e2e`, not `binance-e2e`.
- Clarified that the current CLI uses `--macro-source AUTO`, not `--macro-dataset auto`.
- Updated test count to `111 passed, 1 skipped`.
- Documented the validated macro routing:
  - `CPIAUCSL -> ALFRED`
  - `UNRATE -> ALFRED`
  - `DGS10 -> FRED`
- Corrected AUTO routing note for `M2SL` / `WM2NS`: revised monetary aggregates should route to ALFRED in strict PIT mode.
- Expanded `markPriceKlines` and `fundingRate.mark_price` documentation.
- Added FRED API key setup guidance via environment variable.

## YAML

- Rewrote `config.yaml.example` for Sprint 43.1 validated settings.
- Added macro block with `source: AUTO`, `publication_lag: 1D`, `strict_macro_pit: true`.
- Added secret handling via `FRED_API_KEY` environment variable.
- Added validated commands and expected results in `notes`.
- Added `markPriceKlines` by default to avoid empty `fundingRate.mark_price` warnings.
