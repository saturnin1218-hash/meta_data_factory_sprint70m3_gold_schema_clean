# CHANGELOG Sprint 3 + 4

## Fichiers patchés
- `src/meta_data_factory/sources/binance/fetcher.py`
- `src/meta_data_factory/sources/binance/parser.py`
- `src/meta_data_factory/sources/binance/raw_qa.py`
- `src/meta_data_factory/validation/silver_qa.py`

## Sprint 3
- validation ZIP post-download (`testzip`, CSV count, taille téléchargée)
- téléchargement vers `.part` puis promotion finale
- manifest download enrichi (`zip_valid`, `csv_count`, `expected_size_bytes`, `bytes_downloaded`)
- parser plus défensif : archive corrompue, CSV vide, schéma headered incomplet, contrat symbole/intervalle/membre CSV

## Sprint 4
- QA raw codifiée avec codes explicites (`RAW_*`)
- distinction sévérités warning/error/fatal
- checks métier par dataset (aggTrades, klines, metrics, funding)
- QA silver enrichie avec codes explicites (`SILVER_*`)
- contrôle causal des joins lents via `_metrics_source_timestamp` / `_funding_source_timestamp` si présents
- stats QA enrichies (severity counts, null ratios, p95 staleness)
