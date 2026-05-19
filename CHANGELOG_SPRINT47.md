# Sprint 47 — bookTicker Streaming Aggregation

## Objectif

Réduire le coût mémoire du traitement bronze `bookTicker`, qui est un dataset event-driven microstructure très dense, en évitant le chargement complet du CSV Binance Vision en DataFrame.

## Ajouts principaux

- Nouveau module `meta_data_factory.normalization.bookticker_streaming`.
- Lecture ZIP/CSV `bookTicker` par chunks via `--bookticker-chunk-rows`.
- Agrégation incrémentale vers barres `book_*` compatibles avec le schéma institutionnel existant.
- Manifest bronze enrichi avec :
  - `bookticker_streaming=true`
  - `bookticker_streaming_stats.raw_event_count`
  - `bookticker_streaming_stats.valid_event_count`
  - `bookticker_streaming_stats.chunk_count`
  - `bookticker_streaming_stats.bar_count`
- Intégration `binance-e2e`, `binance-macro-e2e`, `binance-raw-to-bronze`, `binance-batch-raw-to-bronze`, `binance-auto-raw-to-bronze`.
- Silver merge compatible avec des partitions bronze `bookTicker` déjà pré-agrégées.

## Flags CLI

```bash
--bookticker-streaming
--bookticker-chunk-rows 500000
```

Pour la commande directe `binance-raw-to-bronze`, on peut aussi préciser :

```bash
--bookticker-bar-interval 1h
```

## Exemple recommandé

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --parser-engine polars `
  --bookticker-streaming `
  --bookticker-chunk-rows 500000 `
  --overwrite
```

## Tests ajoutés

- `tests/test_sprint47_bookticker_streaming.py`
  - parité des features essentielles streaming vs agrégation classique
  - manifest bronze streaming

## Note

Le mode streaming est volontairement opt-in pour ne pas modifier le comportement validé du Sprint 46. Le prochain hardening recommandé est un benchmark réel 2 mois / 6 mois avec mesure RAM et durée bronze.
