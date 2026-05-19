# Sprint H1 — Bronze Polars-native

- ajout d'un chemin bronze natif Polars pour `binance-raw-to-bronze` et `binance-e2e` quand `--parser-engine polars` est utilisé
- parsing raw ZIP direct en Polars pour `klines`, `metrics`, `fundingRate`, `aggTrades`
- adaptation bronze en Polars pour les datasets principaux
- écriture bronze parquet directe en Polars dans `BronzeStore`
- QA H1 conservée alignée avec la logique existante via un wrapper Polars -> QA existante
- fallback pandas inchangé quand `--parser-engine` n'est pas `polars`
