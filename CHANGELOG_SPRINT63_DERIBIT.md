# Sprint 63 — Deribit Source V1

Ajout d'une source Deribit indépendante, volontairement séparée du Silver Binance principal pour valider le schéma réel avant fusion.

## Nouvelles commandes

```powershell
python run.py deribit-fetch --dataset futures_snapshot --currency BTC --max-instruments 10 --raw-root data_raw --overwrite
python run.py deribit-fetch --dataset options_snapshot --currency BTC --max-instruments 20 --raw-root data_raw --overwrite
python run.py deribit-raw-to-bronze --raw-paths <raw_json> --bronze-root data_bronze --overwrite
python run.py deribit-e2e --currency BTC --datasets futures_snapshot options_snapshot --max-instruments 20 --raw-root data_raw --bronze-root data_bronze --overwrite
```

## Datasets V1

- `futures_snapshot`
- `options_snapshot`

## Colonnes Bronze principales

- `timestamp`, `source_timestamp`, `published_at`, `available_at`, `fetched_at`
- `instrument_name`, `currency`, `kind`, `expiration_timestamp`, `strike`, `option_type`
- `mark_price`, `index_price`, `underlying_price`, `open_interest`
- `best_bid_price`, `best_ask_price`, `bid_ask_spread`, `bid_ask_spread_pct`
- `basis`, `basis_pct`
- `volume`, `volume_usd`, `volume_notional`
- `mark_iv`, `bid_iv`, `ask_iv`, `iv_spread`
- `delta`, `gamma`, `vega`, `theta`, `rho`
- `moneyness`

## PIT/anti-lookahead V1

Deribit V1 est un collecteur de snapshots live. Le Bronze conserve :

- `source_timestamp` = timestamp Deribit du snapshot orderbook,
- `published_at` = `fetched_at`,
- `available_at` = `fetched_at`.

Il ne prétend donc pas reconstruire un historique passé. Pour l'intégration Silver, utiliser un `merge_asof backward` sur `available_at`.

## QA V1

Contrôles bloquants :

- Bronze non vide,
- `timestamp`, `instrument_name`, `available_at` non nuls,
- pas de doublon `(timestamp, instrument_name)`,
- prix et open interest non négatifs.

Contrôle warning options :

- IV outliers ou invalides (`<= 0` ou `>= 1000`) signalés, mais non bloquants pour garder la preuve brute.
