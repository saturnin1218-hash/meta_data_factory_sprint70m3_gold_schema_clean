# Sprint 64 — Deribit Silver Context

Ajouts :

- Nouvelle commande `deribit-silver-context`.
- Agrégation Silver dédiée Deribit sous `data_silver_deribit/deribit/context/<CURRENCY>/<date_token>/`.
- Features futures/perp : mark/index/basis/OI/volume/spread, OI total, basis moyen et OI-weighted sur futures datés.
- Features options robustes : ATM IV, IV buckets 1d/7d/30d/90d, skew 95P-105C, put/call OI ratio, total OI, volume USD, net gamma, net vega.
- QA Silver : nulls critiques, `negative_age_count`, contrats options valides/liquides, manifest PIT-safe.
- Le Silver principal Binance n’est pas modifié : Deribit reste isolé jusqu’à validation.
