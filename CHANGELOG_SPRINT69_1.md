# Sprint 69.1 — Register aggTrades Silver features

## Objectif

Compléter le Feature Registry strict pour couvrir les 15 colonnes Silver produites par l'agrégation `aggTrades`.

## Colonnes ajoutées au groupe `binance_aggtrades`

- `agg_trade_count`
- `agg_volume`
- `agg_notional`
- `agg_buy_trade_count`
- `agg_buy_volume`
- `agg_buy_notional`
- `agg_sell_trade_count`
- `agg_sell_volume`
- `agg_sell_notional`
- `agg_vwap`
- `agg_buy_vwap`
- `agg_sell_vwap`
- `agg_trade_imbalance_count`
- `agg_volume_imbalance`
- `agg_notional_imbalance`

## Gouvernance

- Famille : `microstructure_flow`
- PIT : `true`
- Usage ML : `alpha_microstructure_after_bar_close`
- Risque leakage : `medium_if_bar_not_closed`
- Colonnes temporelles requises : `_aggtrades_bar_open_time`, `_aggtrades_bar_close_time`, `_aggtrades_feature_available_at`

## Résultat attendu

Sur un Silver final incluant `aggTrades` :

```text
unregistered_columns_count = 0
Gold strict PASS avec --fail-on-unregistered-feature
```
