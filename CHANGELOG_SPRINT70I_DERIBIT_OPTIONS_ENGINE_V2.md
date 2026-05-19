# Sprint 70I — Deribit Historical Options Engine V2

## Objectif
Finaliser le moteur historique options Deribit pour produire des features institutionnelles PIT-safe à partir des trades historiques `history.deribit.com`.

## Changements

- Parsing robuste des instruments options Deribit (`BTC-26JAN24-40000-C/P`).
- Reconstruction locale de `expiry_datetime` et `ttm_days` à partir du nom d'instrument.
- Ajout du proxy gamma Black-Scholes par trade puis agrégation horaire.
- Ajout des features finales demandées :
  - `deribit_opt_atm_iv`
  - `deribit_opt_skew`
  - `deribit_opt_gamma`
  - `deribit_opt_put_call_ratio`
  - `deribit_opt_flow`
  - `deribit_opt_oi`
- Ajout des métriques de flux :
  - `deribit_opt_buy_notional_usd`
  - `deribit_opt_sell_notional_usd`
  - `deribit_opt_flow`
- Ajout d'une politique OI explicite : `open_interest` / `open_interest_contracts` si présent dans le payload enrichi, sinon `NaN` avec lineage.
- Manifest features passé en `deribit_options_history_features_v2`.
- Manifest merge passé en `deribit_options_history_merge_v2`.
- `feature_lineage` exhaustif pour les colonnes `deribit_opt_*`.
- Test dédié `tests/test_sprint70i_deribit_options_engine_v2.py`.

## Politique PIT

Les features sont agrégées sur `[bar_open_time, timestamp)` et disponibles uniquement à `timestamp`, c'est-à-dire à la clôture de la bougie. Le merge reste `merge_asof(direction="backward")` avec contrôle `negative_age_count`.

## Limite connue

L'open interest historique complet par option n'est pas garanti par le endpoint trades historique. La colonne `deribit_opt_oi` est donc fiable uniquement si le payload source contient `open_interest` ou `open_interest_contracts`, ou si un enrichissement ultérieur ajoute ces champs avant agrégation.
