# Sprint 65.1 — Deribit forward debug

Ajouts :

- `deribit-silver-merge --allow-forward-debug`
- mode diagnostic uniquement, non PIT-safe
- `merge_asof(direction='forward')` pour vérifier que les colonnes Deribit se propagent quand le snapshot Deribit est plus récent que les bougies Binance locales
- manifest enrichi : `allow_forward_debug`, `direction`, `debug_warning`, `pit_safe=false`, `negative_age_count`

Important : ne jamais utiliser `--allow-forward-debug` pour backtest, ML, recherche alpha ou production.
