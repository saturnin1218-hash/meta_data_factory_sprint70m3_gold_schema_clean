# Sprint 70G — Correctif aggTrades Silver vide / silent drop

## Objectif
Corriger le cas où `aggTrades` apparaissait dans Silver/Gold avec :

- `agg_trade_count = 0` partout,
- `agg_volume = null`,
- `agg_notional = null`,
- `agg_vwap = null`.

## Cause racine probable
La fonction `_enforce_aggtrades_additivity()` convertissait les lignes non mergées en zéro via `fillna(0)` sur les colonnes de compte.

Conséquence : un échec de merge Bronze → Silver pouvait être masqué comme une absence réelle de trades, au lieu de rester `NaN` et d’être détectable par la QA.

## Patch

### `src/meta_data_factory/normalization/silver_merge.py`

1. Préservation des `NaN` sur les lignes `aggTrades` non matchées.
2. Recalcul additif uniquement sur les lignes réellement matchées.
3. Ajout de diagnostics `matched_rows` / `coverage` en mode merge legacy exact.
4. Blocage explicite si `aggTrades` est demandé, chargé, mais merge avec `matched_rows = 0`.

## Tests ajoutés

### `tests/test_sprint70g_aggtrades_silent_drop.py`

- vérifie que les lignes non matchées restent `NA` et ne deviennent plus `0`,
- vérifie que le merge legacy détecte `matched_rows = 0` en cas de désalignement temporel.

## Validation effectuée

```powershell
PYTHONPATH=src pytest -q tests/test_sprint70g_aggtrades_silent_drop.py
# 2 passed

PYTHONPATH=src pytest -q tests/test_sprint12_aggtrades_funding.py tests/test_sprint44_4_silver_event_polars.py tests/test_sprint45_memory_safe_silver.py tests/test_sprint70g_aggtrades_silent_drop.py
# 5 passed, 3 skipped
```

## Commande de vérification recommandée côté projet

```powershell
Remove-Item -Recurse -Force data_silver_agg_fix -ErrorAction SilentlyContinue

python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-03 `
  --datasets klines aggTrades `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver_agg_fix `
  --parser-engine polars `
  --overwrite

python -c "import pandas as pd; f=r'data_silver_agg_fix\\BTCUSDT\\1h\\2024\\01\\silver_merged_BTCUSDT_1h_2024-01.parquet'; df=pd.read_parquet(f); print(df[['timestamp','agg_trade_count','agg_volume','agg_notional','agg_vwap']].head(30)); print('sum_count=', pd.to_numeric(df['agg_trade_count'], errors='coerce').sum()); print('non_null_count=', df['agg_trade_count'].notna().sum())"
```

Résultat attendu :

- `sum_count > 0`,
- `non_null_count > 0`,
- aucune ligne non matchée transformée silencieusement en zéro.
