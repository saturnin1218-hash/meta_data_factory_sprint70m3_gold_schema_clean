# Sprint 70H — Streaming réel aggTrades/bookTicker

## Objectif
Réduire fortement le pic mémoire Silver sur les datasets événementiels denses (`aggTrades`, `bookTicker`) et empêcher tout retour silencieux vers une lecture mensuelle massive.

## Changements principaux

### 1. Polars streaming plus strict
- Conservation du scan lazy `pl.scan_parquet()` partition par partition.
- Agrégation directe par partition vers des barres `1h`/intervalle cible.
- Suppression du `sort(["symbol", "timestamp"])` massif avant `group_by_dynamic`.
- Remplacement par `set_sorted("timestamp")` après filtre mono-symbol, pour éviter un tri global coûteux en RAM.
- `collect(engine="streaming")` conservé uniquement après agrégation, donc matérialisation bar-level et non event-level.

### 2. Fallback Pandas partitionné
- Nouveau fallback `_load_optional_aggtrades_pandas_partitioned()`.
- Nouveau fallback `_load_optional_bookticker_pandas_partitioned()`.
- Le fallback ne passe plus par `_load_partitioned_dataset()` pour les datasets événementiels.
- Chaque parquet Bronze est lu, filtré, agrégé, puis libéré avec `gc.collect()`.
- Seules les petites frames agrégées sont concaténées.

### 3. Sécurité anti double-comptage
- En cas de chevauchement daily/monthly, la priorité source est conservée via `_source_priority`.
- Les doublons de barres sont résolus par priorité avant merge Silver.

### 4. Tests ajoutés
- `tests/test_sprint70h_event_streaming_fallback.py`
- Vérifie que le fallback Pandas `aggTrades` n'appelle pas `_load_partitioned_dataset()`.
- Vérifie que le fallback Pandas `bookTicker` n'appelle pas `_load_partitioned_dataset()`.

## Commandes conseillées

```powershell
pytest -q tests/test_sprint70h_event_streaming_fallback.py tests/test_sprint45_memory_safe_silver.py tests/test_sprint44_4_silver_event_polars.py
```

Puis test réel :

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines aggTrades bookTicker `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver_70h `
  --parser-engine polars `
  --parquet-engine polars `
  --aggtrades-engine polars `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --overwrite
```

Validation attendue :

```powershell
python -c "import pandas as pd; f=r'data_silver_70h\\BTCUSDT\\1h\\2024\\01\\silver_merged_BTCUSDT_1h_2024-01.parquet'; df=pd.read_parquet(f); print(df[['timestamp','agg_trade_count','agg_volume','book_update_count']].describe(include='all')); print('agg coverage', df['agg_trade_count'].notna().mean()); print('book coverage', df['book_update_count'].notna().mean())"
```
