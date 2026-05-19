# Sprint 70F — Requested-datasets gating + Deribit historical options fetch

## Correctifs implémentés

### 1. Silver requested-datasets gating strict

`SilverMergeEngine.merge_symbol_period(...)` accepte maintenant `requested_datasets`.

Quand ce paramètre est fourni :

- `klines` reste la base obligatoire ;
- seuls les datasets explicitement demandés sont chargés ;
- les partitions Bronze résiduelles ne sont plus auto-découvertes ;
- `bookTicker` et `aggTrades` ne sont plus chargés par accident ;
- le manifest Silver expose :
  - `source_presence.requested_datasets_gating`,
  - `source_presence.strict_requested_datasets_gating`.

Le pipeline E2E transmet désormais automatiquement `data.datasets` au Silver merge.
La commande directe `silver-merge` accepte aussi :

```powershell
--datasets klines metrics fundingRate aggTrades
```

### 2. Deribit historique options via history.deribit.com

Nouvelle commande :

```powershell
python -m meta_data_factory.cli deribit-options-history-fetch `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-root data_raw_deribit_options_history `
  --count 10000 `
  --overwrite
```

Elle interroge :

```text
https://history.deribit.com/api/v2/public/get_last_trades_by_currency_and_time
```

avec :

- `kind=option`,
- `currency=BTC/ETH/SOL/USDC...`,
- `start_timestamp`,
- `end_timestamp`,
- pagination ascendante.

La sortie Parquet peut ensuite alimenter :

```powershell
python -m meta_data_factory.cli deribit-options-history-features `
  --trade-paths data_raw_deribit_options_history\BTC\2024-01-01_2024-02-01_exclusive\deribit_options_history_trades_BTC_2024-01-01_2024-02-01_exclusive.parquet `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-root data_silver_deribit_options `
  --ffill-limit-hours 6 `
  --overwrite
```

puis :

```powershell
python -m meta_data_factory.cli deribit-options-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --base-silver-root data_silver_all_deribit `
  --options-silver-path data_silver_deribit_options\BTC\1h\2024-01-01_2024-02-01_exclusive\silver_deribit_options_features_BTC_1h_2024-01-01_2024-02-01_exclusive.parquet `
  --output-root data_silver_all_deribit_options `
  --tolerance 0s `
  --overwrite
```

## Validation ajoutée

Nouveau fichier de tests :

```text
tests/test_sprint70f_requested_gating_and_deribit_history.py
```

Il couvre :

- non-chargement de `bookTicker` quand absent de `requested_datasets`,
- utilisation explicite de `history.deribit.com`,
- normalisation minimale des trades options historiques.

## Notes restantes

- Les features options historiques actuelles restent basées sur les trades publics ; l'open interest historique complet nécessite soit des snapshots historiques reconstructibles, soit une source historique OI séparée.
- `deribit_opt_gamma` réel nécessite des Greeks historiques par instrument. Le moteur live snapshot dispose de Greeks, mais les trades historiques publics ne suffisent pas toujours à reconstruire gamma sans modèle de pricing externe.
