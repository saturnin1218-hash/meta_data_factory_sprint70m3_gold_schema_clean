# Module COIN-M snapshot multi-contract

Nouvelle commande CLI :

```powershell
python run.py cm-snapshot-multi-contract \
  --asset-root ETHUSD \
  --dataset liquidationSnapshot \
  --start 2024-01-01 \
  --end 2024-03-31 \
  --out-dir outputs/cm_eth_liq \
  --granularity daily \
  --bar-size 1h \
  --contract-scope all \
  --workers 4
```

## Ce que fait le module

- découvre automatiquement les contrats COIN-M d'un sous-jacent, par exemple `ETHUSD_PERP`, `ETHUSD_240628`, etc.
- télécharge les ZIP snapshot disponibles sur la période
- parse les snapshots en format événement
- ajoute les métadonnées contrat : perp / delivery, expiry, symbole contrat
- agrège en barres pandas (`1h`, `4h`, etc.)
- écrit :
  - `*_contracts.json`
  - `*_downloads.json`
  - `*_events.parquet`
  - `*_bars.parquet`
  - `*_summary.json`

## Datasets supportés

- `liquidationSnapshot`
- `PERPliquidationSnapshot`

## Champs agrégés produits

- `liq_event_count_total`
- `liq_event_count_perp`
- `liq_event_count_delivery`
- `liq_notional_total`
- `liq_notional_perp`
- `liq_notional_delivery`
- `liq_buy_count`
- `liq_sell_count`
- `liq_distinct_contracts`
- `liq_perp_notional_ratio`
- `liq_perp_event_ratio`
- `liq_snapshot_available`

## Scopes disponibles

- `all`
- `perp_only`
- `delivery_only`

## Remarque

Le module traite les snapshots comme une source événementielle partielle. Il ne suppose pas qu'un contrat unique couvre tout l'historique d'un sous-jacent COIN-M.
