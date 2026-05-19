# Sprint 60 — Dune Cost Optimization

Objectif: réduire fortement les crédits Dune consommés par le Core Pack.

## Changements

- Ajout de `config/dune/sql/dune_corepack_v1.sql` : une seule requête SQL mutualisée qui retourne les 5 métriques Core Pack via `UNION ALL`.
- Défaut Dune passé de `1h` à `1d` pour `dune-fetch`, `dune-raw-to-bronze` et `dune-silver-merge`.
- Défaut `--metrics` de `dune-fetch` et `dune-raw-to-bronze` = `dune_corepack_v1`.
- Conservation des métriques individuelles pour debug ciblé.
- Support `output_metrics` dans `dune_metrics.yml` pour qu'une query bundle puisse produire plusieurs `metric_name`.
- Bronze Dune accepte désormais les lignes multi-métriques produites par une query bundle.
- Silver Dune peut lire un Bronze `dune_corepack_v1` pour enrichir les métriques individuelles demandées.
- Tolérance Silver Dune par défaut passée à `7D` pour forward-fill causal daily vers barres 1h.

## Commandes recommandées

```powershell
python run.py dune-fetch `
  --start 2024-01-01 `
  --end 2024-01-08 `
  --raw-root data_raw_dune_corepack_7d `
  --overwrite
```

```powershell
python run.py dune-raw-to-bronze `
  --start 2024-01-01 `
  --end 2024-01-08 `
  --raw-root data_raw_dune_corepack_7d `
  --bronze-root data_bronze_dune_corepack_7d `
  --overwrite
```

```powershell
python run.py dune-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --silver-root data_silver_all `
  --bronze-root data_bronze_dune_corepack_7d `
  --output-root data_silver_dune_corepack_7d `
  --metrics stablecoin_net_issuance cex_stablecoin_netflow btc_cex_netflow eth_cex_netflow whale_to_cex_flow `
  --availability-mode reconstructed_hourly `
  --overwrite
```
