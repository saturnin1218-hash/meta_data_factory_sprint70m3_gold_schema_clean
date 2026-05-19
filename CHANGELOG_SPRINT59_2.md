# Sprint 59.2 — Dune Raw → Bronze + QA + manifests

Ajouts principaux :

- Nouveau module `meta_data_factory.sources.dune.bronze`
- Nouvelle commande CLI `dune-raw-to-bronze`
- Conversion des RAW JSON Dune en Parquet Bronze mensuel
- Schéma Bronze standardisé avec colonnes PIT :
  - `available_at`
  - `effective_available_at`
  - `_dune_age_seconds`
  - `_dune_query_id`
  - `_dune_execution_id`
  - `_dune_query_hash`
- QA bloquante :
  - colonnes RAW obligatoires
  - timestamp UTC parseable
  - `value` numérique
  - `metric_name` cohérent avec la config
  - doublons `timestamp + metric_name + chain + asset`
- Manifest Bronze détaillé :
  - hash parquet
  - hash/source RAW
  - query/execution metadata
  - policy PIT
  - diagnostics QA
- Tests offline ajoutés : `tests/test_sprint59_2_dune_bronze.py`

Commande cible :

```powershell
python run.py dune-raw-to-bronze `
  --metrics stablecoin_net_issuance cex_stablecoin_netflow btc_cex_netflow eth_cex_netflow whale_to_cex_flow `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --overwrite
```

Note causalité : en Bronze, les backfills historiques peuvent naturellement avoir `timestamp < effective_available_at`. Ce n'est pas bloquant à ce stade ; le contrôle strict `negative_age_count = 0` sera appliqué au Sprint 59.3 lors du merge Silver sur le timestamp décisionnel.
