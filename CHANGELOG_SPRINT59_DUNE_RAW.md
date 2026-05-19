# Sprint 59.1 — Dune Raw API skeleton

## Ajouts

- Nouveau provider `meta_data_factory.sources.dune`.
- Nouveau CLI `dune-fetch`.
- Client REST Dune API v1 :
  - `POST /v1/sql/execute` en mode `sql-direct`.
  - `POST /v1/query/{query_id}/execute` en mode `query-id`.
  - polling `/v1/execution/{execution_id}/status`.
  - pagination `/v1/execution/{execution_id}/results`.
- Config `config/dune/dune_metrics.yml` pour le Dune Core Pack V1 :
  - `stablecoin_net_issuance`
  - `cex_stablecoin_netflow`
  - `btc_cex_netflow`
  - `eth_cex_netflow`
  - `whale_to_cex_flow`
- SQL locaux versionnés sous `config/dune/sql/`.
- Écriture Raw JSON + manifest mensuel :
  - `data_raw/dune/<metric>/<granularity>/YYYY/MM/*.json`
  - `*.manifest.json`
- Manifests Raw avec `query_hash`, `execution_id`, `parameters`, `row_count`, `publication_lag`, `tolerance`, `raw_sha256`.
- Tests offline Sprint59 pour config, SQL hash/render et layout Raw.

## Commande smoke offline

```powershell
python run.py dune-fetch --help
pytest -q tests/test_sprint59_dune_fetch_skeleton.py
```

## Commande API réelle

```powershell
python run.py dune-fetch `
  --metrics stablecoin_net_issuance `
  --start 2024-01-01 `
  --end 2024-01-08 `
  --granularity 1h `
  --mode sql-direct `
  --raw-root data_raw `
  --reuse-raw
```

## Notes importantes

- Les SQL CEX contiennent volontairement un CTE `cex_addresses` minimal à remplacer par un référentiel CEX validé ou une table de labels Dune fiable.
- `btc_cex_netflow.sql` est un template de contrat de sortie : la source Bitcoin native Dune doit être branchée selon les tables disponibles dans ton plan/espace Dune.
- Le Bronze/Silver Dune n'est pas inclus dans Sprint59.1 : il sera ajouté en Sprint59.2/59.3.
