# Sprint 51 — DefiLlama Source Adapter

## Objectif

Ajouter DefiLlama comme source indépendante, sans modifier le cœur Binance/Macro et sans casser l'intégrité du pipeline existant.

## Ajouts

- Nouveau package isolé : `src/meta_data_factory/sources/defillama/`.
- Nouveau registre datasets :
  - `stablecoins`
  - `chain_tvl`
  - `protocol_tvl`
  - `dex_volumes`
  - `perp_volumes`
  - `fees_revenue`
  - `yields`
  - `bridges`
  - `hacks`
- Nouvelles commandes CLI :
  - `defillama-fetch`
  - `defillama-raw-to-bronze`
  - `defillama-e2e`
- Raw JSON immutable avec :
  - `fetched_at`
  - `available_at`
  - `content_sha256`
  - `requested_start`
  - `requested_end`
  - `time_contract = [start, end)`
  - `availability_quality = snapshot_api_not_true_vintage`
- Bronze parquet + manifest avec colonnes PIT :
  - `timestamp`
  - `observation_date`
  - `source_timestamp`
  - `fetched_at`
  - `available_at`
  - `effective_available_at`
  - `_revision_policy`
  - `_availability_quality`

## Limite causale assumée

DefiLlama free API n'est pas équivalent à ALFRED : beaucoup d'endpoints exposent des historiques reconstruits ou des snapshots courants. Le pipeline stocke donc la collecte comme snapshot immutable et documente explicitement cette limite dans les manifests.

## Tests

- `tests/test_sprint51_defillama_adapter.py`
- Tests offline avec session HTTP simulée.
- Pas d'appel réseau requis dans la CI unit.
