# Sprint 54 — DefiLlama Silver hardening

## Objectif
Rendre l'enrichissement Silver DefiLlama plus propre pour un usage data engineering : schéma maîtrisé, CLI multi-root cohérent, et suppression des warnings Pandas de fragmentation.

## Changements

- `defillama-silver-merge` accepte maintenant les alias :
  - `--silver-root` alias de `--binance-silver-root`
  - `--bronze-root` alias de `--defillama-bronze-root`
- Ajout du mode de features DefiLlama :
  - `--feature-mode core` par défaut : colonnes primaires + features dérivées + diagnostics PIT
  - `--feature-mode full` : export large de toutes les colonnes numériques DefiLlama
- Correction performance Silver : remplacement des insertions colonne par colonne par des concaténations groupées.
- Manifest enrichi avec :
  - `merge_config.feature_mode`
  - `source_diagnostics.<dataset>.feature_mode`
  - `source_diagnostics.<dataset>.numeric_columns_total`
- Tests Sprint 54 ajoutés :
  - schéma `core` réduit
  - schéma `full` large à la demande
  - absence de warning `DataFrame is highly fragmented`
  - aliases CLI `--silver-root` / `--bronze-root`

## Commande recommandée

```powershell
python -m meta_data_factory.cli defillama-silver-merge `
  --symbol ETHUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --datasets stablecoins chain_tvl protocol_tvl dex_volumes fees_revenue hacks `
  --silver-root data_silver `
  --bronze-root data_bronze `
  --output-root data_silver_defillama `
  --feature-mode core `
  --overwrite
```

Pour explorer toutes les colonnes DefiLlama :

```powershell
python -m meta_data_factory.cli defillama-silver-merge `
  --symbol ETHUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --datasets stablecoins chain_tvl protocol_tvl dex_volumes fees_revenue hacks `
  --silver-root data_silver `
  --bronze-root data_bronze `
  --output-root data_silver_defillama_full `
  --feature-mode full `
  --overwrite
```
