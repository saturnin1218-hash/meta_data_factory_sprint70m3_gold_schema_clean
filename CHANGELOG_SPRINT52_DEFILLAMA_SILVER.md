# Sprint 52 — DefiLlama Silver Enrichment

## Objectif

Ajouter une fusion causale DefiLlama -> Silver sans modifier la Silver Binance/Macro existante.

## Ajouts

- Nouveau module isolé : `src/meta_data_factory/normalization/defillama_silver.py`
- Nouvelle commande CLI : `defillama-silver-merge`
- Sortie séparée par défaut : `data_silver_defillama/`
- Merge `pd.merge_asof(..., direction="backward")`
- Contrôle anti-lookahead : `negative availability age = 0`
- Manifest enrichi avec diagnostics par dataset
- Deux modes d disponibilité :
  - `reconstructed_daily` : mode recherche/backtest, historique DefiLlama reconstruit traité comme observation daily + lag causal
  - `snapshot_strict` : mode strict snapshot, utilise `effective_available_at`/`available_at` du Bronze
- Features dérivées génériques : momentum 7j/30j, ratios volume, revenue/TVL, yield proxy, bridge flow proxy, hack stress 30j
- Tests Sprint 52 offline : `tests/test_sprint52_defillama_silver.py`

## Limite PIT importante

DefiLlama Free API n'est pas un fournisseur vintage/PIT comme ALFRED. Les historiques sont souvent reconstruits. Le pipeline rend cette limite explicite dans le manifest et propose `snapshot_strict` pour les usages live/replay stricts.

## Commande exemple

```powershell
python -m meta_data_factory.cli defillama-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --datasets stablecoins chain_tvl dex_volumes fees_revenue yields bridges hacks `
  --binance-silver-root data_silver `
  --defillama-bronze-root data_bronze `
  --output-root data_silver_defillama `
  --availability-mode reconstructed_daily `
  --defillama-publication-lag 1D `
  --overwrite
```
