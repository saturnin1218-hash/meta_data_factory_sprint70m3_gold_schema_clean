# Sprint 70J — Data Completeness & Collection Hardening

Objectif : rester sur une architecture collecte → Raw/Bronze/Silver/Gold propre, sans intégrer le Feature Engineering alpha avancé trop tôt.

## Ajouts

### 1. Deribit historical options → Bronze propre

Nouvelle commande :

```powershell
python run.py deribit-options-history-to-bronze `
  --trade-paths data_raw_deribit_options_history\BTC\2024-01-01_2024-02-01_exclusive\deribit_options_history_trades_BTC_2024-01-01_2024-02-01_exclusive.parquet `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --interval 1h `
  --output-root data_bronze_deribit_options_history `
  --overwrite
```

Produit :

```text
data_bronze_deribit_options_history/<CCY>/<interval>/<start_end>/bronze_deribit_options_history_trades_*.parquet
```

Bronze contient uniquement :
- normalisation timestamps,
- `source_timestamp`, `available_at`, `published_at`,
- parsing instrument Deribit : expiry, strike, call/put,
- typage numérique,
- QA/manifests,
- coverage par bar.

Pas de feature alpha complexe à ce niveau.

### 2. Audit global de complétude de collecte

Nouvelle commande :

```powershell
python run.py collection-completeness-audit `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-path data_quality\collection_completeness_audit_2024-01.json
```

Avec overrides optionnels :

```powershell
python run.py collection-completeness-audit `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --sources binance_bronze deribit_options_history_bronze dune yfinance `
  --root deribit_options_history_bronze=data_bronze_deribit_options_history `
  --output-path data_quality\collection_completeness_audit_2024-01.json
```

Le manifest indique pour chaque source :
- existence racine,
- nombre de manifests,
- nombre de parquets,
- row_count déclaré,
- coverage fraction si disponible,
- statut `complete / partial / empty / missing`.

## Tests

Ajout :

```text
tests/test_sprint70j_deribit_collection_hardening.py
```

Validation sandbox :

```text
2 passed
```
