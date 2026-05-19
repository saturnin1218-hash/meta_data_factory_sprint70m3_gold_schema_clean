# Sprint 31 — Macro ALFRED institutionnel / PIT vintages

## Objectif
Passer de `macroFRED` simple à une source macro réellement utilisable en backtest ML/trading : `macroALFRED`, avec conservation des vintages et merge causal sur la date de disponibilité.

## Ajouts

### Source `macroALFRED`
- Raw JSON sous `data_raw_macro/ALFRED/<SERIES>/...`.
- Bronze parquet sous `data_bronze/macroALFRED/GLOBAL/na/YYYY/MM/`.
- Colonnes conservées :
  - `timestamp` = date d'observation macro,
  - `series_id`,
  - `value`,
  - `realtime_start`,
  - `realtime_end`,
  - `published_at` = `realtime_start`,
  - `source = ALFRED`.

### Commandes CLI

```powershell
python run.py macro-alfred-fetch `
  --series GDP CPIAUCSL UNRATE `
  --start 2024-01-01 `
  --end 2025-12-31 `
  --realtime-start 2024-01-01 `
  --realtime-end 2026-05-05 `
  --output-type 2 `
  --raw-root data_raw_macro
```

```powershell
python run.py macro-alfred-to-bronze `
  --raw-paths data_raw_macro\ALFRED\GDP\ALFRED_GDP_2024-01-01_2025-12-31_alfred_ot2.json `
  --bronze-root data_bronze `
  --date-token 2025-03 `
  --overwrite
```

```powershell
python run.py macro-alfred-e2e `
  --series GDP CPIAUCSL UNRATE `
  --start 2024-01-01 `
  --end 2025-12-31 `
  --realtime-start 2024-01-01 `
  --realtime-end 2026-05-05 `
  --output-type 2 `
  --raw-root data_raw_macro `
  --bronze-root data_bronze `
  --date-token 2025-03 `
  --overwrite
```

### Silver merge
`silver-merge` accepte maintenant :

```powershell
--macro-series GDP CPIAUCSL UNRATE --macro-dataset macroALFRED --macro-tolerance 370D
```

`--macro-dataset auto` préfère `macroALFRED`, puis fallback `macroFRED`.

## Sémantique PIT
- Le merge ne se fait jamais sur la date d'observation seule.
- Le merge utilise `published_at = realtime_start`.
- Direction : `backward` uniquement.
- Contrôle anti-lookahead : `macro_<series>_publication_age_seconds` doit être `>= 0`.

## Output types ALFRED
- `2` : toutes les observations par vintage date. Recommandé pour backtests PIT.
- `3` : nouvelles observations et révisions uniquement.
- `4` : initial release uniquement.

## Tests
Ajout : `tests/test_sprint31_macro_alfred.py`

Tests ciblés :

```bash
pytest -q tests/test_sprint30_macro_fred.py tests/test_sprint31_macro_alfred.py
```

Résultat local : `2 passed, 2 skipped` dans cet environnement, car les tests parquet sont sautés si `pyarrow` est absent.
