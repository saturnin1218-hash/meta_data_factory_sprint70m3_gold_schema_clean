# Sprint36 — Correctif parser ALFRED output_type=2

## Problème corrigé

L'API FRED/ALFRED avec `output_type=2` renvoie un format JSON large :

```json
{
  "date": "2020-01-01",
  "CPIAUCSL_20200213": "258.82",
  "CPIAUCSL_20200311": "258.91"
}
```

La version précédente attendait un format tidy `value/realtime_start/realtime_end` et produisait donc un bronze avec `value`, `realtime_start`, `published_at` à `NaN/NaT`.

## Correctif

- Détection automatique des colonnes vintage `<SERIES_ID>_YYYYMMDD`.
- Conversion wide -> long PIT :
  - `timestamp` = date d'observation macro.
  - `value` = valeur de la colonne vintage.
  - `realtime_start` = date de vintage extraite de la colonne.
  - `published_at` = `realtime_start`.
- Erreur explicite si toutes les valeurs ou toutes les dates de publication sont vides.
- Test ajouté : `test_alfred_output_type_2_wide_vintage_schema_is_melted`.

## Impact anti-lookahead

Le merge reste causal : `published_at = vintage_date + macro_publication_lag`, puis `merge_asof(..., direction="backward")`.
