# Sprint 70L2 — aggTrades exact-merge alignment hotfix

## Problème corrigé

Le run 15 jours `aggTrades + bookTicker` produisait bien des barres agrégées `aggTrades` (`bars=360`), mais le merge Silver s'arrêtait car `matched_rows=0`.

Le problème était situé au niveau du join exact `timestamp/symbol` entre les barres `klines` et les barres événementielles agrégées.

## Correctifs

- Normalisation explicite des clés `timestamp/symbol` des deux côtés avant merge exact bar-open.
- Alignement canonique des timestamps `aggTrades` et `bookTicker` sur l'intervalle Binance demandé.
- Diagnostics enrichis si un dataset événementiel contient des barres mais ne matche toujours aucune bougie.
- Maintien du garde-fou anti silent-drop : un `aggTrades` chargé mais non mergé arrête toujours le run.

## Validation sandbox

```bash
pytest -q tests/test_sprint12_aggtrades_funding.py \
  tests/test_sprint14_aggtrades_epoch_strings.py \
  tests/test_sprint70g_aggtrades_silent_drop.py \
  tests/test_sprint70h_event_streaming_fallback.py
```

Résultat : `5 passed, 2 skipped`.
