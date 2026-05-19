# Sprint 70M2 — Institutional E2E Memory Safe Orchestrator

## Objectif
Rendre la commande unique `institutional-full-e2e` compatible avec le chemin validé Sprint 70L5/70L6 :

- `bookTicker` memory-safe dans le run institutionnel complet ;
- flags bookTicker exposés au parser CLI ;
- defaults sûrs via `--memory-safe` ;
- Deribit historique options simple conservé comme branche historique PIT-safe ;
- Gold final propre conservé.

## Changements clés

### CLI `institutional-full-e2e`
Ajout des options :

- `--bookticker-streaming`
- `--bookticker-direct-bronze`
- `--bookticker-chunk-rows`
- `--bookticker-fast`
- `--bookticker-no-std`
- `--bookticker-engine`
- `--memory-safe`
- `--no-memory-safe`

### Defaults institutionnels
Quand `bookTicker` est demandé, `--memory-safe` force :

- `bookticker_streaming=True`
- `bookticker_fast=True`
- `bookticker_no_std=True`

Le but est d'éviter le retour au chemin bookTicker lourd observé dans Sprint 70M.

## Validation sandbox

- Compilation Python OK.
- `institutional-full-e2e --help` expose bien les nouveaux flags.
- Suite pytest partielle : 181 passed, 36 skipped ; échecs restants liés principalement à l'absence de moteur parquet `pyarrow/fastparquet` dans le sandbox, plus un test historique de priorité de nom de fichier hors sujet.
