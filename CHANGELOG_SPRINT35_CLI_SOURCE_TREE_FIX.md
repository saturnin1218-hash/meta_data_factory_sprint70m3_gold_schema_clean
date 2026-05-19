# Sprint 35 — CLI source-tree fix

## Problème corrigé

Sur Windows, `python -m meta_data_factory.cli ...` pouvait résoudre une ancienne version installée du package au lieu du code présent dans le ZIP, car le projet utilise un layout `src/`.

Symptôme observé :

```text
invalid choice: 'macro-alfred-fetch'
choose from ... binance-fetch ... silver-merge
```

## Correctif

Ajout d'un shim local `meta_data_factory/__init__.py` à la racine du projet.

Ce shim étend le chemin du package vers `src/meta_data_factory`, ce qui permet d'exécuter directement :

```powershell
python -m meta_data_factory.cli macro-alfred-fetch --help
```

sans devoir faire `pip install -e .` et sans tomber sur une ancienne version installée globalement.

## Validation

```text
96 passed
```
