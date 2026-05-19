# Sprint 32 — Secret manager local pour FRED/ALFRED

## Objectif

Ajouter une gestion propre des secrets pour éviter de hardcoder les clés API dans le code, les manifests ou les ZIP partagés.

## Changements

- Ajout de `src/meta_data_factory/secrets.py`.
- Résolution des secrets par priorité :
  1. valeur explicite CLI (`--api-key`) pour un run ponctuel ;
  2. variable d'environnement existante ;
  3. fichier local `.env` dans le répertoire courant.
- Ajout de `.env.example` partageable.
- Ajout de `.gitignore` pour exclure `.env`, `.env.*` et les sorties locales `data_*`.
- FRED/ALFRED utilisent maintenant `get_secret("FRED_API_KEY")`.
- La clé API est supprimée du payload `_request` écrit en raw JSON.
- Les erreurs HTTP FRED/ALFRED sont encapsulées sans afficher l'URL complète ni la clé.

## Utilisation Windows PowerShell

```powershell
Copy-Item .env.example .env
notepad .env
```

Puis dans `.env` :

```env
FRED_API_KEY=ta_cle_fred_ou_alfred
```

Exemple :

```powershell
python -m meta_data_factory.cli macro-alfred-fetch `
  --series GDP CPIAUCSL UNRATE `
  --start 2020-01-01 `
  --end 2025-12-31 `
  --raw-root data_raw_macro `
  --output-type 2
```

## Note sécurité

Le fichier `.env` reste local et ne doit jamais être partagé. Le ZIP contient seulement `.env.example`.
