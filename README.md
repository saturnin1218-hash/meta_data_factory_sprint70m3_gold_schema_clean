# Meta Data Factory — Sprint 53 DefiLlama CLI Harmonization

Pipeline Binance Vision + Macro FRED/ALFRED + DefiLlama orienté data engineering robuste, causal/PIT-aware et scalable.

Sprint 51 ajoute une nouvelle source **DefiLlama** sous forme de plug-in isolé. Le cœur Binance/Macro n'est pas modifié : la nouvelle source écrit dans ses propres dossiers RAW/BRONZE et peut ensuite être consommée par des étapes Silver/features causalement via `merge_asof backward`.

## Nouveautés Sprint 51

- Nouveau package : `src/meta_data_factory/sources/defillama/`.
- Nouvelles commandes CLI :
  - `defillama-fetch` ;
  - `defillama-raw-to-bronze` ;
  - `defillama-e2e`.
- Datasets DefiLlama supportés :
  - `stablecoins` ;
  - `chain_tvl` ;
  - `protocol_tvl` ;
  - `dex_volumes` ;
  - `perp_volumes` ;
  - `fees_revenue` ;
  - `yields` ;
  - `bridges` ;
  - `hacks`.
- RAW JSON immutable avec `fetched_at`, `available_at`, `content_sha256`, `requested_start`, `requested_end`, `time_contract`.
- BRONZE parquet avec colonnes PIT : `timestamp`, `source_timestamp`, `fetched_at`, `available_at`, `effective_available_at`.
- Manifest Bronze documentant explicitement la limite DefiLlama : historique souvent reconstruit/snapshot, pas une vraie source vintagée comme ALFRED.
- Tests Sprint 51 offline : `tests/test_sprint51_defillama_adapter.py`.

## Commandes DefiLlama

Fetch raw multi-datasets harmonisé avec Binance :

```powershell
python run.py defillama-fetch `
  --datasets stablecoins chain_tvl dex_volumes `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --raw-root data_raw_defillama `
  --defillama-workers 2 `
  --overwrite
```

Compatibilité temporaire : `--dataset chain_tvl` reste accepté pour un seul dataset, mais `--datasets` est désormais le contrat recommandé.

Conversion raw vers Bronze :

```powershell
python run.py defillama-raw-to-bronze `
  --raw-paths data_raw_defillama\defillama\chain_tvl\2024-01-01_2024-03-01_exclusive\chain_tvl_2024-01-01_2024-03-01_exclusive.json `
  --bronze-root data_bronze `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --overwrite
```

E2E multi-datasets :

```powershell
python run.py defillama-e2e `
  --datasets stablecoins chain_tvl protocol_tvl dex_volumes perp_volumes fees_revenue yields bridges hacks `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --raw-root data_raw_defillama `
  --bronze-root data_bronze `
  --overwrite
```

## Granularité et causalité DefiLlama

| Dataset | Granularité typique | Historique | Politique PIT dans le pipeline |
|---|---:|---:|---|
| `stablecoins` | daily/snapshot selon endpoint | oui/partiel | snapshot immutable, `available_at=fetched_at` |
| `chain_tvl` | daily | oui | timestamp d'observation + `available_at=fetched_at` |
| `protocol_tvl` | snapshot courant + champs historiques selon endpoint | partiel | snapshot immutable |
| `dex_volumes` | daily | oui | séries `totalDataChart` filtrées en `[start, end)` |
| `perp_volumes` | daily | oui | séries `totalDataChart` filtrées en `[start, end)` |
| `fees_revenue` | daily | oui | séries `totalDataChart` filtrées en `[start, end)` |
| `yields` | snapshot, parfois intraday | partiel | snapshot immutable |
| `bridges` | snapshot/daily selon endpoint | oui/partiel | snapshot immutable |
| `hacks` | event-driven | oui | événementiel, `available_at=fetched_at` |

DefiLlama est donc traité comme source **PIT-aware mais non true-vintage** : on ne prétend pas connaître l'état exact de l'API à une date passée si l'endpoint fournit un historique reconstruit. Pour éviter le lookahead silencieux, chaque collecte est stockée en RAW immutable et la qualité d'availability est inscrite dans le manifest.

## Tests Sprint 51

```powershell
pytest tests/test_sprint51_defillama_adapter.py -q
```

---

# Documentation Sprint 50.1 Hardening institutionnel

Pipeline Binance Vision + Macro FRED/ALFRED orienté data engineering robuste, causal/PIT-safe et scalable.

Cette version ajoute explicitement les corrections Sprint 50.1 suivantes :

- **Sémantique temporelle stricte `[start, end)`** : `start` est inclus, `end` est exclu. Une commande `--start 2024-01-01 --end 2024-03-01` couvre donc janvier + février, sans télécharger ni merger le 1er mars.
- **Réutilisation Silver sécurisée par fingerprint** : `--reuse-silver` ne réutilise plus un fichier Silver existant uniquement parce que le parquet et le manifest existent. Le manifest doit contenir un `reuse_fingerprint` strictement identique, calculé à partir des datasets demandés, de la configuration Silver/PIT, des options d’exécution pertinentes et des fichiers de code critiques.
- **Tests Sprint 50 dédiés** : `tests/test_sprint50_contracts.py` couvre la sémantique `[start, end)`, les tokens mensuels, le changement de fingerprint et le refus de reuse Silver en cas de mismatch.
- **CI séparée par classes de tests** : `.github/workflows/ci.yml` distingue les suites `unit`, `integration` et `slow`. Les marqueurs pytest sont déclarés dans `pyproject.toml`.

## Contrat temporel officiel

Toutes les périodes utilisateur respectent désormais la convention half-open :

```text
[start, end)
```

Exemples :

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines metrics fundingRate `
  --overwrite
```

Cette commande couvre exactement :

- `2024-01-01 00:00:00` inclus ;
- jusqu’à `2024-03-01 00:00:00` exclu ;
- tokens daily : du 2024-01-01 au 2024-02-29 inclus ;
- tokens monthly Silver : `2024-01`, `2024-02`.

Si `start >= end`, le pipeline échoue immédiatement avec une erreur explicite.

## Contrat `--reuse-silver`

`--reuse-silver` est maintenant un mode strict.

Un bundle Silver mensuel est réutilisé seulement si :

- le parquet existe ;
- le manifest existe ;
- `storage_layer == "silver"` ;
- `write_state == "complete"` ;
- `symbol`, `interval`, `date_token` correspondent ;
- `row_count > 0` ;
- `manifest["reuse_fingerprint"]["hash"]` correspond exactement au fingerprint attendu.

Le fingerprint inclut notamment :

- datasets demandés ;
- `dataset_specs` ;
- tolérances `metrics` / `funding` / `macro` ;
- configuration PIT ;
- `strict_feature_availability` ;
- `bar_publication_lag` ;
- moteurs parquet / aggTrades ;
- options bookTicker pertinentes ;
- hash SHA256 des fichiers de code critiques :
  - `pipeline_full.py` ;
  - `normalization/silver_merge.py` ;
  - `normalization/silver_qa.py` ;
  - `sources/binance/parser.py` ;
  - `sources/binance/pipeline.py`.

En cas de mismatch, le pipeline logge un refus de reuse et reconstruit le mois Silver.

## Commandes de test recommandées

Suite Sprint 50 rapide :

```powershell
pytest tests/test_sprint50_contracts.py -q
```

Suite unit CI :

```powershell
pytest -m "unit" -q
```

Suite intégration hors réseau :

```powershell
pytest -m "integration and not (network or slow)" -q
```

Suite lente locale :

```powershell
pytest -m "slow and not network" -q
```

---


# Documentation historique conservée

# Meta Data Factory — Sprint 43.1 (Binance + Macro PIT strict)

Pipeline complet de collecte, parsing, normalisation et consolidation de données crypto Binance, avec architecture multi-couches orientée robustesse :

- RAW → BRONZE → SILVER
- ingestion multi-datasets Binance Vision et flux snapshot spécialisés
- QA raw / bronze / silver
- manifests et écritures atomiques
- support USDT-M, SPOT, flux spécialisés COIN-M et enrichissement macro FRED/ALFRED PIT strict

---



### Convention PIT des liqbars agrégées

Les datasets `liquidationSnapshotBars` et `PERPliquidationSnapshotBars` utilisent une convention temporelle stricte :

- `timestamp` représente l'ouverture de la barre agrégée ;
- `liq_bar_open_time` reprend cette ouverture ;
- `liq_bar_close_time` représente la fin de la fenêtre agrégée ;
- `liq_published_at` représente l'instant causal à partir duquel la barre peut être utilisée par le Silver merge.

Le merge Silver des liqbars est volontairement `causal-published-only` : une barre 10:00-10:15 n'est jamais injectée dans la ligne 10:00. Elle devient disponible à 10:15. Les stratégies `exact timestamp` et `nearest rescue` sont interdites pour éviter tout lookahead.

## 1. Ce que fait réellement ce projet

Le projet télécharge des données Binance, les normalise dans un format cohérent, applique des contrôles qualité, puis fusionne les datasets dans une vue SILVER exploitable pour :

- analyse de marché
- recherche quantitative
- feature engineering
- machine learning
- préparation de jeux de données pour trading systématique

Le pipeline n'est pas limité aux OHLCV. Il gère aussi des données dérivées et microstructure :

- prix de marché (`klines`)
- prix mark et index (`markPriceKlines`, `indexPriceKlines`)
- prime perp (`premiumIndexKlines`)
- trades agrégés (`aggTrades`)
- funding (`fundingRate`)
- métriques dérivées de positionnement (`metrics`)
- meilleure fourchette bid/ask (`bookTicker`)
- OHLCV spot (`spotKlines`)
- snapshots COIN-M spécialisés via `cm-snapshot-multi-contract`

---

## 2. État réel de cette version

Cette archive inclut le socle Sprint 13 et des extensions déjà présentes dans le code et les tests :

- `klines`
- `markPriceKlines`
- `indexPriceKlines`
- `premiumIndexKlines`
- `aggTrades`
- `fundingRate`
- `metrics`
- `bookTicker`
- `spotKlines`
- flux snapshot COIN-M multi-contrats via `cm-snapshot-multi-contract`
- orchestration E2E `binance-e2e`
- bronze durci avec validation post-write
- silver merge causal avec tolérances, QA centralisée et support PIT
- écriture silver mensuelle et option de sortie silver fusionnée sur plage complète
- enrichissement macro FRED/ALFRED avec routage AUTO, `available_at`, `effective_available_at`, vintages ALFRED et lag de publication

---

## 3. Architecture

```text
RAW
 └── téléchargement ZIP Binance Vision / snapshots spécialisés

BRONZE
 └── parsing CSV / ZIP
 └── normalisation brute
 └── QA raw intégrée
 └── écriture atomique + manifest + hash optionnel

SILVER
 └── merge multi-datasets
 └── alignement temporel causal
 └── tolérances metrics / funding
 └── QA silver
 └── manifest final
```

### Philosophie des couches

**RAW**
- conserve au maximum la matière source téléchargée
- utile pour réanalyse ou reprocessing

**BRONZE**
- impose un schéma plus cohérent par dataset
- ajoute des validations de base
- prépare les données pour les merges

**SILVER**
- aligne les datasets sur un axe temporel commun
- applique les tolérances temporelles
- expose une vue consolidée orientée exploitation

---

## 4. Installation

### Utilisation immédiate

```powershell
python run.py --help
```

### Installation développement

```powershell
pip install -e .[dev]
```

### Dépendance optionnelle recommandée

```powershell
pip install polars
```

`polars` active les chemins accélérés quand ils sont disponibles. Sans `polars`, le pipeline retombe automatiquement sur les branches Pandas/auto prévues par le code.

---

## 5. Commandes principales

### 5.1 Télécharger du raw Binance Vision

```powershell
python run.py binance-fetch --dataset klines --symbol BTCUSDT --interval 1h --start 2024-01-01 --end 2024-01-03 --raw-root data_raw
```

### 5.2 Convertir le raw en bronze

```powershell
python run.py binance-auto-raw-to-bronze --raw-root data_raw --bronze-root data_bronze --dataset klines --symbol BTCUSDT --interval 1h
```

### 5.3 Fusion silver causale sur une période mensuelle

```powershell
python run.py silver-merge --symbol BTCUSDT --interval 1h --date-token 2024-01 --bronze-root data_bronze --silver-root data_silver --qa-policy strict --pit-as-of-time 2024-01-31T23:59:59Z --metrics-publication-lag 5m --funding-publication-lag 10m --strict-feature-availability --bar-publication-lag 0s --parquet-engine auto --aggtrades-engine auto
```

### 5.4 Pipeline complet via fichier de configuration

```powershell
python run.py full-pipeline --config config.yaml
```

Si `config.yaml` n'existe pas encore :

```powershell
python run.py init-config
```

### 5.5 Pipeline complet `binance-e2e`

#### Exemple minimal moderne

```powershell
python run.py binance-e2e --symbol BTCUSDT --interval 1h --start 2025-01-01 --end 2025-01-31 --raw-root data_raw --bronze-root data_bronze --silver-root data_silver
```

Si `--datasets` est omis, la commande utilise le set par défaut défini dans la CLI :

- `klines`
- `metrics`
- `fundingRate`
- `aggTrades`
- `markPriceKlines`
- `indexPriceKlines`
- `premiumIndexKlines`
- `bookTicker`
- `spotKlines`

#### Exemple explicite multi-datasets à jour

```powershell
python run.py binance-e2e --symbol ETHUSDT --interval 1h --start 2024-01-01 --end 2024-01-31 --datasets klines markPriceKlines indexPriceKlines premiumIndexKlines aggTrades fundingRate metrics bookTicker spotKlines --raw-root data_raw --bronze-root data_bronze --silver-root data_silver --fetch-workers 2 --bronze-workers 2 --parser-engine polars --bronze-validation-mode fast --parquet-engine auto --aggtrades-engine auto
```

#### Exemple avec sortie silver unique sur toute la période demandée

```powershell
python run.py binance-e2e --symbol ETHUSDT --interval 1h --start 2025-01-01 --end 2025-06-30 --datasets klines metrics fundingRate aggTrades markPriceKlines indexPriceKlines premiumIndexKlines bookTicker spotKlines --raw-root data_raw --bronze-root data_bronze --silver-root data_silver --fetch-workers 4 --bronze-workers 2 --parser-engine polars --bronze-validation-mode fast --single-silver-output --parquet-engine auto --aggtrades-engine auto
```

#### Exemple validé Sprint 43.1 : Binance + macro PIT strict

Cette commande a été validée sur `ETHUSDT`, `1h`, du 2024-01-01 au 2024-01-05. Elle combine les données Binance dérivées, `markPriceKlines` pour éviter un `mark_price` vide, et le routage macro automatique.

```powershell
python run.py binance-macro-e2e `
  --symbol ETHUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-05 `
  --datasets klines metrics fundingRate markPriceKlines `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --overwrite
```

Résultat attendu :

```text
status: ok
strict_macro_pit: true
CPIAUCSL -> ALFRED
UNRATE   -> ALFRED
DGS10    -> FRED
qa_issue_count: 0
negative_age: 0
```

Important : les options macro sont portées par `binance-macro-e2e`, pas par `binance-e2e`. Dans ce sprint, l'option est `--macro-source AUTO`, pas `--macro-dataset auto`.

#### Options de rétention post-run

Le pipeline peut nettoyer automatiquement le stockage **uniquement si l'exécution se termine avec succès**. Trois modes sont disponibles :

- `keep_all` → garde `RAW + BRONZE + SILVER`
- `keep_raw_and_silver` → supprime `BRONZE`, garde `RAW + SILVER`
- `keep_silver_only` → supprime `RAW + BRONZE`, garde uniquement `SILVER`

Exemple pour garder `RAW + SILVER` :

```powershell
python run.py binance-e2e --symbol ETHUSDT --interval 1h --start 2024-10-01 --end 2024-10-07 --datasets klines metrics fundingRate aggTrades markPriceKlines indexPriceKlines premiumIndexKlines bookTicker PERPliquidationSnapshot --snapshot-asset-root ETHUSD --raw-root data_raw --bronze-root data_bronze --silver-root data_silver --retention-mode keep_raw_and_silver
```

Exemple pour ne conserver que `SILVER` :

```powershell
python run.py binance-e2e --symbol ETHUSDT --interval 15m --start 2024-10-01 --end 2024-10-07 --datasets klines metrics fundingRate aggTrades markPriceKlines indexPriceKlines premiumIndexKlines PERPliquidationSnapshot --snapshot-asset-root ETHUSD --raw-root data_raw_15m --bronze-root data_bronze_15m --silver-root data_silver_15m --retention-mode keep_silver_only
```

Scripts prêts à lancer inclus dans le ZIP :

```powershell
.\scripts\run_ethusdt_2025H1_1h_e2e.ps1
```

```bat
scripts\run_ethusdt_2025H1_1h_e2e.bat
```

### 5.6 Commande `cm-snapshot-multi-contract`

Commande dédiée pour découvrir, télécharger et agréger les snapshots multi-contrats COIN-M.

#### Exemple liquidation snapshot

```powershell
python run.py cm-snapshot-multi-contract --asset-root ETHUSD --dataset PERPliquidationSnapshot --start 2024-01-01 --end 2024-01-03 --out-dir data_raw\cm_snapshot_runs\ETHUSD\PERPliquidationSnapshot\1h\2024-01-01_2024-01-03 --granularity daily --bar-size 1h --contract-scope perp_only --raw-root data_raw --bronze-root data_bronze
```

Cette commande est utilisée pour les flux snapshot spécialisés COIN-M et alimente directement les agrégats bronze adaptés.


### 5.7 Pipeline liqbars complet via `binance-e2e`

Le pipeline E2E sait aussi construire des **liqbars** à partir des snapshots de liquidation COIN-M, puis les joindre automatiquement au dataset SILVER du symbole UM correspondant.

#### Cas le plus courant

- symbole de travail UM: `ETHUSDT`
- asset root snapshot COIN-M: `ETHUSD`
- dataset spécialisé à demander: `PERPliquidationSnapshot`

#### Commande complète

```bash
python run.py binance-e2e --symbol ETHUSDT --interval 1h --start 2024-10-01 --end 2024-10-07 --datasets klines metrics fundingRate aggTrades markPriceKlines indexPriceKlines premiumIndexKlines bookTicker PERPliquidationSnapshot --snapshot-asset-root ETHUSD --raw-root data_raw --bronze-root data_bronze --silver-root data_silver --fetch-workers 1 --bronze-workers 2 --parser-engine polars
```

#### Ce qui se passe exactement

1. le pipeline détecte `PERPliquidationSnapshot` comme dataset snapshot spécialisé ;
2. il appelle `cm-snapshot-multi-contract` en interne ;
3. les ZIP bruts `ETHUSD_PERP-liquidationSnapshot-YYYY-MM-DD.zip` sont découverts et téléchargés ;
4. les events sont **dédupliqués** puis **agrégés sur `interval`** ;
5. un parquet bronze `PERPliquidationSnapshotBars` est produit sous `data_bronze` ;
6. `silver_merge` joint ensuite ces liqbars au dataset final du symbole UM.

#### Colonnes liqbars attendues côté bronze

- `timestamp`
- `liq_event_count_total`
- `liq_notional_total`
- `liq_buy_count`
- `liq_sell_count`
- `liq_snapshot_loaded`
- `liq_bar_has_events`
- `liq_snapshot_available`
- `liq_zero_activity_flag`
- `liq_quality_flag`
- `liq_dedup_ratio`

#### Colonnes dérivées visibles côté SILVER

Le merge SILVER renomme ce bloc avec le préfixe `liq_perp_` et construit en plus des dérivées utiles :

- `liq_perp_event_count`
- `liq_perp_notional`
- `liq_perp_buy_count`
- `liq_perp_sell_count`
- `liq_perp_available`
- `liq_perp_loaded`
- `liq_perp_zero_activity_flag`
- `liq_perp_quality_flag`
- `liq_perp_dedup_ratio`
- `liq_perp_side_imbalance`
- `liq_snapshot_any_available`

#### Interprétation métier rapide

- `liq_perp_event_count` : nombre d'événements de liquidation dans la barre ;
- `liq_perp_notional` : notionnel liquidé total ;
- `liq_perp_buy_count` : liquidations côté buy ;
- `liq_perp_sell_count` : liquidations côté sell ;
- `liq_perp_side_imbalance` : déséquilibre buy/sell ;
- `liq_perp_dedup_ratio` : intensité du nettoyage des doublons ;
- `liq_perp_quality_flag` : qualité du chargement agrégé.

#### Important

- `PERPliquidationSnapshot` est un flux **event-based** ; il n'est pas joint brut au SILVER ;
- le pipeline le convertit d'abord en `PERPliquidationSnapshotBars` ;
- `--snapshot-asset-root` est fortement recommandé pour éviter toute ambiguïté ;
- pour un enrichissement liqbars perp uniquement, `PERPliquidationSnapshot` est le bon dataset à utiliser.

---

## 6. Options modernes importantes

### Parsing / bronze
- `--parser-engine {auto,pandas,polars}`
- `--bronze-validation-mode {strict,fast}`
- `--bronze-compute-file-hash`

### Silver / moteurs parquet
- `--parquet-engine {auto,pandas,polars}`
- `--aggtrades-engine {auto,pandas,polars}`
- `--single-silver-output`
- `--snapshot-asset-root ETHUSD`

### QA / PIT
- `--qa-policy`
- `--pit-as-of-time`
- `--metrics-publication-lag`
- `--funding-publication-lag`
- `--strict-feature-availability` : active la sémantique anti-lookahead stricte pour les features de bar complètes. Dans ce mode, `timestamp` devient le temps de décision/disponibilité et non plus l'ouverture de bougie.
- `--bar-publication-lag` : lag ajouté à `close_time` pour calculer `feature_available_at` des sources OHLCV/mark/index/premium/aggTrades/bookTicker.

### Sémantique temporelle anti-lookahead stricte

Quand `--strict-feature-availability` est activé, le silver ajoute explicitement :

- `bar_open_time` : ouverture réelle de la bougie ;
- `bar_close_time` : clôture réelle de la bougie, issue de `close_time` si disponible ;
- `feature_available_at` : `bar_close_time + bar_publication_lag` ;
- `decision_timestamp` : instant auquel la ligne peut être utilisée par un modèle/backtest ;
- `timestamp` : aligné sur `decision_timestamp` en mode strict.

Les sources de bar complètes (`markPriceKlines`, `indexPriceKlines`, `premiumIndexKlines`, `aggTrades`, `bookTicker`) sont alors fusionnées sur `feature_available_at` en causal backward avec tolérance zéro, et non plus sur le timestamp d'ouverture. Cela empêche qu'un high/low/close/volume de la bougie soit exploité au début de cette même bougie.

---

## 7. Structure des sorties

```text
data_raw/
data_bronze/
  └── {dataset}/{symbol|asset_root}/{interval|na}/YYYY/MM/

data_silver/
  └── {symbol}/{interval}/YYYY/MM/
        ├── silver_merged_*.parquet
        └── *.manifest.json
```

Avec `--single-silver-output`, un fichier silver fusionné couvrant toute la plage demandée est aussi écrit dans un répertoire dédié.

---

## 8. Validation et QA

### QA raw / bronze
- contrôle des colonnes attendues
- gestion des layouts CSV multiples
- validation des timestamps
- seuils de nulls
- hash fichier optionnel
- récupération plus sûre des artefacts bronze existants

### QA silver
- alignement temporel causal
- tolérances configurables pour `metrics` et `fundingRate`
- politique QA centralisée
- mode PIT via `pit_as_of_time`

### Variantes de layouts Binance supportées

Le parser gère les cas suivants :

- CSV avec ou sans header
- BOM UTF-8
- alias / variations de casse d'en-têtes
- layouts `klines*`
- `aggTrades`
- `fundingRate`
- `metrics`
- cas étendus couverts par les tests `bookTicker`, `premiumIndexKlines` et snapshots

---

## 9. Data dictionary détaillé

Cette section documente les colonnes principales par dataset, puis leur projection dans SILVER.

### 9.1 Colonnes communes de base

#### `timestamp`
- timestamp de référence utilisé pour l'alignement temporel
- dans les datasets OHLCV, il correspond généralement à l'ouverture de la bougie
- dans les datasets non OHLCV, il représente le temps de publication ou d'observation normalisé
- c'est la clé principale utilisée pour les merges causaux

#### `symbol`
- instrument concerné, par exemple `BTCUSDT` ou `ETHUSDT`
- sert de clé logique pour l'isolement des sorties bronze et silver

#### `close_time`
- présent surtout sur les jeux de type kline
- correspond à la fin théorique de la bougie
- utile pour audit mais le merge SILVER s'aligne d'abord sur `timestamp`

---

### 9.2 Dataset `klines`

Données OHLCV futures Binance Vision.

| Colonne | Signification | Remarques |
|---|---|---|
| `timestamp` | ouverture de bougie | axe temporel principal |
| `close_time` | fermeture de bougie | informative, souvent redondante |
| `open` | prix d'ouverture | float |
| `high` | plus haut de la bougie | float |
| `low` | plus bas de la bougie | float |
| `close` | prix de clôture | float, prix de référence le plus utilisé |
| `volume` | volume en asset de base | ex. BTC pour BTCUSDT |
| `quote_asset_volume` | volume en devise de cotation | ex. USDT |
| `number_of_trades` | nombre de trades dans la bougie | proxy d'activité |
| `taker_buy_base` | volume taker acheteur en base asset | pression acheteuse agressive |
| `taker_buy_quote` | volume taker acheteur en quote asset | pression acheteuse agressive |

Usage principal :
- prix de référence
- volatilité
- rendement
- activité de marché

---

### 9.3 Dataset `markPriceKlines`

Prix mark utilisés par Binance pour certains mécanismes dérivés. Le mark price est le prix de référence calculé par Binance pour limiter les effets de manipulation du dernier prix échangé. Il sert notamment aux mécanismes de marge, liquidation et funding.

| Colonne | Signification |
|---|---|
| `open` / `high` / `low` / `close` | OHLC du prix mark |

Dans SILVER, ces colonnes sont renommées pour éviter les collisions avec les OHLC de `klines`. Selon la version du merge, les colonnes peuvent apparaître sous forme de bloc mark-price dédié et/ou enrichir les champs associés au funding.

Usage principal :
- référence plus stable que le dernier prix échangé ;
- comparaison last price vs mark price ;
- détection de premium, basis, stress de liquidation ;
- validation des signaux funding et dérivés.

Point pratique validé : si seul `fundingRate` est demandé, `mark_price` peut être entièrement nul selon le layout Binance Vision. Pour obtenir un bloc mark price exploitable, ajoute `markPriceKlines` dans `--datasets`.

---

### 9.4 Dataset `indexPriceKlines`

Prix index de référence.

| Colonne | Signification |
|---|---|
| `open` / `high` / `low` / `close` | OHLC de l'index de référence |

Usage principal :
- fair value de référence
- lecture des écarts mark/index

---

### 9.5 Dataset `premiumIndexKlines`

Prime perpétuelle / bloc premium index.

| Colonne | Signification |
|---|---|
| `open` / `high` / `low` / `close` | OHLC du premium index selon la source Binance |

Usage principal :
- contextualiser les écarts entre prix dérivé et index
- enrichir l'analyse du funding et du positionnement

---

### 9.6 Dataset `fundingRate`

Taux de funding périodique publié par Binance.

| Colonne | Signification | Remarques |
|---|---|---|
| `timestamp` | instant de funding normalisé | plus sparse que les klines |
| `funding_rate` | taux de funding | colonne clé |
| `mark_price` | prix mark associé quand disponible | pas garanti sur toutes les variantes |

Points importants :
- fréquence bien plus basse que les klines ;
- trous normaux possibles ;
- alignement backward-only en SILVER avec tolérance dédiée ;
- ne pas confondre valeur manquante et zéro ;
- `mark_price` dans `fundingRate` peut être nul à 100 % sur certains exports Binance Vision : dans ce cas, utiliser `markPriceKlines` comme source principale du mark price.

---

### 9.7 Dataset `aggTrades`

Trades agrégés Binance.

| Colonne | Signification | Remarques |
|---|---|---|
| `timestamp` | timestamp du trade agrégé | haute fréquence |
| `price` | prix du trade | float |
| `quantity` | quantité | volume élémentaire |
| `is_buyer_maker` | côté de l'agresseur | utile pour pression buy/sell |
| `trade_id` / identifiants associés | identifiant de trade ou plage | dépend du layout source |

Usage principal :
- order flow
- directionnalité agressive
- agrégats microstructure

---

### 9.8 Dataset `bookTicker`

Meilleure fourchette bid/ask observée.

| Colonne | Signification |
|---|---|
| `bid_price` | meilleur bid |
| `bid_qty` | quantité disponible au meilleur bid |
| `ask_price` | meilleur ask |
| `ask_qty` | quantité disponible au meilleur ask |

Usage principal :
- spread
- liquidité immédiate
- tension carnet d'ordres

---

### 9.9 Dataset `spotKlines`

OHLCV spot pour comparaison ou enrichissement.

Les colonnes suivent la même logique que `klines` :
- `timestamp`
- `close_time`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `quote_asset_volume`
- `number_of_trades`
- `taker_buy_base`
- `taker_buy_quote`

Usage principal :
- comparer spot et futures
- construire plus tard des signaux basis ou divergence spot/perp

---

### 9.10 Dataset `metrics`

C'est le bloc le plus important à documenter après les OHLCV, car il regroupe à la fois de l'open interest et des ratios de positionnement.

#### Colonnes brutes Binance réellement gérées par le parser

| Colonne brute | Signification métier |
|---|---|
| `create_time` | timestamp de publication de la métrique |
| `symbol` | instrument |
| `sum_open_interest` | open interest total en nombre de contrats |
| `sum_open_interest_value` | open interest notionnel, typiquement en USDT |
| `count_toptrader_long_short_ratio` | ratio long/short des top traders basé sur le nombre de comptes |
| `sum_toptrader_long_short_ratio` | ratio long/short des top traders basé sur la taille agrégée des positions |
| `count_long_short_ratio` | ratio long/short global basé sur les comptes |
| `sum_taker_long_short_vol_ratio` | ratio de volume taker long vs short, proxy de pression d'achat/vente |

#### Ce que cela signifie concrètement

##### `sum_open_interest`
- nombre total de contrats ouverts
- c'est le vrai bloc open interest du dataset `metrics`
- utile pour confirmer un trend, détecter des entrées de positions ou des fermetures massives

##### `sum_open_interest_value`
- valeur notionnelle de l'open interest
- souvent plus comparable entre périodes que le simple nombre de contrats
- très utile pour lecture du positionnement en taille économique

##### `count_toptrader_long_short_ratio`
- ratio long/short des top traders calculé sur le nombre de comptes
- valeur > 1 : davantage de comptes top traders sont orientés long que short
- valeur < 1 : davantage de comptes top traders sont orientés short que long
- intéressant, mais moins informatif que la version en taille de position

##### `sum_toptrader_long_short_ratio`
- ratio long/short des top traders fondé sur la taille agrégée des positions
- souvent plus pertinent que `count_toptrader_long_short_ratio`
- permet de voir si les gros intervenants sont réellement chargés du côté long ou short

##### `count_long_short_ratio`
- ratio long/short global du marché basé sur le nombre de comptes
- utile pour apprécier le crowding du marché de détail ou l'équilibre global des positions

##### `sum_taker_long_short_vol_ratio`
- ratio de volume taker long vs short
- proxy opérationnel de pression d'achat / vente agressive
- utile pour comparer mouvement de prix et agressivité acheteuse/vendeuse

#### Mapping brut Binance → noms normalisés dans le pipeline

Le parser lit les noms Binance bruts, puis l'adapter les convertit en colonnes standardisées utilisées dans BRONZE/SILVER.

| Colonne brute Binance | Colonne normalisée pipeline |
|---|---|
| `sum_open_interest` | `open_interest` |
| `sum_open_interest_value` | `open_interest_value` |
| `count_toptrader_long_short_ratio` | `toptrader_account_long_short_ratio` |
| `sum_toptrader_long_short_ratio` | `toptrader_position_long_short_ratio` |
| `count_long_short_ratio` | `global_account_long_short_ratio` |
| `sum_taker_long_short_vol_ratio` | `taker_long_short_vol_ratio` |

#### Colonnes `metrics` attendues dans SILVER

| Colonne SILVER | Description |
|---|---|
| `open_interest` | open interest normalisé |
| `open_interest_value` | open interest notionnel normalisé |
| `toptrader_account_long_short_ratio` | top traders, ratio par nombre de comptes |
| `toptrader_position_long_short_ratio` | top traders, ratio par taille de position |
| `global_account_long_short_ratio` | ratio global long/short |
| `taker_long_short_vol_ratio` | pression taker long vs short |

#### Usage analytique recommandé

Ce bloc `metrics` permet déjà de construire des signaux avancés, par exemple :
- variation d'open interest
- divergence prix / open interest
- confirmation de trend par OI
- crowding top traders
- déséquilibre global long/short
- pression taker vs mouvement du prix

#### Précautions
- ce dataset est moins dense que des klines 1m ou 5m
- l'alignement SILVER doit rester causal
- ne pas faire de forward fill aveugle sans règle métier claire
- une valeur manquante ne signifie pas zéro

---

### 9.11 Snapshots spécialisés COIN-M

La commande `cm-snapshot-multi-contract` gère des flux spécialisés comme `PERPliquidationSnapshot`.

Selon le snapshot, les colonnes exactes peuvent varier, mais l'objectif est toujours le même :
- récupérer une mesure spécialisée indisponible dans les OHLCV classiques
- l'agréger dans un format exploitable
- l'intégrer ensuite au pipeline bronze puis silver si le flux le prévoit

---

## 10. Ce que contient typiquement le fichier SILVER final

Le fichier SILVER n'est pas une copie brute d'un dataset Binance. C'est une fusion temporelle causale de plusieurs blocs.

### Bloc prix principal
- `timestamp`
- `symbol`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `quote_asset_volume`
- `number_of_trades`
- `taker_buy_base`
- `taker_buy_quote`

### Bloc funding
- `funding_rate`
- `mark_price` selon disponibilité

### Bloc metrics
- `open_interest`
- `open_interest_value`
- `toptrader_account_long_short_ratio`
- `toptrader_position_long_short_ratio`
- `global_account_long_short_ratio`
- `taker_long_short_vol_ratio`

### Autres blocs selon datasets présents
- colonnes issues de `markPriceKlines`
- colonnes issues de `indexPriceKlines`
- colonnes issues de `premiumIndexKlines`
- colonnes issues de `bookTicker`
- colonnes issues de `spotKlines`
- colonnes issues d'agrégats `aggTrades`

La composition exacte dépend des datasets demandés à l'exécution.

---

## 11. Règles d'interprétation importantes

### 11.1 Causalité
Le merge SILVER est pensé pour rester causal.
Cela signifie qu'une ligne à l'instant `t` ne doit pas exploiter une information publiée après `t`, sous réserve des tolérances et lags configurés.

### 11.2 Tolérances temporelles
Le bloc `metrics` et le bloc `fundingRate` disposent de tolérances dédiées, car leur fréquence n'est pas celle des OHLCV.

### 11.3 Données manquantes
Les datasets Binance ne sont pas tous denses ni synchrones.
Une colonne manquante ou un `NaN` peut signifier :
- publication non disponible
- fréquence plus basse
- trou source
- dataset non demandé

### 11.4 Open interest
Dans ce projet, l'open interest est bien pris en charge via le dataset `metrics`.
Il ne faut donc pas supposer qu'il est absent du pipeline : il est lu dans les colonnes Binance `sum_open_interest` / `sum_open_interest_value`, puis normalisé vers `open_interest` / `open_interest_value`.

---

## 12. Configuration exemple

Le fichier `config.yaml.example` inclus dans cette archive documente les options modernes les plus utiles.

Points notables :
- datasets par défaut à jour
- workers configurables
- moteur parser configurable
- mode QA bronze configurable
- sortie silver unique possible
- tolérances et lags PIT configurables

---

## 13. Tests

Commandes validées Sprint 43.1 :

```powershell
pytest -q
pytest tests/test_sprint33_macro_hardening.py -q
pytest tests/test_sprint42_macro_anti_leakage.py -q
pytest tests/test_sprint43_fallback_logging.py -q
```

Résultats observés :

```text
111 passed, 1 skipped
4 passed sur test_sprint33_macro_hardening.py
```

La suite incluse dans cette archive couvre notamment :

- parsing multilayout
- bronze atomic recovery
- silver atomic recovery
- QA policy
- pipeline complet multi-datasets
- funding rate
- `bookTicker`
- `premiumIndexKlines`
- snapshots COIN-M multi-contrats
- durcissements snapshot jusqu'aux tests Sprint 25

Résultat observé sur Sprint 43.1 :

```text
111 passed, 1 skipped
```

---

## 14. Limites connues

- la composition exacte des colonnes SILVER dépend des datasets demandés
- les snapshots spécialisés peuvent avoir des schémas plus variables
- `metrics` est moins dense que les klines rapides
- l'interprétation métier des ratios doit toujours être replacée dans le contexte du timeframe et du marché

---

## 15. Résumé opérationnel

Si tu veux comprendre rapidement le pipeline :

- `klines` = prix et volumes principaux
- `fundingRate` = coût périodique des positions perp
- `aggTrades` = flow de trades agrégés
- `bookTicker` = meilleure liquidité immédiate
- `metrics` = open interest + ratios de positionnement + pression taker
- `spotKlines` = vue spot complémentaire
- snapshots COIN-M = flux spécialisés hors Vision classique

Le point le plus important à retenir :

> le dataset `metrics` n'est pas un simple bloc secondaire ; il contient le cœur du positionnement dérivé, y compris l'open interest et les ratios long/short.

## Macro data — FRED vs ALFRED, règles PIT explicites

Cette version supporte deux familles macro différentes. Elles ne doivent pas être confondues.

### `macroALFRED` — recommandé pour les séries révisées

`macroALFRED` utilise les vintages historiques ALFRED. C'est la source à privilégier pour les séries macro révisées :

- `CPIAUCSL` — inflation CPI headline
- `UNRATE` — chômage
- `FEDFUNDS` — Fed Funds
- `M2SL` — masse monétaire M2
- autres séries macro lentes avec révisions historiques

Convention temporelle :

```text
timestamp     = date d'observation économique
realtime_start = date de vintage ALFRED
published_at  = realtime_start
silver merge  = backward only sur published_at + macro_publication_lag
```

Donc une valeur ALFRED n'est utilisée dans un backtest que si son vintage était déjà connu au timestamp crypto traité. Les cellules ALFRED vides dans les vintages sont filtrées avant bronze pour éviter de masquer la dernière valeur réellement connue.

Commande ALFRED seule :

```powershell
python -m meta_data_factory.cli macro-alfred-e2e `
  --series CPIAUCSL UNRATE FEDFUNDS M2SL `
  --start 2020-01-01 `
  --end 2025-01-01 `
  --date-token 2025-01 `
  --raw-root data_raw `
  --bronze-root data_bronze
```

### `macroFRED` — séries daily / marché non-vintagées

`macroFRED` est utile pour les séries de marché ou financières quotidiennes qui ne passent pas proprement en ALFRED, par exemple :

- `DGS10` — taux US 10 ans
- `DGS2` — taux US 2 ans
- `VIXCLS` — VIX close
- `SP500` — S&P 500
- `BAMLH0A0HYM2` — High Yield option-adjusted spread
- `DTWEXBGS` — dollar broad nominal index

Attention : FRED classique renvoie souvent la version courante et ses champs `realtime_start/realtime_end` peuvent correspondre à la fenêtre de récupération actuelle. Pour un backtest, le pipeline n'utilise donc plus la date de récupération comme disponibilité historique.

Convention temporelle `macroFRED` :

```text
timestamp     = date d'observation FRED
published_at  = timestamp
silver merge  = backward only sur published_at + macro_publication_lag
```

Avec le défaut `--macro-publication-lag 1D`, une observation FRED daily du 2024-01-02 devient utilisable à partir du 2024-01-03. C'est volontairement conservateur pour éviter de supposer que la donnée de clôture ou de fin de journée était connue dès le début de la journée.

Commande FRED seule :

```powershell
python -m meta_data_factory.cli macro-fred-e2e `
  --series DGS10 DGS2 VIXCLS SP500 BAMLH0A0HYM2 DTWEXBGS `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --date-token 2024-01 `
  --raw-root data_raw `
  --bronze-root data_bronze
```

### Commande auto Binance + macro

Commande complète recommandée pour lancer Binance + macro + bronze + silver en une seule étape avec une seule source macro :

```powershell
python -m meta_data_factory.cli binance-macro-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines metrics fundingRate aggTrades `
  --macro-series CPIAUCSL UNRATE FEDFUNDS `
  --macro-source ALFRED `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver
```

`binance-macro-e2e` supporte maintenant `--macro-source AUTO`, qui mélange proprement `macroALFRED` et `macroFRED` dans un même SILVER avec routage par série.

### Clé API et secret manager

La clé API ne doit jamais être hardcodée dans le code, dans le README ou dans `config.yaml`. Elle doit rester dans une variable d'environnement ou dans `.env` local non versionné.

Méthode Windows PowerShell recommandée :

```powershell
setx FRED_API_KEY "your_fred_api_key_here"
```

Fermer puis rouvrir PowerShell, puis vérifier :

```powershell
echo $env:FRED_API_KEY
```

Alternative `.env` local à la racine du projet :

```env
FRED_API_KEY=your_fred_api_key_here
```

`.env` est exclu du versioning et du partage. `.env.example` sert uniquement de modèle.

### Résumé anti-lookahead macro

- ALFRED : `published_at/available_at = realtime_start` du vintage, puis lag silver.
- FRED : `available_at = timestamp` par convention proxy, réservé aux séries daily/marché ou au debug explicite.
- Les séries révisables (`CPIAUCSL`, `UNRATE`, `FEDFUNDS`, `M2SL`, etc.) sont routées vers ALFRED en mode strict.
- Merge silver : `direction="backward"` uniquement sur `effective_available_at = available_at + macro_publication_lag`.
- Défaut conservateur : `--macro-publication-lag 1D`.
- Pas de `nearest`, pas de backfill, pas d'utilisation d'une valeur macro avant sa disponibilité causale.

---

## Sprint 40 — Fusion macro multi-source ALFRED + FRED

Le pipeline peut maintenant intégrer dans un même silver des séries issues de deux sources macro :

- `macroALFRED` pour les séries révisées/vintage : `CPIAUCSL`, `UNRATE`, `FEDFUNDS`, etc.
- `macroFRED` pour les séries daily/marché : `DGS10`, `DGS2`, `VIXCLS`, `SP500`, `BAMLH0A0HYM2`, `DTWEXBGS`, etc.

### Pourquoi deux sources ?

ALFRED conserve les versions historiques des séries révisées. C'est la meilleure source pour éviter le lookahead sur les données macro révisées.

FRED classique est utile pour les séries daily/marché qui n'ont pas forcément de vintage ALFRED exploitable. Dans ce pipeline, ces séries sont rendues PIT-safe par convention :

```text
available_at = observation timestamp proxy
silver effective availability = available_at + macro_publication_lag
```

Par défaut, `macro_publication_lag = 1D`. Les séries révisables forcées via FRED sont bloquées sauf `--allow-fred-revised-proxy`, car ce mode n'est pas PIT strict.

### Commande full auto recommandée

Créer d'abord un fichier `.env` à la racine :

```env
FRED_API_KEY=your_fred_api_key_here
```

Puis lancer :

```powershell
Remove-Item -Recurse -Force data_raw,data_bronze,data_silver -ErrorAction SilentlyContinue

python -m meta_data_factory.cli binance-macro-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines metrics fundingRate markPriceKlines aggTrades `
  --macro-series CPIAUCSL UNRATE FEDFUNDS DGS10 DGS2 VIXCLS SP500 BAMLH0A0HYM2 DTWEXBGS M2SL `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver
```

### Routage automatique

En `--macro-source AUTO`, le pipeline route automatiquement :

```text
CPIAUCSL, UNRATE, FEDFUNDS, M2SL, WM2NS -> ALFRED
DGS10, DGS2, VIXCLS, SP500, BAMLH0A0HYM2, DTWEXBGS -> FRED
```

Il est possible de forcer le routage :

```powershell
--macro-alfred-series CPIAUCSL UNRATE FEDFUNDS `
--macro-fred-series DGS10 DGS2 VIXCLS SP500 BAMLH0A0HYM2 DTWEXBGS
```

### Vérification des colonnes silver

```powershell
python -c "import pandas as pd; df=pd.read_parquet('data_silver/BTCUSDT/1h/2024/01/silver_merged_BTCUSDT_1h_2024-01.parquet'); print([c for c in df.columns if c.startswith('macro_') and c.endswith('_value')])"
```

Colonnes attendues :

```text
macro_cpiaucsl_value
macro_unrate_value
macro_fedfunds_value
macro_dgs10_value
macro_dgs2_value
macro_vixcls_value
macro_sp500_value
macro_bamlh0a0hym2_value
macro_dtwexbgs_value
macro_m2sl_value
```

### Vérification anti-lookahead

```powershell
python -c "import pandas as pd; df=pd.read_parquet('data_silver/BTCUSDT/1h/2024/01/silver_merged_BTCUSDT_1h_2024-01.parquet'); cols=['timestamp','macro_cpiaucsl_value','macro_cpiaucsl_published_at','macro_dgs10_value','macro_dgs10_published_at']; print(df[cols].head(80))"
```

Pour chaque série, `timestamp - macro_<serie>_published_at` doit être positif ou nul quand une valeur est présente.


## Sprint 44.1 / 44.2 — auditabilité stricte et logs de performance

### Sprint 44.1 — manifest + noms de colonnes temporelles

En mode `--strict-feature-availability`, le Silver expose désormais des noms de colonnes temporelles stables et non suffixés :

- `bar_open_time` : ouverture de la bougie de base ;
- `bar_close_time` : clôture de la bougie de base ;
- `feature_available_at` : moment où les features de la ligne sont considérées disponibles ;
- `decision_timestamp` / `timestamp` : moment de décision en mode strict ;
- colonnes sources préfixées, par exemple `_mark_bar_open_time`, `_mark_bar_close_time`, `_mark_feature_available_at`.

Le manifest Silver remonte aussi à la racine :

- `strict_feature_availability` ;
- `bar_publication_lag` ;
- `max_feature_available_at` ;
- `negative_availability_age_count` ;
- bornes `bar_open_time_*`, `bar_close_time_*`, `feature_available_at_*`, `decision_timestamp_*`.

### Sprint 44.2 — logs performance par dataset bronze

L'étape bronze logge maintenant une ligne par dataset avec durée, nombre d'items, succès, erreurs QA, fichiers écrits, débit approximatif et moteur parser utilisé. Exemple :

```text
Bronze dataset aggTrades terminé en 2m 14.32s: items=10 success=10 failed=0 qa_failed=0 written=10 written/sec=0.074 parser_engine=polars
```

Le résumé `bronze_summary.by_dataset` inclut aussi `duration_sec` et `written_per_sec`, plus `dataset_durations_sec` au niveau bronze.


## Sprint 44.3 — bookTicker Polars

Le dataset `bookTicker` est désormais prioritaire sur le chemin Polars en bronze :

- `--parser-engine auto` résout `bookTicker` en `polars` si Polars est installé ;
- `--parser-engine polars` n'est plus rétrogradé silencieusement en Pandas ;
- le schéma bronze `bookTicker` reste inchangé ;
- les logs Sprint 44.2 affichent le parser effectif par dataset.

Commande de benchmark :

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-02-01 `
  --end 2024-02-03 `
  --datasets klines aggTrades bookTicker fundingRate metrics `
  --strict-feature-availability `
  --parser-engine auto `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --overwrite
```

## Sprint 44.4 — Silver event Polars fast path

Pour les flux évènementiels denses `bookTicker` et `aggTrades`, le silver dispose maintenant d'un chemin rapide Polars : lecture Parquet projetée, filtrage temporel et agrégation dynamique avant conversion Pandas. Cela évite de charger tous les events en Pandas avant resampling.

Commande de benchmark recommandée :

```powershell
Remove-Item -Recurse -Force data_raw_test,data_bronze_test,data_silver_test -ErrorAction SilentlyContinue

python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-02-01 `
  --end 2024-02-03 `
  --datasets klines aggTrades bookTicker fundingRate metrics `
  --parser-engine polars `
  --parquet-engine polars `
  --aggtrades-engine polars `
  --strict-feature-availability `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --overwrite
```

Surveillez surtout les lignes :

```text
Bronze dataset bookTicker terminé en ...
Étape silver terminée en ...
```

---

## Sprint 45 — Memory Safe Silver

Le Sprint 45 ajoute une architecture silver plus sûre pour les datasets événementiels massifs (`bookTicker`, `aggTrades`).

### Pourquoi

Un stress test multi-mois avec `bookTicker` peut saturer la mémoire virtuelle Windows. Le symptôme typique est un événement Windows `Resource-Exhaustion-Detector` avec `python.exe` à plusieurs dizaines de Go.

### Ce qui change

- `bookTicker` silver est agrégé partition par partition.
- `aggTrades` silver est agrégé partition par partition.
- Le moteur évite de concaténer tous les évènements d'un mois avant agrégation.
- La mémoire est journalisée si `psutil` est disponible.
- Un garde-fou arrête proprement le run avant crash machine.

### Nouvelle option

```powershell
--max-memory-percent 88
```

Désactiver le garde-fou :

```powershell
--max-memory-percent 0
```

### Test conseillé

```powershell
pytest -q
pytest -q tests/test_sprint45_memory_safe_silver.py -v
```

### Run sécurisé recommandé

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-04-01 `
  --datasets klines aggTrades bookTicker fundingRate metrics markPriceKlines `
  --parser-engine polars `
  --parquet-engine polars `
  --aggtrades-engine polars `
  --strict-feature-availability `
  --max-memory-percent 88 `
  --raw-root data_raw_stress `
  --bronze-root data_bronze_stress `
  --silver-root data_silver_stress `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --overwrite
```

Pour les runs multi-années avec `bookTicker`, utiliser des lots mensuels ou trimestriels tant que le fetch/bronze event-native streaming n'est pas finalisé.


## Sprint 46 — Fetch hardening Windows + préparation streaming event-driven

Sprint 46 ajoute un durcissement conservateur du fetch Binance Vision :

- plafonnement sûr des workers sous Windows (`fetch-workers` effectif max 2 par défaut) ;
- opt-out possible avec `MDF_ALLOW_UNSAFE_FETCH_WORKERS=1` ;
- retry renforcé sur HTTP 408/425/429/500/502/503/504 ;
- backoff avec jitter ;
- fermeture propre des workers en cas d'interruption ;
- erreurs worker structurées dans le manifest ;
- champs de diagnostic `attempt`, `duration_sec`, `max_retries` sur les téléchargements.

Configuration stable Windows recommandée :

```powershell
python run.py binance-macro-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines aggTrades fundingRate metrics markPriceKlines indexPriceKlines premiumIndexKlines `
  --macro-series CPIAUCSL UNRATE FEDFUNDS DGS10 WM2NS `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --parser-engine polars `
  --parquet-engine polars `
  --aggtrades-engine polars `
  --strict-feature-availability `
  --fetch-workers 2 `
  --bronze-workers 2 `
  --overwrite
```

Pour tester plus de parallélisme fetch sous responsabilité utilisateur :

```powershell
$env:MDF_ALLOW_UNSAFE_FETCH_WORKERS="1"
```

## Sprint 47 — bookTicker Streaming Aggregation

Le pipeline supporte un mode expérimental opt-in pour agréger `bookTicker` en streaming pendant le bronze, sans charger le CSV complet en mémoire.

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --parser-engine polars `
  --bookticker-streaming `
  --bookticker-chunk-rows 500000 `
  --overwrite
```

Le manifest bronze contient `bookticker_streaming=true` et un bloc `bookticker_streaming_stats` pour auditer le nombre d'événements lus, d'événements valides, de chunks et de barres produites.

## Sprint 48 — bookTicker Fast Aggregator

Le mode recommandé pour accélérer `bookTicker` tout en restant memory-safe est :

```powershell
python run.py binance-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --datasets klines bookTicker `
  --raw-root data_raw_bt48_2m `
  --bronze-root data_bronze_bt48_2m `
  --silver-root data_silver_bt48_2m `
  --fetch-workers 1 `
  --bronze-workers 2 `
  --parser-engine polars `
  --bookticker-streaming `
  --bookticker-fast `
  --bookticker-no-std `
  --overwrite
```

Nouveaux flags :

- `--bookticker-fast` : active l'agrégateur vectorisé Sprint 48.
- `--bookticker-no-std` : désactive les `std` bookTicker coûteux pour privilégier la vitesse.
- `--bronze-workers 2` ou `3` : active le parallélisme par ZIP/jour en mode fast bookTicker.

Le manifest Bronze contient `bookticker_streaming_stats.fast_mode`, `compute_std` et `engine`.

---

# Sprint 52 — DefiLlama Silver Enrichment

Sprint 52 ajoute l'enrichissement Silver DefiLlama **sans toucher à l'intégrité de la Silver Binance/Macro existante**.

## Principe d'intégrité

La commande Sprint 52 lit une Silver Binance validée :

```text
data_silver/<SYMBOL>/<INTERVAL>/<YYYY>/<MM>/silver_merged_<SYMBOL>_<INTERVAL>_<YYYY-MM>.parquet
```

Puis écrit une sortie séparée :

```text
data_silver_defillama/<SYMBOL>/<INTERVAL>/<YYYY>/<MM>/silver_defillama_merged_<SYMBOL>_<INTERVAL>_<YYYY-MM>.parquet
```

La Silver originale n'est pas modifiée.

## Commande

```powershell
python -m meta_data_factory.cli defillama-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --datasets stablecoins chain_tvl protocol_tvl dex_volumes perp_volumes fees_revenue yields bridges hacks `
  --binance-silver-root data_silver `
  --defillama-bronze-root data_bronze `
  --output-root data_silver_defillama `
  --availability-mode reconstructed_daily `
  --defillama-publication-lag 1D `
  --tolerance 370D `
  --overwrite
```

## Modes PIT DefiLlama

| Mode | Usage | Sémantique |
|---|---|---|
| `reconstructed_daily` | Recherche/backtest | `effective_available_at = observation timestamp + lag` |
| `snapshot_strict` | Replay strict/live snapshots | utilise `effective_available_at` ou `available_at` Bronze |

⚠️ DefiLlama Free API n'est pas une source vintage comme ALFRED. Beaucoup d'historiques sont reconstruits. Le manifest indique explicitement cette limite.

## Features produites

Exemples de colonnes :

- `dl_stablecoins_primary_value`
- `dl_stablecoins_primary_momentum_7d`
- `dl_stablecoins_primary_momentum_30d`
- `dl_chain_tvl_primary_value`
- `dl_dex_volumes_primary_value`
- `dl_perp_volumes_primary_value`
- `dl_fees_revenue_primary_value`
- `dl_yields_primary_value`
- `dl_bridges_primary_value`
- `dl_hacks_stress_30d`
- `feature_dl_stablecoin_liquidity_7d`
- `feature_dl_stablecoin_liquidity_30d`
- `feature_dl_dex_to_binance_quote_volume`
- `feature_dl_perp_to_dex_volume`
- `feature_dl_revenue_to_chain_tvl`
- `feature_dl_yield_risk_appetite`
- `feature_dl_bridge_flow_proxy`
- `feature_dl_hack_stress_30d`

## Contrôle causal

Le merge est toujours :

```text
merge_asof backward
```

Le manifest contient :

```text
coverage_report.negative_age_count = 0
```

Un `negative_age_count > 0` déclenche une erreur.

---

# Sprint 52.1 — DefiLlama stablecoins hotfix

Le dataset `stablecoins` utilise désormais l’endpoint historique gratuit :

```text
https://stablecoins.llama.fi/stablecoincharts/all
```

Raison : l’ancien endpoint `/stablecoins` renvoie une photographie courante des actifs, sans date d’observation historique exploitable. Avec un contrat `[start, end)`, le Bronze pouvait donc devenir vide lorsque la période demandée était passée.

---

# Sprint 53 — Harmonisation CLI DefiLlama

Sprint 53 uniformise DefiLlama avec le contrat multi-datasets de Binance.

## Nouveau contrat recommandé

```powershell
python -m meta_data_factory.cli defillama-fetch `
  --datasets stablecoins chain_tvl dex_volumes `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --raw-root data_raw `
  --overwrite
```

## Compatibilité arrière

L'ancien alias reste accepté pour éviter de casser les scripts existants :

```powershell
python -m meta_data_factory.cli defillama-fetch `
  --dataset stablecoins `
  --start 2024-01-01 `
  --end 2024-02-01
```

Mais il est déprécié : utiliser `--datasets`, même pour un seul dataset.

## Parallélisation optionnelle

`--defillama-workers N` permet de paralléliser les fetchs par dataset. Le défaut reste `1` pour garder des logs déterministes et limiter les surprises réseau.

```powershell
python -m meta_data_factory.cli defillama-e2e `
  --datasets stablecoins chain_tvl dex_volumes fees_revenue `
  --start 2024-01-01 `
  --end 2024-06-01 `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --defillama-workers 2 `
  --overwrite
```

## Tests Sprint 53

```powershell
pytest tests/test_sprint53_defillama_cli_contract.py -q
```


## Sprint 53.2 — DefiLlama stablecoins parser hardening

DefiLlama `stablecoins` uses the free historical endpoint:

```text
https://stablecoins.llama.fi/stablecoincharts/all
```

The Bronze parser accepts the known historical shapes returned by this endpoint, including:

```json
{"date": 1704067200, "totalCirculatingUSD": {"peggedUSD": 100.0}}
```

and:

```json
[1704067200, {"totalCirculatingUSD": {"peggedUSD": 100.0}}]
```

It creates stable aliases such as `stablecoin_total_supply_usd` and keeps PIT metadata (`fetched_at`, `available_at`, `effective_available_at`).

For free smoke tests, prefer:

```powershell
python -m meta_data_factory.cli defillama-e2e `
  --datasets stablecoins chain_tvl protocol_tvl dex_volumes fees_revenue hacks `
  --start 2024-01-01 `
  --end 2024-01-16 `
  --raw-root data_raw_full15 `
  --bronze-root data_bronze_full15 `
  --defillama-workers 1 `
  --overwrite
```

`perp_volumes` may return HTTP 402 on the free API. Exclude it from free tests unless paid API support is configured.


## Sprint 54 — DefiLlama Silver hardening

Sprint 54 durcit l'enrichissement Silver DefiLlama sans modifier le cœur Binance/Macro.

### Points clés

- `defillama-silver-merge` accepte maintenant les racines explicites :
  - `--silver-root` / `--binance-silver-root`
  - `--bronze-root` / `--defillama-bronze-root`
- `--feature-mode core` est le défaut recommandé : schéma réduit, features principales, manifest PIT.
- `--feature-mode full` conserve l'ancien comportement large pour exploration/recherche.
- Les warnings Pandas `DataFrame is highly fragmented` sont corrigés par concaténation groupée des colonnes.

### Merge recommandé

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

### Mode large exploratoire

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

Le mode `core` est préférable en production car certains endpoints DefiLlama, notamment `protocol_tvl`, peuvent exposer des centaines ou milliers de colonnes dynamiques.


## Sprint 54.1 — Test-suite hotfix

- Tests historiques alignés sur la sémantique half-open `[start, end)`.
- Parser DefiLlama stablecoins: normalisation de la colonne brute `date` quand l'API mélange Unix days numériques et chaînes numériques.
- Objectif: `pytest -q` local ne doit plus échouer sur les tests Sprint 22/26/53.2.

## Sprint 55 — Commande multisource unique

Sprint 55 ajoute une orchestration unique pour produire une Silver enrichie Binance + Macro + DefiLlama sans écraser la Silver Binance/Macro d'origine.

```powershell
python run.py binance-macro-defillama-e2e `
  --symbol ETHUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-15 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets stablecoins chain_tvl `
  --feature-mode core `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --output-root data_silver_defillama `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --defillama-workers 1 `
  --overwrite
```

### Reuse

La commande accepte :

- `--reuse-raw`
- `--reuse-bronze`
- `--reuse-silver`

Ces options permettent de relancer rapidement un pipeline partiel sans retélécharger ni recalculer les couches déjà valides.

### DefiLlama paid API

Certains endpoints DefiLlama peuvent répondre `HTTP 402`. Par défaut, Sprint 55 ne fait plus échouer tout le run : le dataset est marqué `skipped_requires_paid_api`. Pour forcer un échec strict :

```powershell
--fail-on-paid-api-required
```

### Performance

Les résultats/manifests DefiLlama incluent désormais des blocs `performance` avec durées, reuse et rows/sec lorsque disponible.

## Sprint 59.2 — Dune Raw → Bronze

Après `dune-fetch`, convertir les RAW Dune en Bronze Parquet :

```powershell
python run.py dune-raw-to-bronze `
  --metrics stablecoin_net_issuance cex_stablecoin_netflow btc_cex_netflow eth_cex_netflow whale_to_cex_flow `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --granularity 1h `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --overwrite
```

Sortie :

```text
data_bronze/dune/<metric>/1h/YYYY/MM/dune_<metric>_1h_YYYY-MM.parquet
data_bronze/dune/<metric>/1h/YYYY/MM/dune_<metric>_1h_YYYY-MM.manifest.json
```

Le Bronze Dune ajoute `available_at`, `effective_available_at`, `_dune_age_seconds` et les métadonnées de requête/exécution nécessaires au futur merge Silver PIT-safe.


## Sprint 61 — Dune Credit Guard + Incremental Cache

Sprint 61 ajoute une couche de sécurité crédits autour de `dune-fetch`:

```powershell
python run.py dune-fetch `
  --metrics dune_corepack_v1 `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --granularity 1d `
  --raw-root data_raw_dune `
  --dry-run-cost-plan
```

Garde-fous par défaut:

- `--max-dune-queries-per-run 1` pour privilégier la requête mutualisée `dune_corepack_v1`;
- `--max-dune-days-per-run 31` pour forcer les fenêtres mensuelles;
- cache strict par manifest (`query_hash`, paramètres et date range);
- `--force-dune-execute` obligatoire pour relancer volontairement Dune en cas d'overwrite/cache existant.

Exécution réelle après validation du dry-run:

```powershell
python run.py dune-fetch `
  --metrics dune_corepack_v1 `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --granularity 1d `
  --raw-root data_raw_dune
```

## Sprint 62 — Full Multisource Dune E2E Orchestrator

Nouvelle commande finale :

```powershell
python run.py binance-macro-defillama-yfinance-dune-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets stablecoins chain_tvl `
  --yfinance-tickers ^GSPC ^IXIC ^VIX DX-Y.NYB TLT GC=F CL=F ^FCHI ^GDAXI ^N225 `
  --dune-metrics dune_corepack_v1 `
  --dune-granularity 1d `
  --raw-root data_raw_all `
  --bronze-root data_bronze_all `
  --silver-root data_silver_base `
  --yfinance-output-root data_silver_all_pre_dune `
  --output-root data_silver_all_final `
  --gold-root data_gold `
  --reuse-raw `
  --reuse-bronze
```

Sortie finale mensuelle alignée :

```text
data_silver_all_final\BTCUSDT\1h\YYYY\MM\silver_dune_merged_BTCUSDT_1h_YYYY-MM.parquet
```

L'export Gold sait désormais lire les fichiers `silver_dune_merged_*` en priorité.
Pour vérifier les crédits Dune sans exécuter le pipeline :

```powershell
python run.py binance-macro-defillama-yfinance-dune-e2e `
  --symbol BTCUSDT --interval 1h --start 2024-01-01 --end 2024-02-01 `
  --dry-run-cost-plan
```

## Sprint 64 — Deribit Silver Context

Après `deribit-e2e`, construire une couche Silver Deribit agrégée :

```powershell
python run.py deribit-silver-context `
  --currency BTC `
  --bronze-root data_bronze `
  --output-root data_silver_deribit `
  --overwrite
```

Sortie :

```text
data_silver_deribit/deribit/context/BTC/<date_token>/silver_deribit_context_BTC_<date_token>.parquet
```

Features principales :

- `deribit_perp_mark_price`, `deribit_perp_index_price`, `deribit_perp_basis`, `deribit_perp_basis_pct`
- `deribit_futures_total_open_interest`, `deribit_dated_futures_oi_weighted_basis_pct`
- `deribit_options_atm_mark_iv`, `deribit_options_atm_iv_7d`, `deribit_options_atm_iv_30d`, `deribit_options_iv_term_slope_30d_7d`
- `deribit_options_put_call_oi_ratio`, `deribit_options_95p_105c_skew`
- `deribit_options_net_gamma`, `deribit_options_net_vega`

Cette couche est volontairement séparée du Silver Binance principal afin d’éviter d’injecter directement les strikes/options bruts très bruités.

## Sprint 65 — Deribit PIT-safe merge + dtype hardening

### 1) Durcissement dtype du Silver Deribit Context

Sprint 65 force les features scalaires `deribit_*` en numérique dans `deribit-silver-context`, sauf les identifiants explicites comme `deribit_options_atm_instrument`.

Colonnes corrigées notamment :

```text
deribit_options_95p_105c_skew
deribit_options_call_105_mark_iv
deribit_options_put_call_oi_ratio
```

### 2) Merge PIT-safe vers le Silver principal

Commande type :

```powershell
python run.py deribit-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2026-05 `
  --currency BTC `
  --binance-silver-root data_silver `
  --deribit-silver-root data_silver_deribit `
  --output-root data_silver_deribit_merged `
  --tolerance 7D `
  --overwrite
```

Le merge utilise :

```text
left_on  = timestamp
right_on = deribit_available_at
direction = backward
```

Le Silver source n'est pas écrasé. La sortie est écrite sous :

```text
data_silver_deribit_merged/<SYMBOL>/<interval>/<YYYY>/<MM>/silver_deribit_merged_<SYMBOL>_<interval>_<YYYY-MM>.parquet
```

### 3) Vérifications rapides

```powershell
python -c "import pandas as pd, glob; f=glob.glob(r'data_silver_deribit_merged\BTCUSDT\1h\2026\05\*.parquet')[0]; df=pd.read_parquet(f); print(df.shape); print([c for c in df.columns if c.startswith('deribit_')][:40]); print(df[['timestamp','deribit_available_at','deribit_context_age_seconds','deribit_options_atm_mark_iv','deribit_options_put_call_oi_ratio']].tail())"
```

```powershell
python -c "import json, glob, pprint; f=glob.glob(r'data_silver_deribit_merged\BTCUSDT\1h\2026\05\*.manifest.json')[0]; d=json.load(open(f)); pprint.pp(d['merge_safety']); pprint.pp(d['coverage_report']); pprint.pp(d['dtype_hardening'])"
```

## Sprint 66 — Orchestrateur global avec Deribit

Nouvelle commande :

```powershell
python run.py binance-macro-defillama-yfinance-dune-deribit-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2026-05-01 `
  --end 2026-05-13 `
  --datasets klines `
  --deribit-currency BTC `
  --deribit-max-instruments 50 `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --yfinance-output-root data_silver_all `
  --dune-output-root data_silver_all_dune `
  --deribit-silver-root data_silver_deribit `
  --output-root data_silver_all_deribit `
  --overwrite
```

La commande exécute le pipeline existant jusqu'à Dune, puis ajoute Deribit comme couche finale de contexte volatility/risk : RAW/Bronze Deribit, Silver Context Deribit, puis merge PIT-safe final via `available_at`.

`--allow-forward-debug` est disponible uniquement pour vérifier la propagation des colonnes quand le snapshot Deribit live est plus récent que les bougies Binance disponibles. Ce mode n'est pas PIT-safe et ne doit pas être utilisé en backtest ou production.

## Sprint 66.2 — Global export Deribit hotfix

Le `silver-global-export` accepte maintenant les fichiers finaux Deribit :

```text
silver_deribit_merged_<SYMBOL>_<INTERVAL>_<YYYY-MM>.parquet
```

Commande de vérification :

```powershell
python run.py silver-global-export `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2026-05-01 `
  --end 2026-05-13 `
  --silver-root data_silver_all_deribit `
  --gold-root data_gold `
  --overwrite
```

## Sprint 67 — Production Causal Hardening

Depuis Sprint 67, les commandes Silver/e2e sont `research-safe` par défaut : `strict_feature_availability=True`, garde-fou contre les merges forward non PIT-safe, et manifests enrichis avec `causality_verdict`. Pour un debug legacy uniquement, utiliser explicitement `--legacy-unsafe-mode` et, si nécessaire, `--legacy-non-strict-feature-availability`.

## Sprint 70I — Deribit Historical Options Engine V2

Le moteur options historiques Deribit produit désormais des aliases institutionnels PIT-safe :

- `deribit_opt_atm_iv`
- `deribit_opt_skew`
- `deribit_opt_gamma`
- `deribit_opt_put_call_ratio`
- `deribit_opt_flow`
- `deribit_opt_oi`

Exemple :

```powershell
python -m meta_data_factory.cli deribit-options-history-fetch `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-root data_raw_deribit_options_history `
  --overwrite

python -m meta_data_factory.cli deribit-options-history-features `
  --trade-paths data_raw_deribit_options_history\BTC\2024-01-01_2024-02-01_exclusive\deribit_options_history_trades_BTC_2024-01-01_2024-02-01_exclusive.parquet `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-root data_silver_all_deribit_options `
  --ffill-limit-hours 6 `
  --overwrite

python -m meta_data_factory.cli deribit-options-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --base-silver-root data_silver_all `
  --options-silver-path data_silver_all_deribit_options\BTC\1h\2024-01-01_2024-02-01_exclusive\silver_deribit_options_features_BTC_1h_2024-01-01_2024-02-01_exclusive.parquet `
  --output-root data_silver_all_deribit_options_merged `
  --tolerance 0s `
  --overwrite
```

Les features sont disponibles uniquement à la clôture de la bougie (`deribit_opt_feature_available_at = timestamp`) et le merge reste causal (`backward`, `negative_age_count=0`).


## Sprint 70J — Data Completeness & Collection Hardening

Sprint 70J verrouille la phase de collecte/normalisation avant Feature Engineering avancé. Deux commandes sont ajoutées :

```powershell
python run.py deribit-options-history-to-bronze `
  --trade-paths <raw_deribit_options_history.parquet> `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --interval 1h `
  --output-root data_bronze_deribit_options_history `
  --overwrite
```

Cette commande transforme les trades options historiques Deribit en Bronze propre sans alpha : timestamps, `available_at`, instrument, expiry, strike, call/put, typage, QA et manifest de couverture.

```powershell
python run.py collection-completeness-audit `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --output-path data_quality\collection_completeness_audit_2024-01.json
```

Cette commande produit un audit global de complétude des racines Raw/Bronze/Silver : sources présentes, manifests, parquets, row_count, coverage et statut `complete / partial / empty / missing`.

## Sprint 70K — Deribit Historical Silver PIT Merge

Sprint 70K ajoute une étape Silver simple pour les trades options historiques Deribit, sans feature engineering alpha avancé.

Objectif : transformer le Bronze Deribit historique propre de 70J en agrégats horaires PIT-safe, puis les merger dans une Silver existante.

Commandes ajoutées :

```powershell
python run.py deribit-options-history-simple-silver `
  --bronze-paths data_bronze_deribit_options_history\BTC\1h\2024-01-01_2024-02-01_exclusive\bronze_deribit_options_history_trades_BTC_1h_2024-01-01_2024-02-01_exclusive.parquet `
  --currency BTC `
  --start 2024-01-01 `
  --end 2024-02-01 `
  --interval 1h `
  --output-root data_silver_deribit_options_history `
  --overwrite
```

```powershell
python run.py deribit-options-history-silver-merge `
  --symbol BTCUSDT `
  --interval 1h `
  --date-token 2024-01 `
  --base-silver-root data_silver_all `
  --options-silver-path data_silver_deribit_options_history\BTC\1h\2024-01-01_2024-02-01_exclusive\silver_deribit_options_history_simple_BTC_1h_2024-01-01_2024-02-01_exclusive.parquet `
  --output-root data_silver_all_deribit_options `
  --tolerance 0s `
  --overwrite
```

Colonnes simples produites :

- `deribit_opt_hist_trade_count`
- `deribit_opt_hist_call_trade_count`
- `deribit_opt_hist_put_trade_count`
- `deribit_opt_hist_contracts`
- `deribit_opt_hist_call_contracts`
- `deribit_opt_hist_put_contracts`
- `deribit_opt_hist_notional_usd`
- `deribit_opt_hist_active_contract_count`
- `deribit_opt_hist_oi` si présent dans la source
- `deribit_opt_hist_put_call_volume_ratio`
- `deribit_opt_hist_available_at`
- `deribit_opt_hist_source_timestamp`
- `deribit_opt_hist_age_seconds`

Politique 70K : aucune colonne avancée de type IV/skew/gamma/régime/signal n’est produite ici. Le feature engineering reste volontairement séparé pour le futur Research Lab.

QA PIT :

- merge `pd.merge_asof(..., direction="backward")`,
- `negative_age_count = 0` obligatoire,
- coverage `matched_rows / row_count`,
- lineage `alpha_feature=false` dans le manifest.


## Sprint 70L — Gold final multi-source propre

Le Sprint 70L ajoute un export Gold final propre via `gold-final-multisource-clean`.

Objectif : fusionner les Silver mensuels PIT-safe déjà nettoyés, en privilégiant les fichiers `silver_deribit_options_history_merged_*` quand ils existent, sans introduire de feature engineering alpha avancé.

Commande type :

```powershell
python run.py gold-final-multisource-clean `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-03-01 `
  --silver-root data_silver_all_deribit_options `
  --gold-root data_gold `
  --require-deribit-history `
  --overwrite
```

Le manifest Gold contient `gold_policy` et `gold70l_validation`. Les colonnes de type signal, target, label, régime, z-score ou options alpha avancées sont bloquées à ce stade.
