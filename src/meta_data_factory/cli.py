from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from datetime import timedelta
from typing import Any

from meta_data_factory.config_loader import ensure_config, init_config, load_config
from meta_data_factory.logging_setup import setup_logging
from meta_data_factory.pipeline_full import run_full_pipeline
from meta_data_factory.sources.macro.fred import (
    DEFAULT_FRED_SERIES,
    REVISION_SENSITIVE_SERIES,
    MacroFredError,
    fetch_many_fred_series,
    fetch_many_alfred_series,
    write_fred_bronze,
    write_alfred_bronze,
)

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError
from meta_data_factory.normalization.defillama_silver import DefiLlamaSilverIntegrator, DefiLlamaSilverError
from meta_data_factory.normalization.yfinance_silver import YFinanceSilverIntegrator, YFinanceSilverError
from meta_data_factory.normalization.dune_silver import DuneSilverIntegrator, DuneSilverError
from meta_data_factory.normalization.deribit_silver_merge import DeribitSilverContextIntegrator, DeribitSilverMergeError
from meta_data_factory.normalization.global_export import export_global_gold, export_clean_multisource_gold, GlobalExportError
from meta_data_factory.governance.feature_registry import audit_feature_registry, write_governance_snapshot, FeatureRegistryPolicyError
from meta_data_factory.sources.binance.fetcher import DATASET_PATHS, BinanceVisionDownloader, build_items, parse_date
from meta_data_factory.sources.binance.cm_snapshot_multicontract import SNAPSHOT_DATASETS, run_cm_snapshot_multicontract
from meta_data_factory.sources.defillama import (
    DEFILLAMA_DATASETS,
    DefiLlamaError,
    run_defillama_e2e,
    fetch_many_defillama_datasets,
    write_defillama_bronze,
)

from meta_data_factory.sources.dune import (
    DUNE_CORE_METRICS,
    DUNE_COST_OPTIMIZED_DEFAULT_METRICS,
    DuneConfigError,
    DuneFetchError,
    DuneCostGuardError,
    build_dune_cost_plan,
    DuneBronzeError,
    fetch_many_dune_metrics,
    write_many_dune_bronze,
)
from meta_data_factory.sources.yfinance import (
    fetch_many_yfinance_tickers,
    raw_to_bronze_yfinance,
    run_yfinance_e2e,
    YFinanceBronzeError,
)
from meta_data_factory.sources.deribit import (
    DERIBIT_DATASETS,
    DeribitError,
    fetch_deribit_dataset,
    run_deribit_e2e,
    write_deribit_bronze,
    build_deribit_silver_context,
    DeribitOptionsHistoryError,
    audit_collection_completeness,
    build_deribit_options_hourly_features,
    build_deribit_options_history_simple_silver,
    fetch_deribit_options_history_trades,
    merge_deribit_options_features,
    merge_deribit_options_history_simple_silver,
    write_deribit_options_history_bronze,
)

from meta_data_factory.sources.binance.pipeline import (
    BinancePipelineError,
    RawToBronzeBatchExecution,
    build_batch_items_from_raw_root,
    normalize_and_validate_batch_item,
    process_many_raw_zips_to_bronze,
    process_raw_zip_to_bronze,
)


BATCH_EXIT_CODE_PARTIAL = 2



# Sprint67 Production Causal Hardening
PROD_SAFE_COMMANDS = {
    "silver-merge",
    "binance-e2e",
    "binance-macro-e2e",
    "binance-macro-defillama-e2e",
    "binance-macro-defillama-yfinance-e2e",
    "binance-macro-defillama-yfinance-dune-e2e",
    "binance-macro-defillama-yfinance-dune-deribit-e2e",
    "institutional-full-e2e",
}


def _add_prod_safe_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--research-safe",
        "--prod-safe",
        dest="research_safe",
        action="store_true",
        default=True,
        help="Sprint67: mode causal/research-safe actif par défaut (strict feature availability, no forward debug).",
    )
    parser.add_argument(
        "--legacy-unsafe-mode",
        dest="research_safe",
        action="store_false",
        help="Désactive explicitement les garde-fous Sprint67. À réserver au debug/reprise legacy, jamais ML/backtest.",
    )


def _add_strict_feature_args(parser: argparse.ArgumentParser, *, help_text: str) -> None:
    parser.add_argument("--strict-feature-availability", dest="strict_feature_availability", action="store_true", default=True, help=help_text + " Actif par défaut depuis Sprint67.")
    parser.add_argument("--legacy-non-strict-feature-availability", dest="strict_feature_availability", action="store_false", help="Legacy/debug: utilise le bar open time. Non recommandé pour ML/backtest.")


def _apply_sprint67_causal_guards(args: argparse.Namespace) -> tuple[bool, str | None]:
    command = getattr(args, "command", None)
    if command in PROD_SAFE_COMMANDS:
        if bool(getattr(args, "research_safe", True)):
            if hasattr(args, "strict_feature_availability"):
                args.strict_feature_availability = True
            if hasattr(args, "bar_publication_lag") and getattr(args, "bar_publication_lag", None) in (None, ""):
                args.bar_publication_lag = "0s"
            if hasattr(args, "fail_on_qa_error"):
                args.fail_on_qa_error = True
        if bool(getattr(args, "allow_forward_debug", False)) and not bool(getattr(args, "debug_allow_non_pit", False)):
            return False, "Sprint67 bloque --allow-forward-debug hors --debug-allow-non-pit: merge forward Deribit non PIT-safe interdit en prod/research-safe."
    return True, None

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="meta-data-factory", description="CLI V1 - Meta Data Factory")
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_fetch = subparsers.add_parser("binance-fetch", help="Télécharge des fichiers bruts Binance Vision")
    p_fetch.add_argument("--dataset", required=True, choices=sorted(DATASET_PATHS.keys()))
    p_fetch.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_fetch.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_fetch.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_fetch.add_argument("--granularity", default="daily", choices=["daily", "monthly"])
    p_fetch.add_argument("--interval", default=None, help="Ex: 1h pour klines-like")
    p_fetch.add_argument("--raw-root", default="data/raw/binance")
    p_fetch.add_argument("--timeout", type=float, default=30.0)
    p_fetch.add_argument("--max-retries", type=int, default=3)
    p_fetch.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_fetch.add_argument("--overwrite", action="store_true")
    p_fetch.add_argument("--workers", type=int, default=1, help="Nombre de téléchargements parallèles (défaut: 1)")

    p_single = subparsers.add_parser("binance-raw-to-bronze", help="Traite un ZIP Binance Vision raw vers bronze")
    p_single.add_argument("--zip-path", required=True, help="Chemin vers le ZIP raw")
    p_single.add_argument("--dataset", required=True)
    p_single.add_argument("--symbol", required=True)
    p_single.add_argument("--date-token", required=True)
    p_single.add_argument("--interval", default=None)
    p_single.add_argument("--bronze-root", default="data/bronze/binance")
    p_single.add_argument("--overwrite", action="store_true")
    p_single_qa = p_single.add_mutually_exclusive_group()
    p_single_qa.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true", help="Échoue si la QA raw échoue (par défaut).")
    p_single_qa.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false", help="Autorise la poursuite même si la QA raw échoue.")
    p_single.set_defaults(fail_on_qa_error=True)
    p_single.add_argument("--min-rows", type=int, default=1)
    p_single.add_argument("--null-threshold-critical", type=float, default=0.05)
    p_single.add_argument("--null-threshold-warning", type=float, default=0.01)
    p_single.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_single.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_single.add_argument("--bronze-compute-file-hash", action="store_true")
    p_single.add_argument("--bookticker-streaming", action="store_true", help="Sprint47: agrège bookTicker en streaming par chunks")
    p_single.add_argument("--bookticker-chunk-rows", type=int, default=500000)
    p_single.add_argument("--bookticker-fast", action="store_true", help="Sprint48: agrégateur bookTicker fast vectorisé")
    p_single.add_argument("--bookticker-no-std", action="store_true", help="Sprint48: désactive les std bookTicker coûteux en mode fast")
    p_single.add_argument("--bookticker-bar-interval", default=None, help="Intervalle de sortie des barres bookTicker streaming, ex: 1h")

    p_batch = subparsers.add_parser("binance-batch-raw-to-bronze", help="Traite plusieurs ZIP Binance Vision raw vers bronze à partir d'un JSON")
    p_batch.add_argument("--items-json", required=True)
    p_batch.add_argument("--bronze-root", default="data/bronze/binance")
    p_batch.add_argument("--overwrite", action="store_true")
    p_batch_qa = p_batch.add_mutually_exclusive_group()
    p_batch_qa.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true", help="Échoue si une QA raw échoue (par défaut).")
    p_batch_qa.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false", help="Autorise la poursuite même si une QA raw échoue.")
    p_batch.set_defaults(fail_on_qa_error=True)
    p_batch.add_argument("--min-rows", type=int, default=1)
    p_batch.add_argument("--null-threshold-critical", type=float, default=0.05)
    p_batch.add_argument("--null-threshold-warning", type=float, default=0.01)
    p_batch.add_argument("--workers", type=int, default=1, help="Nombre de ZIP raw traités en parallèle (défaut: 1)")
    p_batch.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_batch.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_batch.add_argument("--bronze-compute-file-hash", action="store_true")
    p_batch.add_argument("--bookticker-streaming", action="store_true", help="Sprint47: agrège bookTicker en streaming par chunks")
    p_batch.add_argument("--bookticker-chunk-rows", type=int, default=500000)
    p_batch.add_argument("--bookticker-fast", action="store_true", help="Sprint48: agrégateur bookTicker fast vectorisé")
    p_batch.add_argument("--bookticker-no-std", action="store_true", help="Sprint48: désactive les std bookTicker coûteux en mode fast")

    p_auto = subparsers.add_parser("binance-auto-raw-to-bronze", help="Scanne un raw_root, infère les items et écrit le bronze sans items.json")
    p_auto.add_argument("--raw-root", default="data/raw/binance")
    p_auto.add_argument("--bronze-root", default="data/bronze/binance")
    p_auto.add_argument("--dataset", choices=sorted(DATASET_PATHS.keys()))
    p_auto.add_argument("--symbol", default=None, help="Ex: BTCUSDT")
    p_auto.add_argument("--interval", default=None, help="Ex: 1h")
    p_auto.add_argument("--overwrite", action="store_true")
    p_auto_qa = p_auto.add_mutually_exclusive_group()
    p_auto_qa.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true", help="Échoue si une QA raw échoue (par défaut).")
    p_auto_qa.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false", help="Autorise la poursuite même si une QA raw échoue.")
    p_auto.set_defaults(fail_on_qa_error=True)
    p_auto.add_argument("--min-rows", type=int, default=1)
    p_auto.add_argument("--null-threshold-critical", type=float, default=0.05)
    p_auto.add_argument("--null-threshold-warning", type=float, default=0.01)
    p_auto.add_argument("--workers", type=int, default=1, help="Nombre de ZIP raw traités en parallèle (défaut: 1)")
    p_auto.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_auto.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_auto.add_argument("--bronze-compute-file-hash", action="store_true")
    p_auto.add_argument("--bookticker-streaming", action="store_true", help="Sprint47: agrège bookTicker en streaming par chunks")
    p_auto.add_argument("--bookticker-chunk-rows", type=int, default=500000)
    p_auto.add_argument("--bookticker-fast", action="store_true", help="Sprint48: agrégateur bookTicker fast vectorisé")
    p_auto.add_argument("--bookticker-no-std", action="store_true", help="Sprint48: désactive les std bookTicker coûteux en mode fast")

    p_silver = subparsers.add_parser("silver-merge", help="Fusionne les datasets bronze en un fichier silver unique")
    p_silver.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_silver.add_argument("--interval", required=True, help="Ex: 1h")
    p_silver.add_argument("--date-token", required=True, help="Ex: 2025-01 ou 2026-04-11")
    p_silver.add_argument("--datasets", nargs="+", default=None, help="Gating strict Silver: ne charge que ces datasets Bronze explicites; ex: klines metrics fundingRate aggTrades")
    p_silver.add_argument("--bronze-root", default="data/bronze/binance")
    p_silver.add_argument("--silver-root", default="data/silver/binance")
    p_silver.add_argument("--overwrite", action="store_true")
    p_silver.add_argument("--metrics-tolerance", default="6h")
    p_silver.add_argument("--funding-tolerance", default="12h")
    p_silver_qa = p_silver.add_mutually_exclusive_group()
    p_silver_qa.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true", help="Échoue si la QA silver échoue (par défaut).")
    p_silver_qa.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false", help="Autorise l'écriture silver même si la QA échoue.")
    p_silver.set_defaults(fail_on_qa_error=True)
    p_silver.add_argument("--qa-min-rows", type=int, default=10)
    p_silver.add_argument("--qa-base-null-threshold-error", type=float, default=0.01)
    p_silver.add_argument("--qa-derived-null-threshold-warning", type=float, default=0.25)
    p_silver.add_argument("--qa-metrics-coverage-warning", type=float, default=0.50)
    p_silver.add_argument("--qa-funding-coverage-warning", type=float, default=0.20)
    p_silver.add_argument("--qa-policy", default=None, help="Politique QA centralisée")
    p_silver.add_argument("--pit-as-of-time", default=None, help="Timestamp UTC ISO pour figer la vue PIT")
    p_silver.add_argument("--metrics-publication-lag", default="0s")
    p_silver.add_argument("--funding-publication-lag", default="0s")
    _add_strict_feature_args(p_silver, help_text="Mode anti-lookahead strict: les features de bar sont disponibles seulement à close_time + lag; timestamp devient le decision_timestamp.")
    _add_prod_safe_args(p_silver)
    p_silver.add_argument("--bar-publication-lag", default="0s", help="Lag ajouté à close_time pour la disponibilité des features OHLCV/agg/bookticker en mode strict.")
    p_silver.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_silver.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_silver.add_argument("--snapshot-asset-root", default=None, help="Asset root COIN-M pour joindre les snapshots liquidation, ex: ETHUSD")
    p_silver.add_argument("--macro-series", nargs="+", default=None, help="Séries FRED à joindre en silver, ex: FEDFUNDS DGS10 CPIAUCSL UNRATE")
    p_silver.add_argument("--macro-tolerance", default="370D", help="Tolérance backward pour macro, ex: 370D")
    p_silver.add_argument("--macro-dataset", default="auto", choices=["auto", "macroALFRED", "macroFRED"], help="auto préfère macroALFRED puis fallback macroFRED")
    p_silver.add_argument("--macro-publication-lag", default="1D", help="Lag causal ajouté aux dates realtime_start macro, ex: 1D conservateur ou 0s pour debug")

    p_init = subparsers.add_parser("init-config", help="Crée un config.yaml à partir du modèle fourni")
    p_init.add_argument("--output", default="config.yaml", help="Chemin du fichier config à créer")
    p_init.add_argument("--force", action="store_true", help="Écrase le fichier de destination s'il existe")

    p_full = subparsers.add_parser("full-pipeline", help="Exécute fetch + bronze + silver à partir d'un fichier de configuration")
    p_full.add_argument("--config", default="config.yaml", help="Chemin vers config.yaml ou config.json (défaut: config.yaml)")
    p_full.add_argument("--init-config", action="store_true", help="Crée le fichier config s'il manque puis l'utilise")

    p_e2e = subparsers.add_parser("binance-e2e", help="Exécute toute la chaîne Binance Vision en une seule commande")
    p_e2e.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_e2e.add_argument("--interval", required=True, help="Ex: 1h")
    p_e2e.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_e2e.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_e2e.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate", "aggTrades", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines", "bookTicker", "spotKlines"], help="Datasets à télécharger/fusionner. Supporte aussi les flux snapshot COIN-M spécialisés: PERPliquidationSnapshot et liquidationSnapshot (utiliser --snapshot-asset-root, ex: ETHUSD).")
    p_e2e.add_argument("--raw-root", default="data_raw")
    p_e2e.add_argument("--bronze-root", default="data_bronze")
    p_e2e.add_argument("--silver-root", default="data_silver")
    p_e2e.add_argument("--logs-root", default="logs")
    p_e2e.add_argument("--overwrite", action="store_true")
    p_e2e.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true", help="Échoue si une QA raw/silver échoue (par défaut).")
    p_e2e.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false", help="Autorise la poursuite malgré des QA en warning/échec dégradé.")
    p_e2e.set_defaults(fail_on_qa_error=True)
    p_e2e.add_argument("--timeout", type=float, default=30.0)
    p_e2e.add_argument("--max-retries", type=int, default=3)
    p_e2e.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_e2e.add_argument("--fetch-workers", type=int, default=1, help="Nombre de téléchargements parallèles pour l'étape fetch")
    p_e2e.add_argument("--bronze-workers", type=int, default=1, help="Nombre de ZIP raw traités en parallèle pour l'étape bronze")
    p_e2e.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_e2e.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_e2e.add_argument("--bronze-compute-file-hash", action="store_true")
    p_e2e.add_argument("--bookticker-streaming", action="store_true", help="Sprint47: agrège bookTicker en streaming par chunks pendant le bronze")
    p_e2e.add_argument("--bookticker-direct-bronze", action="store_true", help="Sprint50: alias explicite du chemin direct ZIP->barres Bronze sans DataFrame CSV complet")
    p_e2e.add_argument("--bookticker-chunk-rows", type=int, default=500000, help="Sprint47: taille des chunks CSV bookTicker")
    p_e2e.add_argument("--bookticker-fast", action="store_true", help="Sprint48: active le fast aggregator bookTicker vectorisé")
    p_e2e.add_argument("--bookticker-no-std", action="store_true", help="Sprint48: désactive les std coûteux bookTicker en fast mode")
    p_e2e.add_argument("--bookticker-engine", choices=["auto", "pandas", "polars"], default="auto", help="Sprint49: moteur du reducer bookTicker fast. auto privilégie pandas vectorisé sur Windows; polars reste forcable.")
    p_e2e.add_argument("--reuse-raw", action="store_true", help="Sprint49: réutilise les ZIP RAW existants pendant fetch même si --overwrite est utilisé pour régénérer bronze/silver")
    p_e2e.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast", help="Sprint50: fast=cache/skip, verified=ZIP+SHA validés et cache mis à jour")
    p_e2e.add_argument("--reuse-bronze", action="store_true", help="Sprint50: saute Raw->Bronze si parquet+manifest bronze complets et cohérents existent")
    p_e2e.add_argument("--reuse-silver", action="store_true", help="Sprint50: saute le merge mensuel si parquet+manifest silver complets et cohérents existent")
    p_e2e.add_argument("--retention-mode", choices=["keep_all", "keep_raw_and_silver", "keep_silver_only"], default="keep_all", help="Politique de rétention post-run appliquée uniquement en cas de succès complet: keep_all conserve RAW+BRONZE+SILVER, keep_raw_and_silver supprime BRONZE, keep_silver_only conserve seulement SILVER.")
    p_e2e.add_argument("--max-memory-percent", type=float, default=88.0, help="Sprint45: arrêt propre si la mémoire système utilisée dépasse ce seuil avant un mois silver lourd. Mettre 0 pour désactiver.")
    p_e2e.add_argument("--single-silver-output", action="store_true", help="Écrit un fichier silver fusionné sur toute la période demandée")
    p_e2e.add_argument("--min-rows", type=int, default=1)
    p_e2e.add_argument("--null-threshold-critical", type=float, default=0.05)
    p_e2e.add_argument("--null-threshold-warning", type=float, default=0.01)
    p_e2e.add_argument("--metrics-tolerance", default="6h")
    p_e2e.add_argument("--funding-tolerance", default="12h")
    p_e2e.add_argument("--qa-min-rows", type=int, default=10)
    p_e2e.add_argument("--qa-base-null-threshold-error", type=float, default=0.01)
    p_e2e.add_argument("--qa-derived-null-threshold-warning", type=float, default=0.25)
    p_e2e.add_argument("--qa-metrics-coverage-warning", type=float, default=0.50)
    p_e2e.add_argument("--qa-funding-coverage-warning", type=float, default=0.20)
    p_e2e.add_argument("--qa-policy", default="degraded_allowed")
    p_e2e.add_argument("--pit-as-of-time", default=None)
    p_e2e.add_argument("--metrics-publication-lag", default="0s")
    p_e2e.add_argument("--funding-publication-lag", default="0s")
    _add_strict_feature_args(p_e2e, help_text="Mode anti-lookahead strict: OHLCV/agg/bookticker utilisables seulement après close_time + lag.")
    _add_prod_safe_args(p_e2e)
    p_e2e.add_argument("--bar-publication-lag", default="0s")
    p_e2e.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_e2e.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_e2e.add_argument("--snapshot-asset-root", default=None, help="Asset root COIN-M pour joindre les snapshots liquidation dans silver, ex: ETHUSD")
    p_auto_full = subparsers.add_parser("binance-macro-e2e", help="Pipeline auto complet: macro ALFRED/FRED + Binance fetch + bronze + silver PIT-safe")
    p_auto_full.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_auto_full.add_argument("--interval", required=True, help="Ex: 1h")
    p_auto_full.add_argument("--start", required=True, help="Début crypto YYYY-MM-DD inclus ([start, end))")
    p_auto_full.add_argument("--end", required=True, help="Fin crypto YYYY-MM-DD exclue ([start, end))")
    p_auto_full.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate", "aggTrades"], help="Datasets Binance à télécharger/fusionner")
    p_auto_full.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "FEDFUNDS"], help="Séries macro à télécharger et joindre")
    p_auto_full.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="ALFRED", help="ALFRED, FRED, ou AUTO: route ALFRED pour séries révisées et FRED pour séries daily/marché")
    p_auto_full.add_argument("--macro-alfred-series", nargs="+", default=None, help="Override explicite des séries routées vers ALFRED en mode AUTO")
    p_auto_full.add_argument("--macro-fred-series", nargs="+", default=None, help="Override explicite des séries routées vers FRED en mode AUTO")
    p_auto_full.add_argument("--allow-fred-revised-proxy", action="store_true", help="Autorise explicitement FRED current/revised pour des séries révisables. Désactivé par défaut car non PIT strict.")
    p_auto_full.add_argument("--macro-start", default=None, help="Début observation macro YYYY-MM-DD; défaut=start-400 jours pour disposer d'un contexte au début")
    p_auto_full.add_argument("--macro-end", default=None, help="Fin observation macro YYYY-MM-DD; défaut=end")
    p_auto_full.add_argument("--macro-realtime-start", default="1776-07-04")
    p_auto_full.add_argument("--macro-realtime-end", default="9999-12-31")
    p_auto_full.add_argument("--macro-output-type", default="2", choices=["2", "3", "4"], help="ALFRED: 2=all vintages, 3=new/revised only, 4=initial release only")
    p_auto_full.add_argument("--macro-publication-lag", default="1D", help="Lag causal ajouté aux dates macro, ex: 1D")
    p_auto_full.add_argument("--macro-tolerance", default="370D")
    p_auto_full.add_argument("--raw-root", default="data_raw")
    p_auto_full.add_argument("--bronze-root", default="data_bronze")
    p_auto_full.add_argument("--silver-root", default="data_silver")
    p_auto_full.add_argument("--logs-root", default="logs")
    p_auto_full.add_argument("--api-key", default=None, help="DÉCONSEILLÉ: clé inline; préférer .env/FRED_API_KEY")
    p_auto_full.add_argument("--timeout", type=float, default=30.0)
    p_auto_full.add_argument("--max-retries", type=int, default=3)
    p_auto_full.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_auto_full.add_argument("--fetch-workers", type=int, default=1)
    p_auto_full.add_argument("--bronze-workers", type=int, default=1)
    p_auto_full.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_auto_full.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_auto_full.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_auto_full.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_auto_full.add_argument("--bookticker-streaming", action="store_true", help="Sprint47: agrège bookTicker en streaming par chunks pendant le bronze")
    p_auto_full.add_argument("--bookticker-chunk-rows", type=int, default=500000)
    p_auto_full.add_argument("--bookticker-fast", action="store_true", help="Sprint48: active le fast aggregator bookTicker vectorisé")
    p_auto_full.add_argument("--bookticker-no-std", action="store_true", help="Sprint48: désactive les std coûteux bookTicker en fast mode")
    p_auto_full.add_argument("--overwrite", action="store_true")
    p_auto_full.add_argument("--reuse-raw", action="store_true", help="Réutilise RAW Binance existants même avec --overwrite")
    p_auto_full.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_auto_full.add_argument("--reuse-bronze", action="store_true", help="Réutilise Bronze Binance existant si manifest valide")
    p_auto_full.add_argument("--reuse-silver", action="store_true", help="Réutilise Silver Binance existante si fingerprint valide")
    p_auto_full.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_auto_full.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_auto_full.set_defaults(fail_on_qa_error=True)
    p_auto_full.add_argument("--qa-policy", default="degraded_allowed")
    p_auto_full.add_argument("--single-silver-output", action="store_true")
    p_auto_full.add_argument("--retention-mode", choices=["keep_all", "keep_raw_and_silver", "keep_silver_only"], default="keep_all")
    p_auto_full.add_argument("--max-memory-percent", type=float, default=88.0, help="Sprint45: arrêt propre si la mémoire système utilisée dépasse ce seuil avant un mois silver lourd. Mettre 0 pour désactiver.")
    p_auto_full.add_argument("--snapshot-asset-root", default=None)
    _add_strict_feature_args(p_auto_full, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_auto_full)
    p_auto_full.add_argument("--bar-publication-lag", default="0s")
    p_multi = subparsers.add_parser("binance-macro-defillama-e2e", help="Sprint55: orchestration unique Binance + Macro + DefiLlama + Silver enrichie")
    # Reprend volontairement les principaux paramètres de binance-macro-e2e.
    p_multi.add_argument("--symbol", required=True)
    p_multi.add_argument("--interval", required=True)
    p_multi.add_argument("--start", required=True)
    p_multi.add_argument("--end", required=True)
    p_multi.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate"], help="Datasets Binance")
    p_multi.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "DGS10"])
    p_multi.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="AUTO")
    p_multi.add_argument("--macro-alfred-series", nargs="+", default=None)
    p_multi.add_argument("--macro-fred-series", nargs="+", default=None)
    p_multi.add_argument("--allow-fred-revised-proxy", action="store_true")
    p_multi.add_argument("--macro-start", default=None)
    p_multi.add_argument("--macro-end", default=None)
    p_multi.add_argument("--macro-realtime-start", default="1776-07-04")
    p_multi.add_argument("--macro-realtime-end", default="9999-12-31")
    p_multi.add_argument("--macro-output-type", default="2", choices=["2", "3", "4"])
    p_multi.add_argument("--macro-publication-lag", default="1D")
    p_multi.add_argument("--macro-tolerance", default="370D")
    p_multi.add_argument("--defillama-datasets", nargs="+", default=["stablecoins", "chain_tvl"], choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_multi.add_argument("--feature-mode", choices=["core", "full"], default="core")
    p_multi.add_argument("--defillama-workers", type=int, default=1)
    p_multi.add_argument("--defillama-publication-lag", default="1D")
    p_multi.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_multi.add_argument("--raw-root", default="data_raw")
    p_multi.add_argument("--bronze-root", default="data_bronze")
    p_multi.add_argument("--silver-root", default="data_silver")
    p_multi.add_argument("--output-root", default="data_silver_defillama")
    p_multi.add_argument("--logs-root", default="logs")
    p_multi.add_argument("--api-key", default=None)
    p_multi.add_argument("--timeout", type=float, default=30.0)
    p_multi.add_argument("--max-retries", type=int, default=3)
    p_multi.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_multi.add_argument("--fetch-workers", type=int, default=1)
    p_multi.add_argument("--bronze-workers", type=int, default=1)
    p_multi.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_multi.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_multi.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_multi.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_multi.add_argument("--overwrite", action="store_true")
    p_multi.add_argument("--reuse-raw", action="store_true")
    p_multi.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_multi.add_argument("--reuse-bronze", action="store_true")
    p_multi.add_argument("--reuse-silver", action="store_true")
    p_multi.add_argument("--fail-on-paid-api-required", action="store_true")
    p_multi.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_multi.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_multi.set_defaults(fail_on_qa_error=True)
    p_multi.add_argument("--qa-policy", default="degraded_allowed")
    p_multi.add_argument("--single-silver-output", action="store_true")
    p_multi.add_argument("--retention-mode", choices=["keep_all", "keep_raw_and_silver", "keep_silver_only"], default="keep_all")
    p_multi.add_argument("--max-memory-percent", type=float, default=88.0)
    p_multi.add_argument("--snapshot-asset-root", default=None)
    _add_strict_feature_args(p_multi, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_multi)
    p_multi.add_argument("--bar-publication-lag", default="0s")

    p_all = subparsers.add_parser("binance-macro-defillama-yfinance-e2e", help="Sprint56.5: orchestration unique Binance + Macro + DefiLlama + YFinance, sortie Silver finale alignée")
    p_all.add_argument("--symbol", required=True)
    p_all.add_argument("--interval", required=True)
    p_all.add_argument("--start", required=True)
    p_all.add_argument("--end", required=True)
    p_all.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate"], help="Datasets Binance")
    p_all.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "DGS10"])
    p_all.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="AUTO")
    p_all.add_argument("--macro-alfred-series", nargs="+", default=None)
    p_all.add_argument("--macro-fred-series", nargs="+", default=None)
    p_all.add_argument("--allow-fred-revised-proxy", action="store_true")
    p_all.add_argument("--macro-start", default=None)
    p_all.add_argument("--macro-end", default=None)
    p_all.add_argument("--macro-realtime-start", default="1776-07-04")
    p_all.add_argument("--macro-realtime-end", default="9999-12-31")
    p_all.add_argument("--macro-output-type", default="2", choices=["2", "3", "4"])
    p_all.add_argument("--macro-publication-lag", default="1D")
    p_all.add_argument("--macro-tolerance", default="370D")
    p_all.add_argument("--defillama-datasets", nargs="+", default=["stablecoins", "chain_tvl"], choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_all.add_argument("--feature-mode", choices=["core", "full"], default="core")
    p_all.add_argument("--defillama-workers", type=int, default=1)
    p_all.add_argument("--defillama-publication-lag", default="1D")
    p_all.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_all.add_argument("--defillama-output-root", default="data_silver_defillama", help="Silver intermédiaire Binance+Macro+DefiLlama")
    p_all.add_argument("--yfinance-tickers", nargs="+", default=["^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT", "GC=F", "CL=F", "^FCHI", "^GDAXI", "^N225"], help="Tickers Yahoo Finance à joindre")
    p_all.add_argument("--yfinance-interval", default="1d")
    p_all.add_argument("--yfinance-workers", type=int, default=1)
    p_all.add_argument("--yfinance-publication-lag", default="0s")
    p_all.add_argument("--yfinance-tolerance", default="370D")
    p_all.add_argument("--yfinance-auto-adjust", action="store_true")
    p_all.add_argument("--yfinance-actions", action="store_true")
    p_all.add_argument("--raw-root", default="data_raw")
    p_all.add_argument("--bronze-root", default="data_bronze")
    p_all.add_argument("--silver-root", default="data_silver", help="Silver Binance+Macro de base")
    p_all.add_argument("--output-root", default="data_silver_all", help="Silver finale enrichie DefiLlama + YFinance")
    p_all.add_argument("--gold-root", default="data_gold", help="Export global consolidé prêt recherche/backtest")
    p_all.add_argument("--skip-gold-export", action="store_true", help="Désactive l'export global Gold; le Silver mensuel reste écrit")
    p_all.add_argument("--logs-root", default="logs")
    p_all.add_argument("--api-key", default=None)
    p_all.add_argument("--timeout", type=float, default=30.0)
    p_all.add_argument("--max-retries", type=int, default=3)
    p_all.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_all.add_argument("--fetch-workers", type=int, default=1)
    p_all.add_argument("--bronze-workers", type=int, default=1)
    p_all.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_all.add_argument("--overwrite", action="store_true")
    p_all.add_argument("--reuse-raw", action="store_true")
    p_all.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_all.add_argument("--reuse-bronze", action="store_true")
    p_all.add_argument("--reuse-silver", action="store_true")
    p_all.add_argument("--fail-on-paid-api-required", action="store_true")
    p_all.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_all.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_all.set_defaults(fail_on_qa_error=True)
    p_all.add_argument("--qa-policy", default="degraded_allowed")
    p_all.add_argument("--single-silver-output", action="store_true")
    p_all.add_argument("--retention-mode", choices=["keep_all", "keep_raw_and_silver", "keep_silver_only"], default="keep_all")
    p_all.add_argument("--max-memory-percent", type=float, default=88.0)
    p_all.add_argument("--snapshot-asset-root", default=None)
    _add_strict_feature_args(p_all, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_all)
    p_all.add_argument("--bar-publication-lag", default="0s")

    p_all_dune = subparsers.add_parser(
        "binance-macro-defillama-yfinance-dune-e2e",
        help="Sprint62: orchestration unique Binance + Macro + DefiLlama + YFinance + Dune, sortie Silver finale alignée",
    )
    p_all_dune.add_argument("--symbol", required=True)
    p_all_dune.add_argument("--interval", required=True)
    p_all_dune.add_argument("--start", required=True)
    p_all_dune.add_argument("--end", required=True)
    p_all_dune.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate"])
    p_all_dune.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "DGS10"])
    p_all_dune.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="AUTO")
    p_all_dune.add_argument("--macro-publication-lag", default="1D")
    p_all_dune.add_argument("--macro-tolerance", default="370D")
    p_all_dune.add_argument("--defillama-datasets", nargs="+", default=["stablecoins", "chain_tvl"], choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_all_dune.add_argument("--feature-mode", choices=["core", "full"], default="core")
    p_all_dune.add_argument("--defillama-workers", type=int, default=1)
    p_all_dune.add_argument("--defillama-publication-lag", default="1D")
    p_all_dune.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_all_dune.add_argument("--defillama-output-root", default="data_silver_defillama")
    p_all_dune.add_argument("--yfinance-tickers", nargs="+", default=["^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT", "GC=F", "CL=F", "^FCHI", "^GDAXI", "^N225"])
    p_all_dune.add_argument("--yfinance-interval", default="1d")
    p_all_dune.add_argument("--yfinance-workers", type=int, default=1)
    p_all_dune.add_argument("--yfinance-publication-lag", default="0s")
    p_all_dune.add_argument("--yfinance-tolerance", default="370D")
    p_all_dune.add_argument("--yfinance-auto-adjust", action="store_true")
    p_all_dune.add_argument("--yfinance-actions", action="store_true")
    p_all_dune.add_argument("--raw-root", default="data_raw")
    p_all_dune.add_argument("--bronze-root", default="data_bronze")
    p_all_dune.add_argument("--silver-root", default="data_silver")
    p_all_dune.add_argument("--yfinance-output-root", default="data_silver_all", help="Silver intermédiaire Binance+Macro+DefiLlama+YFinance")
    p_all_dune.add_argument("--output-root", default="data_silver_all_final", help="Silver finale enrichie Dune")
    p_all_dune.add_argument("--gold-root", default="data_gold")
    p_all_dune.add_argument("--skip-gold-export", action="store_true")
    p_all_dune.add_argument("--api-key", default=None)
    p_all_dune.add_argument("--timeout", type=float, default=30.0)
    p_all_dune.add_argument("--fetch-workers", type=int, default=1)
    p_all_dune.add_argument("--bronze-workers", type=int, default=1)
    p_all_dune.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_dune.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_dune.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_dune.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_all_dune.add_argument("--overwrite", action="store_true")
    p_all_dune.add_argument("--reuse-raw", action="store_true")
    p_all_dune.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_all_dune.add_argument("--reuse-bronze", action="store_true")
    p_all_dune.add_argument("--reuse-silver", action="store_true")
    _add_strict_feature_args(p_all_dune, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_all_dune)
    p_all_dune.add_argument("--bar-publication-lag", default="0s")
    p_all_dune.add_argument("--dune-metrics", nargs="+", default=DUNE_COST_OPTIMIZED_DEFAULT_METRICS)
    p_all_dune.add_argument("--dune-config-path", default="config/dune/dune_metrics.yml")
    p_all_dune.add_argument("--dune-granularity", default="1d", choices=["1h", "hour", "1d", "day"])
    p_all_dune.add_argument("--dune-mode", choices=["sql-direct", "query-id"], default="sql-direct")
    p_all_dune.add_argument("--dune-api-key", default=None)
    p_all_dune.add_argument("--dune-result-limit", type=int, default=10000)
    p_all_dune.add_argument("--dune-max-rows", type=int, default=None)
    p_all_dune.add_argument("--dune-poll-interval", type=float, default=5.0)
    p_all_dune.add_argument("--dune-max-wait-sec", type=float, default=1800.0)
    p_all_dune.add_argument("--dune-tolerance", default="7D")
    p_all_dune.add_argument("--dune-publication-lag", default=None)
    p_all_dune.add_argument("--dune-availability-mode", choices=["reconstructed_hourly", "bronze_strict"], default="reconstructed_hourly")
    p_all_dune.add_argument("--dry-run-cost-plan", action="store_true")
    p_all_dune.add_argument("--max-dune-queries-per-run", type=int, default=1)
    p_all_dune.add_argument("--max-dune-days-per-run", type=int, default=31)
    p_all_dune.add_argument("--force-dune-execute", action="store_true")

    p_all_deribit = subparsers.add_parser(
        "binance-macro-defillama-yfinance-dune-deribit-e2e",
        help="Sprint66: orchestration unique Binance + Macro + DefiLlama + YFinance + Dune + Deribit Context PIT-safe",
    )
    p_all_deribit.add_argument("--symbol", required=True)
    p_all_deribit.add_argument("--interval", required=True)
    p_all_deribit.add_argument("--start", required=True)
    p_all_deribit.add_argument("--end", required=True)
    p_all_deribit.add_argument("--datasets", nargs="+", default=["klines", "metrics", "fundingRate"])
    p_all_deribit.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "DGS10"])
    p_all_deribit.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="AUTO")
    p_all_deribit.add_argument("--macro-publication-lag", default="1D")
    p_all_deribit.add_argument("--macro-tolerance", default="370D")
    p_all_deribit.add_argument("--defillama-datasets", nargs="+", default=["stablecoins", "chain_tvl"], choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_all_deribit.add_argument("--feature-mode", choices=["core", "full"], default="core")
    p_all_deribit.add_argument("--defillama-workers", type=int, default=1)
    p_all_deribit.add_argument("--defillama-publication-lag", default="1D")
    p_all_deribit.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_all_deribit.add_argument("--defillama-output-root", default="data_silver_defillama")
    p_all_deribit.add_argument("--yfinance-tickers", nargs="+", default=["^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT", "GC=F", "CL=F", "^FCHI", "^GDAXI", "^N225"])
    p_all_deribit.add_argument("--yfinance-interval", default="1d")
    p_all_deribit.add_argument("--yfinance-workers", type=int, default=1)
    p_all_deribit.add_argument("--yfinance-publication-lag", default="0s")
    p_all_deribit.add_argument("--yfinance-tolerance", default="370D")
    p_all_deribit.add_argument("--yfinance-auto-adjust", action="store_true")
    p_all_deribit.add_argument("--yfinance-actions", action="store_true")
    p_all_deribit.add_argument("--raw-root", default="data_raw")
    p_all_deribit.add_argument("--bronze-root", default="data_bronze")
    p_all_deribit.add_argument("--silver-root", default="data_silver")
    p_all_deribit.add_argument("--yfinance-output-root", default="data_silver_all")
    p_all_deribit.add_argument("--dune-output-root", default="data_silver_all_dune", help="Silver intermédiaire enrichie Dune, source du merge Deribit")
    p_all_deribit.add_argument("--output-root", default="data_silver_all_deribit", help="Silver finale enrichie Deribit")
    p_all_deribit.add_argument("--gold-root", default="data_gold")
    p_all_deribit.add_argument("--skip-gold-export", action="store_true")
    p_all_deribit.add_argument("--api-key", default=None)
    p_all_deribit.add_argument("--timeout", type=float, default=30.0)
    p_all_deribit.add_argument("--fetch-workers", type=int, default=1)
    p_all_deribit.add_argument("--bronze-workers", type=int, default=1)
    p_all_deribit.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_deribit.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_deribit.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_all_deribit.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    p_all_deribit.add_argument("--overwrite", action="store_true")
    p_all_deribit.add_argument("--reuse-raw", action="store_true")
    p_all_deribit.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_all_deribit.add_argument("--reuse-bronze", action="store_true")
    p_all_deribit.add_argument("--reuse-silver", action="store_true")
    _add_strict_feature_args(p_all_deribit, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_all_deribit)
    p_all_deribit.add_argument("--bar-publication-lag", default="0s")
    p_all_deribit.add_argument("--dune-metrics", nargs="+", default=DUNE_COST_OPTIMIZED_DEFAULT_METRICS)
    p_all_deribit.add_argument("--dune-config-path", default="config/dune/dune_metrics.yml")
    p_all_deribit.add_argument("--dune-granularity", default="1d", choices=["1h", "hour", "1d", "day"])
    p_all_deribit.add_argument("--dune-mode", choices=["sql-direct", "query-id"], default="sql-direct")
    p_all_deribit.add_argument("--dune-api-key", default=None)
    p_all_deribit.add_argument("--dune-result-limit", type=int, default=10000)
    p_all_deribit.add_argument("--dune-max-rows", type=int, default=None)
    p_all_deribit.add_argument("--dune-poll-interval", type=float, default=5.0)
    p_all_deribit.add_argument("--dune-max-wait-sec", type=float, default=1800.0)
    p_all_deribit.add_argument("--dune-tolerance", default="7D")
    p_all_deribit.add_argument("--dune-publication-lag", default=None)
    p_all_deribit.add_argument("--dune-availability-mode", choices=["reconstructed_hourly", "bronze_strict"], default="reconstructed_hourly")
    p_all_deribit.add_argument("--dry-run-cost-plan", action="store_true")
    p_all_deribit.add_argument("--max-dune-queries-per-run", type=int, default=1)
    p_all_deribit.add_argument("--max-dune-days-per-run", type=int, default=31)
    p_all_deribit.add_argument("--force-dune-execute", action="store_true")
    p_all_deribit.add_argument("--deribit-currency", default=None, help="BTC/ETH; défaut inféré depuis le symbole")
    p_all_deribit.add_argument("--deribit-datasets", nargs="+", default=["futures_snapshot", "options_snapshot"], choices=sorted(DERIBIT_DATASETS))
    p_all_deribit.add_argument("--deribit-max-instruments", type=int, default=50)
    p_all_deribit.add_argument("--deribit-depth", type=int, default=20)
    p_all_deribit.add_argument("--deribit-expired", action="store_true")
    p_all_deribit.add_argument("--deribit-sleep-sec", type=float, default=0.2)
    p_all_deribit.add_argument("--deribit-date-token", default=None)
    p_all_deribit.add_argument("--deribit-silver-root", default="data_silver_deribit")
    p_all_deribit.add_argument("--deribit-tolerance", default="7D")
    p_all_deribit.add_argument("--allow-forward-debug", action="store_true", help="DEBUG seulement: merge Deribit forward non PIT-safe pour tester la propagation")
    p_all_deribit.add_argument("--debug-allow-non-pit", action="store_true", help="Sprint67: confirmation explicite requise pour autoriser --allow-forward-debug hors prod-safe.")

    p_inst = subparsers.add_parser(
        "institutional-full-e2e",
        help="Sprint70M: orchestration institutionnelle complète Binance + Macro + DefiLlama + YFinance + Dune + Deribit historique options + Gold propre",
    )
    p_inst.add_argument("--symbol", required=True)
    p_inst.add_argument("--currency", default=None, help="Currency Deribit historique; défaut inféré depuis --symbol")
    p_inst.add_argument("--interval", required=True)
    p_inst.add_argument("--start", required=True)
    p_inst.add_argument("--end", required=True)
    p_inst.add_argument("--datasets", nargs="+", default=["klines", "aggTrades", "bookTicker", "fundingRate", "metrics", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"])
    p_inst.add_argument("--macro-series", nargs="+", default=["CPIAUCSL", "UNRATE", "FEDFUNDS", "DGS10"])
    p_inst.add_argument("--macro-source", choices=["ALFRED", "FRED", "AUTO"], default="AUTO")
    p_inst.add_argument("--macro-publication-lag", default="1D")
    p_inst.add_argument("--macro-tolerance", default="370D")
    p_inst.add_argument("--defillama-datasets", nargs="+", default=["stablecoins", "chain_tvl"], choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_inst.add_argument("--feature-mode", choices=["core", "full"], default="core")
    p_inst.add_argument("--defillama-workers", type=int, default=1)
    p_inst.add_argument("--defillama-publication-lag", default="1D")
    p_inst.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_inst.add_argument("--defillama-output-root", default="data_silver_defillama")
    p_inst.add_argument("--yfinance-tickers", nargs="+", default=["^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT", "GC=F", "CL=F", "^FCHI", "^GDAXI", "^N225"])
    p_inst.add_argument("--yfinance-interval", default="1d")
    p_inst.add_argument("--yfinance-workers", type=int, default=1)
    p_inst.add_argument("--yfinance-publication-lag", default="0s")
    p_inst.add_argument("--yfinance-tolerance", default="370D")
    p_inst.add_argument("--yfinance-auto-adjust", action="store_true")
    p_inst.add_argument("--yfinance-actions", action="store_true")
    p_inst.add_argument("--raw-root", default="data_raw")
    p_inst.add_argument("--bronze-root", default="data_bronze")
    p_inst.add_argument("--silver-root", default="data_silver")
    p_inst.add_argument("--yfinance-output-root", default="data_silver_all")
    p_inst.add_argument("--dune-output-root", default="data_silver_all_dune", help="Silver de base après Dune")
    p_inst.add_argument("--output-root", default="data_silver_all_deribit_options", help="Silver finale enrichie Deribit historique options simple")
    p_inst.add_argument("--gold-root", default="data_gold")
    p_inst.add_argument("--skip-gold-export", action="store_true")
    p_inst.add_argument("--api-key", default=None)
    p_inst.add_argument("--timeout", type=float, default=30.0)
    p_inst.add_argument("--fetch-workers", type=int, default=1)
    p_inst.add_argument("--bronze-workers", type=int, default=1)
    p_inst.add_argument("--parser-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_inst.add_argument("--parquet-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_inst.add_argument("--aggtrades-engine", choices=["auto", "pandas", "polars"], default="auto")
    p_inst.add_argument("--bronze-validation-mode", choices=["strict", "fast"], default="fast")
    # Sprint70M2: expose the hardened bookTicker controls used by the validated
    # Binance/Silver path. The institutional orchestrator forwards these flags
    # into the internal Binance/Macro/DefiLlama/YFinance/Dune stage.
    p_inst.add_argument("--bookticker-streaming", action="store_true", help="Sprint70M2: bookTicker Bronze streaming/direct aggregation for memory-safe E2E")
    p_inst.add_argument("--bookticker-direct-bronze", action="store_true", help="Sprint70M2: explicit alias for direct ZIP->Bronze bookTicker bars")
    p_inst.add_argument("--bookticker-chunk-rows", type=int, default=500000, help="Sprint70M2: chunk size for bookTicker streaming readers")
    p_inst.add_argument("--bookticker-fast", action="store_true", help="Sprint70M2: fast vectorized bookTicker aggregation")
    p_inst.add_argument("--bookticker-no-std", action="store_true", help="Sprint70M2: disable expensive bookTicker std columns")
    p_inst.add_argument("--bookticker-engine", choices=["auto", "pandas", "polars"], default="auto", help="Sprint70M2: engine for bookTicker fast reducer")
    p_inst.add_argument("--memory-safe", action="store_true", default=True, help="Sprint70M2: force safe defaults for event-driven datasets in institutional E2E")
    p_inst.add_argument("--no-memory-safe", dest="memory_safe", action="store_false", help="Disable Sprint70M2 memory-safe defaults")
    p_inst.add_argument("--overwrite", action="store_true")
    p_inst.add_argument("--reuse-raw", action="store_true")
    p_inst.add_argument("--reuse-raw-mode", choices=["fast", "verified"], default="fast")
    p_inst.add_argument("--reuse-bronze", action="store_true")
    p_inst.add_argument("--reuse-silver", action="store_true")
    _add_strict_feature_args(p_inst, help_text="Mode anti-lookahead strict pour les features de bar.")
    _add_prod_safe_args(p_inst)
    p_inst.add_argument("--bar-publication-lag", default="0s")
    p_inst.add_argument("--dune-metrics", nargs="+", default=DUNE_COST_OPTIMIZED_DEFAULT_METRICS)
    p_inst.add_argument("--dune-config-path", default="config/dune/dune_metrics.yml")
    p_inst.add_argument("--dune-granularity", default="1d", choices=["1h", "hour", "1d", "day"])
    p_inst.add_argument("--dune-mode", choices=["sql-direct", "query-id"], default="sql-direct")
    p_inst.add_argument("--dune-api-key", default=None)
    p_inst.add_argument("--dune-result-limit", type=int, default=10000)
    p_inst.add_argument("--dune-max-rows", type=int, default=None)
    p_inst.add_argument("--dune-poll-interval", type=float, default=5.0)
    p_inst.add_argument("--dune-max-wait-sec", type=float, default=1800.0)
    p_inst.add_argument("--dune-tolerance", default="7D")
    p_inst.add_argument("--dune-publication-lag", default=None)
    p_inst.add_argument("--dune-availability-mode", choices=["reconstructed_hourly", "bronze_strict"], default="reconstructed_hourly")
    p_inst.add_argument("--dry-run-cost-plan", action="store_true")
    p_inst.add_argument("--max-dune-queries-per-run", type=int, default=1)
    p_inst.add_argument("--max-dune-days-per-run", type=int, default=31)
    p_inst.add_argument("--force-dune-execute", action="store_true")
    p_inst.add_argument("--deribit-history-raw-root", default=None, help="Défaut: <raw-root>/deribit_options_history")
    p_inst.add_argument("--deribit-history-bronze-root", default=None, help="Défaut: <bronze-root>/deribit_options_history")
    p_inst.add_argument("--deribit-history-simple-root", default=None, help="Défaut: <silver-root>/deribit_options_history_simple")
    p_inst.add_argument("--deribit-history-count", type=int, default=10000)
    p_inst.add_argument("--deribit-history-sleep-sec", type=float, default=0.05)
    p_inst.add_argument("--deribit-history-tolerance", default="0s")
    p_inst.add_argument("--require-deribit-history", action="store_true", default=True)
    p_inst.add_argument("--include-deribit-live-context", action="store_true", help="Collecte aussi Deribit live/snapshot séparément, sans l'utiliser comme source historique principale")
    p_inst.add_argument("--deribit-datasets", nargs="+", default=["futures_snapshot", "options_snapshot"], choices=sorted(DERIBIT_DATASETS))
    p_inst.add_argument("--deribit-max-instruments", type=int, default=50)
    p_inst.add_argument("--deribit-depth", type=int, default=20)
    p_inst.add_argument("--deribit-expired", action="store_true")
    p_inst.add_argument("--deribit-sleep-sec", type=float, default=0.2)
    p_inst.add_argument("--deribit-date-token", default=None)
    p_inst.add_argument("--deribit-silver-root", default="data_silver_deribit_live")
    p_inst.add_argument("--gold-write-mode", choices=["single-file", "dataset"], default="single-file")
    p_inst.add_argument("--no-cache", action="store_true")

    p_snap = subparsers.add_parser("cm-snapshot-multi-contract", help="Découvre, télécharge et agrège les snapshots multi-contrats COIN-M")
    p_snap.add_argument("--asset-root", required=True, help="Ex: ETHUSD")
    p_snap.add_argument("--dataset", required=True, choices=sorted(SNAPSHOT_DATASETS))
    p_snap.add_argument("--start", required=True, help="YYYY-MM-DD")
    p_snap.add_argument("--end", required=True, help="YYYY-MM-DD")
    p_snap.add_argument("--out-dir", required=True, help="Répertoire de sortie pour manifests et agrégats")
    p_snap.add_argument("--granularity", default="daily", choices=["daily", "monthly"])
    p_snap.add_argument("--bar-size", default="1h", help="Fenêtre d'agrégation pandas, ex: 15min, 1h, 4h")
    p_snap.add_argument("--contract-scope", default="all", choices=["all", "perp_only", "delivery_only"])
    p_snap.add_argument("--contracts", nargs="+", default=None, help="Liste explicite de contrats à utiliser, ex: ETHUSD_PERP ETHUSD_240628")
    p_snap.add_argument("--raw-root", default="data_raw_snapshots")
    p_snap.add_argument("--bronze-root", default=None, help="Si fourni, matérialise aussi les barres agrégées en partitions bronze")
    p_snap.add_argument("--timeout", type=float, default=30.0)
    p_snap.add_argument("--max-retries", type=int, default=3)
    p_snap.add_argument("--retry-backoff-sec", type=float, default=2.0)
    p_snap.add_argument("--workers", type=int, default=4)
    p_snap.add_argument("--overwrite", action="store_true")

    p_macro_fetch = subparsers.add_parser("macro-fred-fetch", help="Télécharge des séries macro FRED en raw JSON")
    p_macro_fetch.add_argument("--series", nargs="+", default=DEFAULT_FRED_SERIES, help="IDs FRED, ex: FEDFUNDS DGS10 CPIAUCSL UNRATE")
    p_macro_fetch.add_argument("--start", required=True, help="YYYY-MM-DD")
    p_macro_fetch.add_argument("--end", required=True, help="YYYY-MM-DD")
    p_macro_fetch.add_argument("--raw-root", default="data_raw_macro")
    p_macro_fetch.add_argument("--api-key", default=None, help="DÉCONSEILLÉ: clé API FRED inline; préférer .env ou variable FRED_API_KEY")
    p_macro_fetch.add_argument("--realtime-start", default=None, help="Vintage start FRED pour backtest PIT")
    p_macro_fetch.add_argument("--realtime-end", default=None, help="Vintage end FRED pour backtest PIT")
    p_macro_fetch.add_argument("--frequency", default=None, help="Fréquence FRED optionnelle: d,w,m,q,a...")
    p_macro_fetch.add_argument("--units", default=None, help="Transformation FRED optionnelle, ex: lin,chg,pch,pc1")
    p_macro_fetch.add_argument("--timeout", type=float, default=30.0)
    p_macro_fetch.add_argument("--overwrite", action="store_true")

    p_macro_bronze = subparsers.add_parser("macro-fred-to-bronze", help="Convertit des raw JSON FRED en bronze macroFRED")
    p_macro_bronze.add_argument("--raw-paths", nargs="+", required=True, help="Fichiers JSON FRED raw")
    p_macro_bronze.add_argument("--bronze-root", default="data_bronze")
    p_macro_bronze.add_argument("--date-token", required=True, help="Ex: 2025-01")
    p_macro_bronze.add_argument("--overwrite", action="store_true")

    p_macro_e2e = subparsers.add_parser("macro-fred-e2e", help="Télécharge FRED puis écrit le bronze macroFRED")
    p_macro_e2e.add_argument("--series", nargs="+", default=DEFAULT_FRED_SERIES)
    p_macro_e2e.add_argument("--start", required=True, help="YYYY-MM-DD")
    p_macro_e2e.add_argument("--end", required=True, help="YYYY-MM-DD")
    p_macro_e2e.add_argument("--raw-root", default="data_raw_macro")
    p_macro_e2e.add_argument("--bronze-root", default="data_bronze")
    p_macro_e2e.add_argument("--date-token", required=True, help="Ex: 2025-01")
    p_macro_e2e.add_argument("--api-key", default=None, help="DÉCONSEILLÉ: clé API FRED inline; préférer .env ou variable FRED_API_KEY")
    p_macro_e2e.add_argument("--realtime-start", default=None)
    p_macro_e2e.add_argument("--realtime-end", default=None)
    p_macro_e2e.add_argument("--frequency", default=None)
    p_macro_e2e.add_argument("--units", default=None)
    p_macro_e2e.add_argument("--timeout", type=float, default=30.0)
    p_macro_e2e.add_argument("--overwrite", action="store_true")

    p_alfred_fetch = subparsers.add_parser("macro-alfred-fetch", help="Télécharge des vintages ALFRED en raw JSON PIT")
    p_alfred_fetch.add_argument("--series", nargs="+", default=DEFAULT_FRED_SERIES, help="IDs FRED/ALFRED, ex: GDP CPIAUCSL UNRATE")
    p_alfred_fetch.add_argument("--start", required=True, help="Début observation YYYY-MM-DD")
    p_alfred_fetch.add_argument("--end", required=True, help="Fin observation YYYY-MM-DD")
    p_alfred_fetch.add_argument("--raw-root", default="data_raw_macro")
    p_alfred_fetch.add_argument("--api-key", default=None, help="DÉCONSEILLÉ: clé API FRED/ALFRED inline; préférer .env ou variable FRED_API_KEY")
    p_alfred_fetch.add_argument("--realtime-start", default="1776-07-04", help="Début des vintages à récupérer")
    p_alfred_fetch.add_argument("--realtime-end", default="9999-12-31", help="Fin des vintages à récupérer")
    p_alfred_fetch.add_argument("--output-type", default="2", choices=["2", "3", "4"], help="2=all vintages, 3=new/revised only, 4=initial release only")
    p_alfred_fetch.add_argument("--vintage-dates", default=None, help="Liste CSV de vintage dates optionnelle")
    p_alfred_fetch.add_argument("--frequency", default=None)
    p_alfred_fetch.add_argument("--units", default=None)
    p_alfred_fetch.add_argument("--timeout", type=float, default=30.0)
    p_alfred_fetch.add_argument("--overwrite", action="store_true")

    p_alfred_bronze = subparsers.add_parser("macro-alfred-to-bronze", help="Convertit des raw JSON ALFRED en bronze macroALFRED")
    p_alfred_bronze.add_argument("--raw-paths", nargs="+", required=True)
    p_alfred_bronze.add_argument("--bronze-root", default="data_bronze")
    p_alfred_bronze.add_argument("--date-token", required=True, help="Ex: 2025-01")
    p_alfred_bronze.add_argument("--overwrite", action="store_true")

    p_alfred_e2e = subparsers.add_parser("macro-alfred-e2e", help="Télécharge ALFRED puis écrit le bronze macroALFRED")
    p_alfred_e2e.add_argument("--series", nargs="+", default=DEFAULT_FRED_SERIES)
    p_alfred_e2e.add_argument("--start", required=True)
    p_alfred_e2e.add_argument("--end", required=True)
    p_alfred_e2e.add_argument("--raw-root", default="data_raw_macro")
    p_alfred_e2e.add_argument("--bronze-root", default="data_bronze")
    p_alfred_e2e.add_argument("--date-token", required=True)
    p_alfred_e2e.add_argument("--api-key", default=None)
    p_alfred_e2e.add_argument("--realtime-start", default="1776-07-04")
    p_alfred_e2e.add_argument("--realtime-end", default="9999-12-31")
    p_alfred_e2e.add_argument("--output-type", default="2", choices=["2", "3", "4"])
    p_alfred_e2e.add_argument("--vintage-dates", default=None)
    p_alfred_e2e.add_argument("--frequency", default=None)
    p_alfred_e2e.add_argument("--units", default=None)
    p_alfred_e2e.add_argument("--timeout", type=float, default=30.0)
    p_alfred_e2e.add_argument("--overwrite", action="store_true")

    p_defi_fetch = subparsers.add_parser("defillama-fetch", help="Télécharge un ou plusieurs snapshots raw DefiLlama free API")
    p_defi_fetch.add_argument("--datasets", nargs="+", choices=sorted(DEFILLAMA_DATASETS.keys()), help="Un ou plusieurs datasets DefiLlama, ex: --datasets stablecoins chain_tvl dex_volumes")
    p_defi_fetch.add_argument("--dataset", choices=sorted(DEFILLAMA_DATASETS.keys()), help="Alias rétrocompatible déprécié; utiliser --datasets")
    p_defi_fetch.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_defi_fetch.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_defi_fetch.add_argument("--raw-root", default="data_raw_defillama")
    p_defi_fetch.add_argument("--timeout", type=float, default=30.0)
    p_defi_fetch.add_argument("--defillama-workers", type=int, default=1, help="Nombre de datasets fetchés en parallèle; défaut 1")
    p_defi_fetch.add_argument("--reuse-raw", action="store_true", help="Réutilise RAW existant même avec --overwrite")
    p_defi_fetch.add_argument("--fail-on-paid-api-required", action="store_true", help="Échoue au lieu de skipper les endpoints DefiLlama payants HTTP 402")
    p_defi_fetch.add_argument("--overwrite", action="store_true")

    p_defi_bronze = subparsers.add_parser("defillama-raw-to-bronze", help="Convertit des raw JSON DefiLlama en bronze PIT-safe")
    p_defi_bronze.add_argument("--raw-paths", nargs="+", required=True)
    p_defi_bronze.add_argument("--bronze-root", default="data_bronze")
    p_defi_bronze.add_argument("--date-token", default=None, help="Optionnel; par défaut start_end_exclusive")
    p_defi_bronze.add_argument("--start", default=None, help="Filtre observation >= start")
    p_defi_bronze.add_argument("--end", default=None, help="Filtre observation < end")
    p_defi_bronze.add_argument("--overwrite", action="store_true")

    p_defi_e2e = subparsers.add_parser("defillama-e2e", help="Fetch + bronze DefiLlama sans toucher Binance/Macro")
    p_defi_e2e.add_argument("--datasets", nargs="+", required=True, choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_defi_e2e.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_defi_e2e.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_defi_e2e.add_argument("--raw-root", default="data_raw_defillama")
    p_defi_e2e.add_argument("--bronze-root", default="data_bronze")
    p_defi_e2e.add_argument("--logs-root", default="logs")
    p_defi_e2e.add_argument("--timeout", type=float, default=30.0)
    p_defi_e2e.add_argument("--defillama-workers", type=int, default=1, help="Nombre de datasets fetchés en parallèle; Bronze reste écrit dataset par dataset")
    p_defi_e2e.add_argument("--reuse-raw", action="store_true", help="Réutilise RAW DefiLlama existants même avec --overwrite")
    p_defi_e2e.add_argument("--reuse-bronze", action="store_true", help="Réutilise Bronze DefiLlama existant même avec --overwrite")
    p_defi_e2e.add_argument("--fail-on-paid-api-required", action="store_true", help="Échoue au lieu de skipper les endpoints DefiLlama qui renvoient HTTP 402")
    p_defi_e2e.add_argument("--overwrite", action="store_true")

    p_yf_fetch = subparsers.add_parser("yfinance-fetch", help="Sprint56.1: télécharge des tickers Yahoo Finance en raw parquet normalisé PIT-safe")
    p_yf_fetch.add_argument("--tickers", nargs="+", required=True, help="Tickers Yahoo Finance, ex: ^GSPC ^IXIC ^VIX DX-Y.NYB ^FCHI")
    p_yf_fetch.add_argument("--interval", default="1d", help="Intervalle yfinance, ex: 1d. Sprint56.1 cible 1d.")
    p_yf_fetch.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_yf_fetch.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_yf_fetch.add_argument("--raw-root", default="data_raw", help="Racine raw; sortie sous raw-root/yfinance/...")
    p_yf_fetch.add_argument("--workers", type=int, default=1, help="Nombre de tickers téléchargés en parallèle; défaut 1")
    p_yf_fetch.add_argument("--overwrite", action="store_true")
    p_yf_fetch.add_argument("--auto-adjust", action="store_true", help="Active auto_adjust côté yfinance; désactivé par défaut pour conserver OHLC brut + adj_close")
    p_yf_fetch.add_argument("--actions", action="store_true", help="Inclut dividendes/splits côté yfinance si disponibles")

    p_yf_bronze = subparsers.add_parser("yfinance-raw-to-bronze", help="Sprint56.2: convertit les raw yfinance en Bronze mensuel + manifest + QA")
    p_yf_bronze.add_argument("--raw-paths", nargs="+", required=True, help="Parquets raw yfinance générés par yfinance-fetch")
    p_yf_bronze.add_argument("--bronze-root", default="data_bronze", help="Racine bronze; sortie sous bronze-root/yfinance/...")
    p_yf_bronze.add_argument("--overwrite", action="store_true")

    p_yf_e2e = subparsers.add_parser("yfinance-e2e", help="Sprint56.2: fetch yfinance puis Bronze mensuel + manifest + QA")
    p_yf_e2e.add_argument("--tickers", nargs="+", required=True, help="Tickers Yahoo Finance, ex: ^GSPC ^IXIC ^VIX DX-Y.NYB ^FCHI")
    p_yf_e2e.add_argument("--interval", default="1d", help="Intervalle yfinance, ex: 1d")
    p_yf_e2e.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_yf_e2e.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_yf_e2e.add_argument("--raw-root", default="data_raw", help="Racine raw; sortie sous raw-root/yfinance/...")
    p_yf_e2e.add_argument("--bronze-root", default="data_bronze", help="Racine bronze; sortie sous bronze-root/yfinance/...")
    p_yf_e2e.add_argument("--workers", type=int, default=1, help="Nombre de tickers téléchargés en parallèle; défaut 1")
    p_yf_e2e.add_argument("--reuse-raw", action="store_true", help="Réutilise RAW yfinance existants même avec --overwrite")
    p_yf_e2e.add_argument("--reuse-bronze", action="store_true", help="Réutilise Bronze yfinance existants même avec --overwrite")
    p_yf_e2e.add_argument("--overwrite", action="store_true")
    p_yf_e2e.add_argument("--auto-adjust", action="store_true")
    p_yf_e2e.add_argument("--actions", action="store_true")

    p_defi_silver = subparsers.add_parser("defillama-silver-merge", help="Sprint52: enrichit une Silver Binance existante avec les Bronze DefiLlama en merge_asof causal")
    p_defi_silver.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_defi_silver.add_argument("--interval", required=True, help="Ex: 1h")
    p_defi_silver.add_argument("--date-token", required=True, help="Mois Silver cible YYYY-MM")
    p_defi_silver.add_argument("--datasets", nargs="+", required=True, choices=sorted(DEFILLAMA_DATASETS.keys()))
    p_defi_silver.add_argument("--binance-silver-root", "--silver-root", dest="binance_silver_root", default="data_silver", help="Racine Silver Binance validée à enrichir")
    p_defi_silver.add_argument("--defillama-bronze-root", "--bronze-root", dest="defillama_bronze_root", default="data_bronze", help="Racine Bronze DefiLlama")
    p_defi_silver.add_argument("--output-root", default="data_silver_defillama", help="Racine de sortie enrichie; séparée pour préserver la Silver originale")
    p_defi_silver.add_argument("--tolerance", default="370D", help="Tolérance asof DefiLlama")
    p_defi_silver.add_argument("--defillama-publication-lag", default="1D", help="Lag causal appliqué en mode reconstructed_daily")
    p_defi_silver.add_argument("--availability-mode", choices=["reconstructed_daily", "snapshot_strict"], default="reconstructed_daily")
    p_defi_silver.add_argument("--defillama-feature-mode", "--feature-mode", dest="defillama_feature_mode", choices=["core", "full"], default="core", help="core=colonnes primaires + features; full=export large de toutes les colonnes numériques DefiLlama")
    p_defi_silver.add_argument("--pit-as-of-time", default=None)
    p_defi_silver.add_argument("--reuse-silver", action="store_true", help="Réutilise Silver DefiLlama existante même si le workflow global utilise --overwrite")
    p_defi_silver.add_argument("--overwrite", action="store_true")

    p_yf_silver = subparsers.add_parser("yfinance-silver-merge", help="Sprint56.3: enrichit une Silver Binance existante avec les données yfinance en merge_asof causal")
    p_yf_silver.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_yf_silver.add_argument("--interval", required=True, help="Ex: 1h")
    p_yf_silver.add_argument("--date-token", required=True, help="Mois Silver cible YYYY-MM")
    p_yf_silver.add_argument("--tickers", nargs="+", required=True, help="Tickers Yahoo Finance à joindre, ex: ^GSPC ^IXIC ^VIX DX-Y.NYB ^FCHI")
    p_yf_silver.add_argument("--binance-silver-root", "--silver-root", dest="binance_silver_root", default="data_silver", help="Racine Silver Binance validée à enrichir")
    p_yf_silver.add_argument("--yfinance-root", "--yfinance-bronze-root", dest="yfinance_root", default="data_bronze", help="Racine contenant le dossier Bronze yfinance issu de yfinance-e2e")
    p_yf_silver.add_argument("--output-root", default="data_silver_yfinance", help="Racine de sortie enrichie; séparée pour préserver la Silver originale")
    p_yf_silver.add_argument("--tolerance", default="370D", help="Tolérance asof yfinance")
    p_yf_silver.add_argument("--yfinance-publication-lag", default="0s", help="Lag additionnel causal appliqué à available_at yfinance")
    p_yf_silver.add_argument("--pit-as-of-time", default=None)
    p_yf_silver.add_argument("--reuse-silver", action="store_true", help="Réutilise Silver yfinance existante même si --overwrite est fourni")
    p_yf_silver.add_argument("--overwrite", action="store_true")
    p_dune_fetch = subparsers.add_parser("dune-fetch", help="Sprint59.1: exécute/import Dune API en Raw JSON mensuel PIT-ready")
    p_dune_fetch.add_argument("--metrics", nargs="+", default=DUNE_COST_OPTIMIZED_DEFAULT_METRICS, help="Métriques Dune à exécuter; défaut=Sprint60 dune_corepack_v1 (1 seule requête mutualisée)")
    p_dune_fetch.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_dune_fetch.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_dune_fetch.add_argument("--granularity", default="1d", choices=["1h", "hour", "1d", "day"], help="Granularité d'agrégation Dune; Sprint60 défaut=1d pour réduire les crédits")
    p_dune_fetch.add_argument("--config-path", default="config/dune/dune_metrics.yml", help="Config Dune metrics")
    p_dune_fetch.add_argument("--raw-root", default="data_raw", help="Racine raw; sortie sous raw-root/dune/...")
    p_dune_fetch.add_argument("--mode", choices=["sql-direct", "query-id"], default="sql-direct", help="sql-direct=POST /v1/sql/execute depuis SQL local; query-id=exécute les query_id de la config")
    p_dune_fetch.add_argument("--api-key", default=None, help="DÉCONSEILLÉ: clé inline; préférer .env/DUNE_API_KEY")
    p_dune_fetch.add_argument("--timeout", type=float, default=60.0)
    p_dune_fetch.add_argument("--poll-interval", type=float, default=5.0)
    p_dune_fetch.add_argument("--max-wait-sec", type=float, default=1800.0)
    p_dune_fetch.add_argument("--result-limit", type=int, default=10000, help="Pagination Dune: nombre max de lignes par page")
    p_dune_fetch.add_argument("--max-rows", type=int, default=None, help="Garde-fou coût/export: tronque après N lignes si renseigné")
    p_dune_fetch.add_argument("--dry-run-cost-plan", action="store_true", help="Affiche le plan coût/cache Dune sans exécuter l'API")
    p_dune_fetch.add_argument("--max-dune-queries-per-run", type=int, default=1, help="Garde-fou crédits: nombre max de requêtes API Dune exécutables par run sans --force-dune-execute")
    p_dune_fetch.add_argument("--max-dune-days-per-run", type=int, default=31, help="Garde-fou crédits: nombre max de jours par run sans --force-dune-execute")
    p_dune_fetch.add_argument("--force-dune-execute", action="store_true", help="Autorise explicitement une vraie exécution Dune même si cache/overwrite/garde-fous auraient bloqué")
    p_dune_fetch.add_argument("--reuse-raw", action="store_true", help="Réutilise RAW Dune existants")
    p_dune_fetch.add_argument("--overwrite", action="store_true")

    p_dune_bronze = subparsers.add_parser("dune-raw-to-bronze", help="Sprint59.2: convertit les RAW Dune JSON en Bronze Parquet avec QA + manifest")
    p_dune_bronze.add_argument("--metrics", nargs="+", default=DUNE_COST_OPTIMIZED_DEFAULT_METRICS, help="Métriques Dune à convertir; défaut=Sprint60 dune_corepack_v1")
    p_dune_bronze.add_argument("--start", required=True, help="YYYY-MM-DD inclus ([start, end))")
    p_dune_bronze.add_argument("--end", required=True, help="YYYY-MM-DD exclu ([start, end))")
    p_dune_bronze.add_argument("--granularity", default="1d", choices=["1h", "hour", "1d", "day"], help="Granularité Dune; Sprint60 défaut=1d")
    p_dune_bronze.add_argument("--config-path", default="config/dune/dune_metrics.yml", help="Config Dune metrics")
    p_dune_bronze.add_argument("--raw-root", default="data_raw", help="Racine RAW contenant raw-root/dune/...")
    p_dune_bronze.add_argument("--bronze-root", default="data_bronze", help="Racine Bronze; sortie sous bronze-root/dune/...")
    p_dune_bronze.add_argument("--reuse-bronze", action="store_true", help="Réutilise Bronze Dune existants")
    p_dune_bronze.add_argument("--overwrite", action="store_true")

    p_dune_silver = subparsers.add_parser("dune-silver-merge", help="Sprint59.3: enrichit une Silver existante avec Bronze Dune en merge_asof causal")
    p_dune_silver.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_dune_silver.add_argument("--interval", required=True, help="Ex: 1h")
    p_dune_silver.add_argument("--date-token", required=True, help="Mois Silver cible YYYY-MM")
    p_dune_silver.add_argument("--metrics", nargs="+", default=sorted(DUNE_CORE_METRICS), help="Métriques Dune à joindre; défaut=Dune Core Pack V1")
    p_dune_silver.add_argument("--config-path", default="config/dune/dune_metrics.yml", help="Config Dune metrics")
    p_dune_silver.add_argument("--binance-silver-root", "--silver-root", dest="binance_silver_root", default="data_silver", help="Racine Silver existante à enrichir")
    p_dune_silver.add_argument("--dune-bronze-root", "--bronze-root", dest="dune_bronze_root", default="data_bronze", help="Racine Bronze Dune")
    p_dune_silver.add_argument("--output-root", default="data_silver_dune", help="Racine de sortie enrichie; séparée pour préserver la Silver originale")
    p_dune_silver.add_argument("--granularity", default="1d", choices=["1h", "hour", "1d", "day"], help="Granularité Bronze Dune; Sprint60 défaut=1d")
    p_dune_silver.add_argument("--tolerance", default="7D", help="Tolérance asof Dune; Sprint60 défaut=7D pour daily forward-fill causal")
    p_dune_silver.add_argument("--dune-publication-lag", default=None, help="Override lag causal; défaut=config metric")
    p_dune_silver.add_argument("--availability-mode", choices=["reconstructed_hourly", "bronze_strict"], default="reconstructed_hourly", help="reconstructed_hourly=timestamp+lag; bronze_strict=effective_available_at Bronze")
    p_dune_silver.add_argument("--pit-as-of-time", default=None)
    p_dune_silver.add_argument("--reuse-silver", action="store_true", help="Réutilise Silver Dune existante")
    p_dune_silver.add_argument("--overwrite", action="store_true")

    p_deribit_fetch = subparsers.add_parser("deribit-fetch", help="Sprint63 V1: collecte snapshots publics Deribit futures/options en RAW JSON")
    p_deribit_fetch.add_argument("--dataset", required=True, choices=sorted(DERIBIT_DATASETS), help="Dataset Deribit à collecter")
    p_deribit_fetch.add_argument("--currency", default="BTC", help="BTC, ETH, SOL... selon disponibilité Deribit")
    p_deribit_fetch.add_argument("--raw-root", default="data_raw")
    p_deribit_fetch.add_argument("--date-token", default=None, help="Token de sortie; défaut=timestamp UTC du run")
    p_deribit_fetch.add_argument("--max-instruments", type=int, default=25, help="Nombre max d'instruments à snapshoter")
    p_deribit_fetch.add_argument("--depth", type=int, default=20, help="Profondeur order book")
    p_deribit_fetch.add_argument("--expired", action="store_true", help="Inclure instruments expirés; si absent, expired n'est pas envoyé")
    p_deribit_fetch.add_argument("--timeout", type=float, default=30.0)
    p_deribit_fetch.add_argument("--sleep-sec", type=float, default=0.2, help="Pause entre snapshots pour rester doux avec l'API")
    p_deribit_fetch.add_argument("--overwrite", action="store_true")

    p_deribit_bronze = subparsers.add_parser("deribit-raw-to-bronze", help="Sprint63 V1: convertit RAW Deribit JSON en Bronze Parquet + manifest")
    p_deribit_bronze.add_argument("--raw-paths", nargs="+", required=True, help="Un ou plusieurs RAW JSON Deribit")
    p_deribit_bronze.add_argument("--bronze-root", default="data_bronze")
    p_deribit_bronze.add_argument("--date-token", default=None, help="Override token de sortie; défaut=token du RAW")
    p_deribit_bronze.add_argument("--overwrite", action="store_true")
    p_deribit_bronze.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_deribit_bronze.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_deribit_bronze.set_defaults(fail_on_qa_error=True)

    p_deribit_e2e = subparsers.add_parser("deribit-e2e", help="Sprint63 V1: Deribit RAW + Bronze en une commande")
    p_deribit_e2e.add_argument("--datasets", nargs="+", default=["futures_snapshot", "options_snapshot"], choices=sorted(DERIBIT_DATASETS))
    p_deribit_e2e.add_argument("--currency", default="BTC")
    p_deribit_e2e.add_argument("--raw-root", default="data_raw")
    p_deribit_e2e.add_argument("--bronze-root", default="data_bronze")
    p_deribit_e2e.add_argument("--date-token", default=None)
    p_deribit_e2e.add_argument("--max-instruments", type=int, default=25)
    p_deribit_e2e.add_argument("--depth", type=int, default=20)
    p_deribit_e2e.add_argument("--expired", action="store_true")
    p_deribit_e2e.add_argument("--timeout", type=float, default=30.0)
    p_deribit_e2e.add_argument("--sleep-sec", type=float, default=0.2)
    p_deribit_e2e.add_argument("--overwrite", action="store_true")
    p_deribit_e2e.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_deribit_e2e.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_deribit_e2e.set_defaults(fail_on_qa_error=True)

    p_deribit_silver = subparsers.add_parser("deribit-silver-context", help="Sprint64: agrège Bronze Deribit futures/options en Silver Context robuste")
    p_deribit_silver.add_argument("--currency", default="BTC")
    p_deribit_silver.add_argument("--bronze-root", default="data_bronze")
    p_deribit_silver.add_argument("--output-root", default="data_silver_deribit")
    p_deribit_silver.add_argument("--date-token", default=None, help="Token Bronze ciblé; défaut=dernier token trouvé")
    p_deribit_silver.add_argument("--futures-paths", nargs="*", default=None, help="Override chemins Bronze futures_snapshot parquet")
    p_deribit_silver.add_argument("--options-paths", nargs="*", default=None, help="Override chemins Bronze options_snapshot parquet")
    p_deribit_silver.add_argument("--overwrite", action="store_true")
    p_deribit_silver.add_argument("--fail-on-qa-error", dest="fail_on_qa_error", action="store_true")
    p_deribit_silver.add_argument("--allow-qa-fail", dest="fail_on_qa_error", action="store_false")
    p_deribit_silver.set_defaults(fail_on_qa_error=True)

    p_deribit_merge = subparsers.add_parser("deribit-silver-merge", help="Sprint65: merge PIT-safe du Silver Deribit Context dans une Silver Binance existante")
    p_deribit_merge.add_argument("--symbol", required=True, help="Ex: BTCUSDT")
    p_deribit_merge.add_argument("--interval", required=True, help="Ex: 1h")
    p_deribit_merge.add_argument("--date-token", required=True, help="Mois Silver cible YYYY-MM")
    p_deribit_merge.add_argument("--currency", default="BTC", help="Currency Deribit, ex: BTC/ETH; défaut BTC")
    p_deribit_merge.add_argument("--binance-silver-root", "--silver-root", dest="binance_silver_root", default="data_silver", help="Racine Silver source à enrichir")
    p_deribit_merge.add_argument("--deribit-silver-root", default="data_silver_deribit", help="Racine contenant deribit/context/<currency>/...")
    p_deribit_merge.add_argument("--output-root", default="data_silver_deribit_merged", help="Racine de sortie enrichie; la Silver source n'est pas écrasée")
    p_deribit_merge.add_argument("--tolerance", default="7D", help="Tolérance merge_asof backward Deribit; ex: 6H, 1D, 7D")
    p_deribit_merge.add_argument("--deribit-context-date-token", default=None, help="Optionnel: token exact du contexte Deribit à utiliser")
    p_deribit_merge.add_argument("--allow-forward-debug", action="store_true", help="DEBUG UNIQUEMENT: autorise un merge_asof forward pour vérifier la propagation des colonnes Deribit. Interdit en prod/backtest.")
    p_deribit_merge.add_argument("--reuse-silver", action="store_true", help="Réutilise la sortie si elle existe")
    p_deribit_merge.add_argument("--overwrite", action="store_true")


    p_deribit_opt_fetch = subparsers.add_parser("deribit-options-history-fetch", help="Sprint70F: télécharge les trades options historiques depuis https://history.deribit.com/api/v2/public/")
    p_deribit_opt_fetch.add_argument("--currency", default="BTC")
    p_deribit_opt_fetch.add_argument("--start", required=True)
    p_deribit_opt_fetch.add_argument("--end", required=True)
    p_deribit_opt_fetch.add_argument("--output-root", default="data_raw_deribit_options_history")
    p_deribit_opt_fetch.add_argument("--count", type=int, default=10000)
    p_deribit_opt_fetch.add_argument("--timeout", type=float, default=30.0)
    p_deribit_opt_fetch.add_argument("--sleep-sec", type=float, default=0.05)
    p_deribit_opt_fetch.add_argument("--overwrite", action="store_true")

    p_deribit_opt_bronze = subparsers.add_parser("deribit-options-history-to-bronze", help="Sprint70J: normalise les trades options historiques Deribit en Bronze sans feature engineering alpha")
    p_deribit_opt_bronze.add_argument("--trade-paths", nargs="+", required=True, help="Parquet/CSV raw Deribit options history")
    p_deribit_opt_bronze.add_argument("--currency", default="BTC")
    p_deribit_opt_bronze.add_argument("--start", required=True)
    p_deribit_opt_bronze.add_argument("--end", required=True)
    p_deribit_opt_bronze.add_argument("--interval", default="1h")
    p_deribit_opt_bronze.add_argument("--output-root", default="data_bronze_deribit_options_history")
    p_deribit_opt_bronze.add_argument("--overwrite", action="store_true")

    p_collection_audit = subparsers.add_parser("collection-completeness-audit", help="Sprint70J: audite la complétude des racines Raw/Bronze/Silver sans produire de features alpha")
    p_collection_audit.add_argument("--start", required=True)
    p_collection_audit.add_argument("--end", required=True)
    p_collection_audit.add_argument("--output-path", default="data_quality/collection_completeness_audit.json")
    p_collection_audit.add_argument("--sources", nargs="*", default=None, help="Optionnel: liste de sources à auditer; défaut = sources institutionnelles connues")
    p_collection_audit.add_argument("--root", action="append", default=[], help="Override source=path, répétable; ex: --root deribit_options_history_bronze=data_bronze_deribit_options_history")

    p_deribit_opt_feat = subparsers.add_parser("deribit-options-history-features", help="Sprint70E: agrège les trades options historiques Deribit en features horaires PIT-safe")
    p_deribit_opt_feat.add_argument("--trade-paths", nargs="+", required=True, help="Parquet/CSV de trades options historiques Deribit")
    p_deribit_opt_feat.add_argument("--currency", default="BTC")
    p_deribit_opt_feat.add_argument("--start", required=True)
    p_deribit_opt_feat.add_argument("--end", required=True)
    p_deribit_opt_feat.add_argument("--interval", default="1h")
    p_deribit_opt_feat.add_argument("--output-root", default="data_silver_deribit_options")
    p_deribit_opt_feat.add_argument("--ffill-limit-hours", type=float, default=6.0)
    p_deribit_opt_feat.add_argument("--overwrite", action="store_true")

    p_deribit_opt_merge = subparsers.add_parser("deribit-options-silver-merge", help="Sprint70E: merge PIT-safe des features options historiques Deribit dans une Silver existante")
    p_deribit_opt_merge.add_argument("--symbol", required=True)
    p_deribit_opt_merge.add_argument("--interval", required=True)
    p_deribit_opt_merge.add_argument("--date-token", required=True)
    p_deribit_opt_merge.add_argument("--base-silver-root", required=True)
    p_deribit_opt_merge.add_argument("--options-silver-path", required=True)
    p_deribit_opt_merge.add_argument("--output-root", default="data_silver_deribit_options_merged")
    p_deribit_opt_merge.add_argument("--tolerance", default="0s")
    p_deribit_opt_merge.add_argument("--overwrite", action="store_true")

    p_deribit_opt_simple = subparsers.add_parser("deribit-options-history-simple-silver", help="Sprint70K: agrège le Bronze Deribit options historique en Silver simple PIT-safe, sans feature alpha")
    p_deribit_opt_simple.add_argument("--bronze-paths", nargs="+", required=True, help="Parquet/CSV Bronze Deribit options history")
    p_deribit_opt_simple.add_argument("--currency", default="BTC")
    p_deribit_opt_simple.add_argument("--start", required=True)
    p_deribit_opt_simple.add_argument("--end", required=True)
    p_deribit_opt_simple.add_argument("--interval", default="1h")
    p_deribit_opt_simple.add_argument("--output-root", default="data_silver_deribit_options_history")
    p_deribit_opt_simple.add_argument("--overwrite", action="store_true")

    p_deribit_opt_hist_merge = subparsers.add_parser("deribit-options-history-silver-merge", help="Sprint70K: merge PIT-safe du Silver Deribit options historique simple dans une Silver/Gold candidate")
    p_deribit_opt_hist_merge.add_argument("--symbol", required=True)
    p_deribit_opt_hist_merge.add_argument("--interval", required=True)
    p_deribit_opt_hist_merge.add_argument("--date-token", required=True)
    p_deribit_opt_hist_merge.add_argument("--base-silver-root", required=True)
    p_deribit_opt_hist_merge.add_argument("--options-silver-path", required=True)
    p_deribit_opt_hist_merge.add_argument("--output-root", default="data_silver_all_deribit_options")
    p_deribit_opt_hist_merge.add_argument("--tolerance", default="0s")
    p_deribit_opt_hist_merge.add_argument("--overwrite", action="store_true")

    p_gold = subparsers.add_parser("silver-global-export", help="Sprint57: exporte les Silver mensuels en un fichier global Gold prêt ML/backtest")
    p_gold.add_argument("--symbol", required=True)
    p_gold.add_argument("--interval", required=True)
    p_gold.add_argument("--start", required=True)
    p_gold.add_argument("--end", required=True)
    p_gold.add_argument("--silver-root", default="data_silver_all")
    p_gold.add_argument("--gold-root", default="data_gold")
    p_gold.add_argument("--overwrite", action="store_true")
    p_gold.add_argument("--gold-write-mode", choices=["single-file", "dataset"], default="single-file", help="Sprint68/71: single-file rétrocompatible ou dataset partitionné incrémental")
    p_gold.add_argument("--no-cache", action="store_true", help="Sprint71: désactive le cache par dependency_signature")
    p_gold.add_argument("--governance-root", default="config/feature_governance")
    p_gold.add_argument("--enforce-feature-registry", action="store_true", help="Sprint69: bloque l'export Gold si la registry stricte échoue")
    p_gold.add_argument("--fail-on-unregistered-feature", action="store_true", help="Sprint69: bloque si une colonne Gold/Silver n'est pas enregistrée")
    p_gold.add_argument("--fail-on-non-pit-source", action="store_true", help="Sprint69: bloque si une source présente n'est pas pit_safe=true dans la registry")

    p_gold_clean = subparsers.add_parser("gold-final-multisource-clean", help="Sprint70L: export Gold final multi-source propre, PIT-safe, sans feature alpha avancée")
    p_gold_clean.add_argument("--symbol", required=True)
    p_gold_clean.add_argument("--interval", required=True)
    p_gold_clean.add_argument("--start", required=True)
    p_gold_clean.add_argument("--end", required=True)
    p_gold_clean.add_argument("--silver-root", default="data_silver_all_deribit_options")
    p_gold_clean.add_argument("--gold-root", default="data_gold")
    p_gold_clean.add_argument("--overwrite", action="store_true")
    p_gold_clean.add_argument("--gold-write-mode", choices=["single-file", "dataset"], default="single-file")
    p_gold_clean.add_argument("--no-cache", action="store_true")
    p_gold_clean.add_argument("--governance-root", default="config/feature_governance")
    p_gold_clean.add_argument("--enforce-feature-registry", action="store_true", default=True)
    p_gold_clean.add_argument("--fail-on-unregistered-feature", action="store_true")
    p_gold_clean.add_argument("--fail-on-non-pit-source", action="store_true", default=True)
    p_gold_clean.add_argument("--require-deribit-history", action="store_true", help="Bloque si le Gold ne contient pas le merge Deribit options historique simple")

    p_gov = subparsers.add_parser("feature-registry-audit", help="Sprint58: audite un dataset Silver/Gold avec la feature governance registry")
    p_gov.add_argument("--dataset-path", required=True, help="Chemin parquet Silver/Gold à auditer")
    p_gov.add_argument("--governance-root", default="config/feature_governance", help="Dossier contenant feature_registry.yml et politiques associées")
    p_gov.add_argument("--output-path", default=None, help="Chemin JSON optionnel pour sauvegarder le rapport")
    p_gov.add_argument("--max-unregistered", type=int, default=200, help="Nombre max de colonnes non enregistrées à afficher")
    p_gov.add_argument("--enforce-feature-registry", action="store_true", help="Sprint69: exit code 2 si registry stricte échoue")
    p_gov.add_argument("--fail-on-unregistered-feature", action="store_true", help="Sprint69: considère les colonnes non enregistrées comme bloquantes")
    p_gov.add_argument("--fail-on-non-pit-source", action="store_true", help="Sprint69: considère une source pit_safe != true comme bloquante")
    p_gov.add_argument("--overwrite", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    ok, err = _apply_sprint67_causal_guards(args)
    if not ok:
        print(json.dumps({"status": "error", "error_type": "Sprint67CausalGuardError", "message": err}, ensure_ascii=False, indent=2))
        return 2
    try:
        if args.command == "binance-fetch":
            return _cmd_binance_fetch(args)
        if args.command == "binance-raw-to-bronze":
            return _cmd_binance_raw_to_bronze(args)
        if args.command == "binance-batch-raw-to-bronze":
            return _cmd_binance_batch_raw_to_bronze(args)
        if args.command == "binance-auto-raw-to-bronze":
            return _cmd_binance_auto_raw_to_bronze(args)
        if args.command == "silver-merge":
            return _cmd_silver_merge(args)
        if args.command == "init-config":
            return _cmd_init_config(args)
        if args.command == "full-pipeline":
            return _cmd_full_pipeline(args)
        if args.command == "binance-e2e":
            return _cmd_binance_e2e(args)
        if args.command == "binance-macro-e2e":
            return _cmd_binance_macro_e2e(args)
        if args.command == "binance-macro-defillama-e2e":
            return _cmd_binance_macro_defillama_e2e(args)
        if args.command == "binance-macro-defillama-yfinance-e2e":
            return _cmd_binance_macro_defillama_yfinance_e2e(args)
        if args.command == "binance-macro-defillama-yfinance-dune-e2e":
            return _cmd_binance_macro_defillama_yfinance_dune_e2e(args)
        if args.command == "binance-macro-defillama-yfinance-dune-deribit-e2e":
            return _cmd_binance_macro_defillama_yfinance_dune_deribit_e2e(args)
        if args.command == "institutional-full-e2e":
            return _cmd_institutional_full_e2e(args)
        if args.command == "cm-snapshot-multi-contract":
            return _cmd_cm_snapshot_multi_contract(args)
        if args.command == "macro-fred-fetch":
            return _cmd_macro_fred_fetch(args)
        if args.command == "macro-fred-to-bronze":
            return _cmd_macro_fred_to_bronze(args)
        if args.command == "macro-fred-e2e":
            return _cmd_macro_fred_e2e(args)
        if args.command == "macro-alfred-fetch":
            return _cmd_macro_alfred_fetch(args)
        if args.command == "macro-alfred-to-bronze":
            return _cmd_macro_alfred_to_bronze(args)
        if args.command == "macro-alfred-e2e":
            return _cmd_macro_alfred_e2e(args)
        if args.command == "defillama-fetch":
            return _cmd_defillama_fetch(args)
        if args.command == "defillama-raw-to-bronze":
            return _cmd_defillama_raw_to_bronze(args)
        if args.command == "defillama-e2e":
            return _cmd_defillama_e2e(args)
        if args.command == "yfinance-fetch":
            return _cmd_yfinance_fetch(args)
        if args.command == "yfinance-raw-to-bronze":
            return _cmd_yfinance_raw_to_bronze(args)
        if args.command == "yfinance-e2e":
            return _cmd_yfinance_e2e(args)
        if args.command == "dune-fetch":
            return _cmd_dune_fetch(args)
        if args.command == "dune-raw-to-bronze":
            return _cmd_dune_raw_to_bronze(args)
        if args.command == "dune-silver-merge":
            return _cmd_dune_silver_merge(args)
        if args.command == "defillama-silver-merge":
            return _cmd_defillama_silver_merge(args)
        if args.command == "yfinance-silver-merge":
            return _cmd_yfinance_silver_merge(args)
        if args.command == "deribit-fetch":
            return _cmd_deribit_fetch(args)
        if args.command == "deribit-raw-to-bronze":
            return _cmd_deribit_raw_to_bronze(args)
        if args.command == "deribit-e2e":
            return _cmd_deribit_e2e(args)
        if args.command == "deribit-silver-context":
            return _cmd_deribit_silver_context(args)
        if args.command == "deribit-silver-merge":
            return _cmd_deribit_silver_merge(args)
        if args.command == "deribit-options-history-fetch":
            return _cmd_deribit_options_history_fetch(args)
        if args.command == "deribit-options-history-to-bronze":
            return _cmd_deribit_options_history_to_bronze(args)
        if args.command == "collection-completeness-audit":
            return _cmd_collection_completeness_audit(args)
        if args.command == "deribit-options-history-features":
            return _cmd_deribit_options_history_features(args)
        if args.command == "deribit-options-history-simple-silver":
            return _cmd_deribit_options_history_simple_silver(args)
        if args.command == "deribit-options-history-silver-merge":
            return _cmd_deribit_options_history_silver_merge(args)
        if args.command == "deribit-options-silver-merge":
            return _cmd_deribit_options_silver_merge(args)
        if args.command == "silver-global-export":
            return _cmd_silver_global_export(args)
        if args.command == "gold-final-multisource-clean":
            return _cmd_gold_final_multisource_clean(args)
        if args.command == "feature-registry-audit":
            return _cmd_feature_registry_audit(args)
        parser.error(f"Commande inconnue: {args.command}")
        return 2
    except BinancePipelineError as exc:
        print(json.dumps({"status": "error", **exc.to_dict()}, ensure_ascii=False, indent=2))
        return 1
    except SilverMergeError as exc:
        print(json.dumps({"status": "error", "error_type": "SilverMergeError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except MacroFredError as exc:
        print(json.dumps({"status": "error", "error_type": "MacroFredError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except YFinanceBronzeError as exc:
        print(json.dumps({"status": "error", "error_type": "YFinanceBronzeError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DeribitError as exc:
        print(json.dumps({"status": "error", "error_type": "DeribitError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DeribitOptionsHistoryError as exc:
        print(json.dumps({"status": "error", "error_type": "DeribitOptionsHistoryError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DeribitSilverMergeError as exc:
        print(json.dumps({"status": "error", "error_type": "DeribitSilverMergeError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DefiLlamaError as exc:
        print(json.dumps({"status": "error", "error_type": "DefiLlamaError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DefiLlamaSilverError as exc:
        print(json.dumps({"status": "error", "error_type": "DefiLlamaSilverError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except YFinanceSilverError as exc:
        print(json.dumps({"status": "error", "error_type": "YFinanceSilverError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except DuneSilverError as exc:
        print(json.dumps({"status": "error", "error_type": "DuneSilverError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except (DuneFetchError, DuneBronzeError, DuneConfigError, DuneCostGuardError) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__, "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except FeatureRegistryPolicyError as exc:
        print(json.dumps({"status": "error", "error_type": "FeatureRegistryPolicyError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 2
    except FileNotFoundError as exc:
        print(json.dumps({"status": "error", "error_type": "FileNotFoundError", "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    except Exception as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__, "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1


def _cmd_deribit_fetch(args: argparse.Namespace) -> int:
    result = fetch_deribit_dataset(
        args.dataset,
        currency=args.currency,
        raw_root=args.raw_root,
        max_instruments=args.max_instruments,
        expired=args.expired,
        depth=args.depth,
        timeout=args.timeout,
        overwrite=args.overwrite,
        date_token=args.date_token,
        sleep_sec=args.sleep_sec,
    )
    print(json.dumps({"status": "ok" if result.status != "partial" else "partial", "command": "deribit-fetch", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0 if result.status in {"ok", "skipped_exists"} else BATCH_EXIT_CODE_PARTIAL


def _cmd_deribit_raw_to_bronze(args: argparse.Namespace) -> int:
    results = write_deribit_bronze(
        args.raw_paths,
        bronze_root=args.bronze_root,
        date_token=args.date_token,
        overwrite=args.overwrite,
        fail_on_qa_error=args.fail_on_qa_error,
    )
    print(json.dumps({"status": "ok", "command": "deribit-raw-to-bronze", "results": [r.to_dict() for r in results]}, ensure_ascii=False, indent=2))
    return 0


def _cmd_deribit_e2e(args: argparse.Namespace) -> int:
    result = run_deribit_e2e(
        datasets=args.datasets,
        currency=args.currency,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        max_instruments=args.max_instruments,
        expired=args.expired,
        depth=args.depth,
        timeout=args.timeout,
        overwrite=args.overwrite,
        date_token=args.date_token,
        sleep_sec=args.sleep_sec,
        fail_on_qa_error=args.fail_on_qa_error,
    )
    print(json.dumps({"command": "deribit-e2e", **result}, ensure_ascii=False, indent=2))
    return 0 if result.get("status") == "ok" else BATCH_EXIT_CODE_PARTIAL


def _cmd_deribit_silver_context(args: argparse.Namespace) -> int:
    result = build_deribit_silver_context(
        currency=args.currency,
        bronze_root=args.bronze_root,
        output_root=args.output_root,
        date_token=args.date_token,
        futures_paths=args.futures_paths,
        options_paths=args.options_paths,
        overwrite=args.overwrite,
        fail_on_qa_error=args.fail_on_qa_error,
    )
    print(json.dumps({"status": "ok", "command": "deribit-silver-context", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_deribit_silver_merge(args: argparse.Namespace) -> int:
    engine = DeribitSilverContextIntegrator(
        binance_silver_root=args.binance_silver_root,
        deribit_silver_root=args.deribit_silver_root,
        output_root=args.output_root,
    )
    result = engine.merge_symbol_period(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        currency=args.currency,
        tolerance=args.tolerance,
        deribit_context_date_token=args.deribit_context_date_token,
        allow_forward_debug=bool(getattr(args, "allow_forward_debug", False)),
        overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
        reuse_silver=bool(getattr(args, "reuse_silver", False)),
    )
    print(json.dumps({"status": "ok", "command": "deribit-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_macro_alfred_fetch(args: argparse.Namespace) -> int:
    results = fetch_many_alfred_series(
        args.series,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        api_key=args.api_key,
        realtime_start=args.realtime_start,
        realtime_end=args.realtime_end,
        frequency=args.frequency,
        units=args.units,
        timeout=args.timeout,
        overwrite=args.overwrite,
        output_type=args.output_type,
        vintage_dates=args.vintage_dates,
    )
    print(json.dumps({"status": "ok", "dataset": "macroALFRED", "items": [r.to_dict() for r in results]}, ensure_ascii=False, indent=2))
    return 0


def _cmd_macro_alfred_to_bronze(args: argparse.Namespace) -> int:
    result = write_alfred_bronze(args.raw_paths, bronze_root=args.bronze_root, date_token=args.date_token, overwrite=args.overwrite)
    print(json.dumps({"status": "ok", **result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_macro_alfred_e2e(args: argparse.Namespace) -> int:
    fetch_results = fetch_many_alfred_series(
        args.series,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        api_key=args.api_key,
        realtime_start=args.realtime_start,
        realtime_end=args.realtime_end,
        frequency=args.frequency,
        units=args.units,
        timeout=args.timeout,
        overwrite=args.overwrite,
        output_type=args.output_type,
        vintage_dates=args.vintage_dates,
    )
    bronze_result = write_alfred_bronze([r.raw_path for r in fetch_results], bronze_root=args.bronze_root, date_token=args.date_token, overwrite=args.overwrite)
    print(json.dumps({"status": "ok", "fetch": [r.to_dict() for r in fetch_results], "bronze": bronze_result.to_dict()}, ensure_ascii=False, indent=2))
    return 0

def _cmd_macro_fred_fetch(args: argparse.Namespace) -> int:
    results = fetch_many_fred_series(
        args.series,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        api_key=args.api_key,
        realtime_start=args.realtime_start,
        realtime_end=args.realtime_end,
        frequency=args.frequency,
        units=args.units,
        timeout=args.timeout,
        overwrite=args.overwrite,
    )
    print(json.dumps({"status": "ok", "items": [r.to_dict() for r in results]}, ensure_ascii=False, indent=2))
    return 0


def _cmd_macro_fred_to_bronze(args: argparse.Namespace) -> int:
    result = write_fred_bronze(args.raw_paths, bronze_root=args.bronze_root, date_token=args.date_token, overwrite=args.overwrite)
    print(json.dumps({"status": "ok", **result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_macro_fred_e2e(args: argparse.Namespace) -> int:
    fetch_results = fetch_many_fred_series(
        args.series,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        api_key=args.api_key,
        realtime_start=args.realtime_start,
        realtime_end=args.realtime_end,
        frequency=args.frequency,
        units=args.units,
        timeout=args.timeout,
        overwrite=args.overwrite,
    )
    bronze_result = write_fred_bronze(
        [r.raw_path for r in fetch_results],
        bronze_root=args.bronze_root,
        date_token=args.date_token,
        overwrite=args.overwrite,
    )
    print(json.dumps({"status": "ok", "fetch": [r.to_dict() for r in fetch_results], "bronze": bronze_result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_cm_snapshot_multi_contract(args: argparse.Namespace) -> int:
    execution = run_cm_snapshot_multicontract(
        asset_root=args.asset_root,
        dataset=args.dataset,
        start=args.start,
        end=args.end,
        out_dir=args.out_dir,
        granularity=args.granularity,
        bar_size=args.bar_size,
        contract_scope=args.contract_scope,
        explicit_contracts=args.contracts,
        raw_root=args.raw_root,
        overwrite=args.overwrite,
        timeout=args.timeout,
        max_retries=args.max_retries,
        retry_backoff_sec=args.retry_backoff_sec,
        workers=args.workers,
        bronze_root=getattr(args, 'bronze_root', None),
    )
    print(json.dumps(execution.to_dict(), ensure_ascii=False, indent=2))
    return 0


def _cmd_binance_fetch(args: argparse.Namespace) -> int:
    start = parse_date(args.start)
    end = parse_date(args.end)
    items = build_items(dataset=args.dataset, symbol=args.symbol, start=start, end=end, granularity=args.granularity, interval=args.interval)
    downloader = BinanceVisionDownloader(raw_root=Path(args.raw_root), timeout=args.timeout, max_retries=args.max_retries, retry_backoff_sec=args.retry_backoff_sec)

    results = []
    downloaded = skipped = missing = errors = 0
    for result in downloader.download_items(items, overwrite=args.overwrite, workers=args.workers):
        results.append(result)
        status = result.get("status")
        if status == "downloaded":
            downloaded += 1
        elif status == "skipped_exists":
            skipped += 1
        elif status == "missing":
            missing += 1
        elif status in {"error", "error_existing_invalid"}:
            errors += 1

    payload: dict[str, Any] = {
        "status": "ok" if errors == 0 else "partial",
        "command": "binance-fetch",
        "dataset": args.dataset,
        "symbol": args.symbol.upper(),
        "granularity": args.granularity,
        "interval": args.interval,
        "start": args.start,
        "end": args.end,
        "raw_root": args.raw_root,
        "summary": {"item_count": len(items), "downloaded": downloaded, "skipped_exists": skipped, "missing": missing, "errors": errors},
        "results": results,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if errors == 0 else BATCH_EXIT_CODE_PARTIAL


def _cmd_binance_raw_to_bronze(args: argparse.Namespace) -> int:
    normalize_and_validate_batch_item({
        "zip_path": args.zip_path,
        "dataset": args.dataset,
        "symbol": args.symbol,
        "date_token": args.date_token,
        "interval": args.interval,
    })
    result = process_raw_zip_to_bronze(
        zip_path=args.zip_path,
        dataset=args.dataset,
        symbol=args.symbol,
        date_token=args.date_token,
        interval=args.interval,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
        fail_on_qa_error=args.fail_on_qa_error,
        min_rows=args.min_rows,
        null_threshold_critical=args.null_threshold_critical,
        null_threshold_warning=args.null_threshold_warning,
        workers=getattr(args, "workers", 1),
        parser_engine=getattr(args, "parser_engine", "auto"),
        bronze_validation_mode=getattr(args, "bronze_validation_mode", "fast"),
        bronze_compute_file_hash=bool(getattr(args, "bronze_compute_file_hash", False)),
        bookticker_streaming=bool(getattr(args, "bookticker_streaming", False)),
        bookticker_chunk_rows=int(getattr(args, "bookticker_chunk_rows", 500000)),
        bookticker_bar_interval=getattr(args, "bookticker_bar_interval", None),
        bookticker_fast=bool(getattr(args, "bookticker_fast", False)),
        bookticker_compute_std=not bool(getattr(args, "bookticker_no_std", False)),
    )
    print(json.dumps({"status": "ok", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_binance_batch_raw_to_bronze(args: argparse.Namespace) -> int:
    items = _load_batch_items(Path(args.items_json))
    execution = process_many_raw_zips_to_bronze(
        items=items,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
        fail_on_qa_error=args.fail_on_qa_error,
        min_rows=args.min_rows,
        null_threshold_critical=args.null_threshold_critical,
        null_threshold_warning=args.null_threshold_warning,
        parser_engine=getattr(args, "parser_engine", "auto"),
        bronze_validation_mode=getattr(args, "bronze_validation_mode", "fast"),
        bronze_compute_file_hash=bool(getattr(args, "bronze_compute_file_hash", False)),
        bookticker_streaming=bool(getattr(args, "bookticker_streaming", False)),
        bookticker_chunk_rows=int(getattr(args, "bookticker_chunk_rows", 500000)),
        bookticker_bar_interval=getattr(args, "interval", None),
        bookticker_fast=bool(getattr(args, "bookticker_fast", False)),
        bookticker_compute_std=not bool(getattr(args, "bookticker_no_std", False)),
    )
    payload = _build_batch_payload(execution)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if execution.status == "ok" else BATCH_EXIT_CODE_PARTIAL


def _cmd_binance_auto_raw_to_bronze(args: argparse.Namespace) -> int:
    items = build_batch_items_from_raw_root(
        raw_root=args.raw_root,
        dataset=args.dataset,
        symbol=args.symbol,
        interval=args.interval,
    )
    execution = process_many_raw_zips_to_bronze(
        items=items,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
        fail_on_qa_error=args.fail_on_qa_error,
        min_rows=args.min_rows,
        null_threshold_critical=args.null_threshold_critical,
        null_threshold_warning=args.null_threshold_warning,
        workers=getattr(args, "workers", 1),
        parser_engine=getattr(args, "parser_engine", "auto"),
        bronze_validation_mode=getattr(args, "bronze_validation_mode", "fast"),
        bronze_compute_file_hash=bool(getattr(args, "bronze_compute_file_hash", False)),
        bookticker_streaming=bool(getattr(args, "bookticker_streaming", False)),
        bookticker_chunk_rows=int(getattr(args, "bookticker_chunk_rows", 500000)),
        bookticker_bar_interval=getattr(args, "interval", None),
        bookticker_fast=bool(getattr(args, "bookticker_fast", False)),
        bookticker_compute_std=not bool(getattr(args, "bookticker_no_std", False)),
    )
    payload = _build_batch_payload(execution)
    payload["command"] = "binance-auto-raw-to-bronze"
    payload["raw_root"] = args.raw_root
    payload["bronze_root"] = args.bronze_root
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if execution.status == "ok" else BATCH_EXIT_CODE_PARTIAL


def _cmd_silver_merge(args: argparse.Namespace) -> int:
    engine = SilverMergeEngine(
        bronze_root=args.bronze_root,
        silver_root=args.silver_root,
        parquet_engine=args.parquet_engine,
        aggtrades_engine=args.aggtrades_engine,
    )
    result = engine.merge_symbol_period(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        overwrite=args.overwrite,
        metrics_tolerance=args.metrics_tolerance,
        funding_tolerance=args.funding_tolerance,
        fail_on_qa_error=args.fail_on_qa_error,
        qa_min_rows=args.qa_min_rows,
        qa_base_null_threshold_error=args.qa_base_null_threshold_error,
        qa_derived_null_threshold_warning=args.qa_derived_null_threshold_warning,
        qa_metrics_coverage_warning=args.qa_metrics_coverage_warning,
        qa_funding_coverage_warning=args.qa_funding_coverage_warning,
        qa_policy_name=args.qa_policy,
        pit_as_of_time=args.pit_as_of_time,
        metrics_publication_lag=args.metrics_publication_lag,
        funding_publication_lag=args.funding_publication_lag,
        snapshot_asset_root=getattr(args, 'snapshot_asset_root', None),
        macro_series=getattr(args, 'macro_series', None),
        macro_tolerance=getattr(args, 'macro_tolerance', '370D'),
        macro_dataset=getattr(args, 'macro_dataset', 'auto'),
        macro_publication_lag=getattr(args, 'macro_publication_lag', '1D'),
        strict_feature_availability=bool(getattr(args, 'strict_feature_availability', False)),
        bar_publication_lag=getattr(args, 'bar_publication_lag', '0s'),
        requested_datasets=getattr(args, 'datasets', None),
    )
    print(json.dumps({"status": "ok", "command": "silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _load_batch_items(items_path: Path) -> list[dict[str, Any]]:
    if not items_path.exists():
        raise FileNotFoundError(f"Fichier introuvable: {items_path}")
    with items_path.open("r", encoding="utf-8") as f:
        items = json.load(f)
    if not isinstance(items, list):
        raise ValueError("Le fichier JSON doit contenir une liste d'items.")
    normalized_items: list[dict[str, Any]] = []
    for idx, item in enumerate(items):
        normalized_items.append(_validate_batch_item_schema(item, idx))
    return normalized_items


def _validate_batch_item_schema(item: Any, idx: int) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise ValueError(f"Item batch invalide à l'index {idx}: dict attendu.")
    if "zip_path" not in item or item["zip_path"] in (None, ""):
        raise ValueError(f"Item batch invalide à l'index {idx}: champ requis manquant ['zip_path'].")
    try:
        return normalize_and_validate_batch_item(item)
    except BinancePipelineError as exc:
        raise ValueError(f"Item batch invalide à l'index {idx}: {exc}") from exc




def _cmd_init_config(args: argparse.Namespace) -> int:
    dest = Path(args.output)
    existed_before = dest.exists()
    created = init_config(dest, force=args.force)
    print(json.dumps({
        "status": "ok",
        "command": "init-config",
        "config_path": str(created),
        "created": not existed_before or bool(args.force),
        "message": "Fichier de configuration prêt à être édité."
    }, ensure_ascii=False, indent=2))
    return 0

def _cmd_full_pipeline(args: argparse.Namespace) -> int:
    config_path, created = ensure_config(args.config)
    cfg = load_config(config_path)
    log_dir = cfg.get("paths", {}).get("logs", "logs")
    log_path = setup_logging(log_dir)
    result = run_full_pipeline(cfg, config_path=str(config_path))
    payload = {"status": "ok", "command": "full-pipeline", "log_path": str(log_path), "result": result.to_dict()}
    if created:
        payload["config_initialized"] = True
        payload["config_path"] = str(config_path)
        payload["message"] = "Fichier de configuration créé automatiquement depuis le modèle."
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if bool(getattr(args, "enforce_feature_registry", False)) and not result.strict_pass:
        return 2
    return 0


def _cmd_binance_e2e(args: argparse.Namespace) -> int:
    cfg = {
        "project": {"name": f"{str(args.symbol).lower()}_e2e"},
        "data": {
            "dataset": "klines",
            "datasets": args.datasets,
            "symbol": str(args.symbol).upper(),
            "interval": args.interval,
            "start": args.start,
            "end": args.end,
        },
        "paths": {
            "raw": args.raw_root,
            "bronze": args.bronze_root,
            "silver": args.silver_root,
            "logs": args.logs_root,
        },
        "execution": {
            "overwrite": bool(args.overwrite),
            "fail_on_qa_error": bool(args.fail_on_qa_error),
            "timeout": float(args.timeout),
            "max_retries": int(args.max_retries),
            "retry_backoff_sec": float(args.retry_backoff_sec),
            "fetch_workers": int(getattr(args, "fetch_workers", 1)),
            "bronze_workers": int(getattr(args, "bronze_workers", 1)),
            "parser_engine": getattr(args, "parser_engine", "auto"),
            "bronze_validation_mode": getattr(args, "bronze_validation_mode", "fast"),
            "bronze_compute_file_hash": bool(getattr(args, "bronze_compute_file_hash", False)),
            "bookticker_streaming": bool(getattr(args, "bookticker_streaming", False)),
            "bookticker_direct_bronze": bool(getattr(args, "bookticker_direct_bronze", False)),
            "bookticker_chunk_rows": int(getattr(args, "bookticker_chunk_rows", 500000)),
            "bookticker_fast": bool(getattr(args, "bookticker_fast", False)),
            "bookticker_compute_std": not bool(getattr(args, "bookticker_no_std", False)),
            "bookticker_engine": getattr(args, "bookticker_engine", "auto"),
            "reuse_raw": bool(getattr(args, "reuse_raw", False)),
            "reuse_raw_mode": getattr(args, "reuse_raw_mode", "fast"),
            "reuse_bronze": bool(getattr(args, "reuse_bronze", False)),
            "reuse_silver": bool(getattr(args, "reuse_silver", False)),
            "retention_mode": getattr(args, "retention_mode", "keep_all"),
            "max_memory_percent": float(getattr(args, "max_memory_percent", 88.0) or 0.0),
        },
        "raw_qa": {
            "min_rows": int(args.min_rows),
            "null_threshold_critical": float(args.null_threshold_critical),
            "null_threshold_warning": float(args.null_threshold_warning),
        },
        "silver": {
            "metrics_tolerance": args.metrics_tolerance,
            "funding_tolerance": args.funding_tolerance,
            "qa_min_rows": int(args.qa_min_rows),
            "qa_base_null_threshold_error": float(args.qa_base_null_threshold_error),
            "qa_derived_null_threshold_warning": float(args.qa_derived_null_threshold_warning),
            "qa_metrics_coverage_warning": float(args.qa_metrics_coverage_warning),
            "qa_funding_coverage_warning": float(args.qa_funding_coverage_warning),
            "qa_policy": args.qa_policy,
            "parquet_engine": getattr(args, "parquet_engine", "auto"),
            "aggtrades_engine": getattr(args, "aggtrades_engine", "auto"),
            "single_output": bool(getattr(args, "single_silver_output", False)),
            "snapshot_asset_root": getattr(args, "snapshot_asset_root", None),
            "strict_feature_availability": bool(getattr(args, "strict_feature_availability", False)),
            "bar_publication_lag": getattr(args, "bar_publication_lag", "0s"),
        },
        "pit": {
            "as_of_time": args.pit_as_of_time,
            "metrics_publication_lag": args.metrics_publication_lag,
            "funding_publication_lag": args.funding_publication_lag,
        },
    }
    log_path = setup_logging(cfg["paths"]["logs"])
    result = run_full_pipeline(cfg, config_path="<binance-e2e>")
    print(json.dumps({"status": "ok", "command": "binance-e2e", "log_path": str(log_path), "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _macro_date_tokens_for_period(start: str, end: str) -> list[str]:
    start_date = parse_date(start)
    end_date = parse_date(end)
    tokens: list[str] = []
    year = start_date.year
    month = start_date.month
    while (year, month) <= (end_date.year, end_date.month):
        tokens.append(f"{year:04d}-{month:02d}")
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return tokens


def _default_macro_start(start: str) -> str:
    return (parse_date(start) - timedelta(days=400)).isoformat()



# Séries pour lesquelles ALFRED apporte une vraie valeur PIT via vintages/révisions.
# Les séries daily/marché sont volontairement routées vers FRED classique avec
# convention published_at = observation_date + macro_publication_lag.
DEFAULT_ALFRED_ROUTE_SERIES = set(REVISION_SENSITIVE_SERIES)


def _dedupe_series(series: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in series or []:
        sid = str(item).strip().upper()
        if not sid or sid in seen:
            continue
        seen.add(sid)
        out.append(sid)
    return out


def _route_macro_series_for_source(args: argparse.Namespace) -> tuple[list[str], list[str], dict[str, str]]:
    requested = _dedupe_series(getattr(args, "macro_series", None))
    source = str(getattr(args, "macro_source", "ALFRED")).upper()
    allow_fred_revised_proxy = bool(getattr(args, "allow_fred_revised_proxy", False))

    def _guard_fred_revised(series: list[str]) -> None:
        risky = sorted(set(series).intersection(DEFAULT_ALFRED_ROUTE_SERIES))
        if risky and not allow_fred_revised_proxy:
            raise MacroFredError(
                "Anti-lookahead strict macro: séries révisables demandées via FRED current/revised "
                f"{risky}. Utilise --macro-source ALFRED/AUTO ou ajoute explicitement "
                "--allow-fred-revised-proxy pour un mode non strict/debug."
            )

    if source == "ALFRED":
        return requested, [], {sid: "ALFRED" for sid in requested}
    if source == "FRED":
        _guard_fred_revised(requested)
        return [], requested, {sid: "FRED" for sid in requested}

    explicit_alfred = _dedupe_series(getattr(args, "macro_alfred_series", None))
    explicit_fred = _dedupe_series(getattr(args, "macro_fred_series", None))
    if explicit_alfred or explicit_fred:
        overlap = sorted(set(explicit_alfred).intersection(explicit_fred))
        if overlap:
            raise MacroFredError(f"Séries macro déclarées à la fois ALFRED et FRED: {overlap}")
        _guard_fred_revised(explicit_fred)
        routed = {sid: "ALFRED" for sid in explicit_alfred}
        routed.update({sid: "FRED" for sid in explicit_fred})
        missing = [sid for sid in requested if sid not in routed]
        for sid in missing:
            routed[sid] = "ALFRED" if sid in DEFAULT_ALFRED_ROUTE_SERIES else "FRED"
        ordered = requested or _dedupe_series(explicit_alfred + explicit_fred)
        alfred = [sid for sid in ordered if routed.get(sid) == "ALFRED"]
        fred = [sid for sid in ordered if routed.get(sid) == "FRED"]
        return _dedupe_series(alfred), _dedupe_series(fred), routed

    alfred = [sid for sid in requested if sid in DEFAULT_ALFRED_ROUTE_SERIES]
    fred = [sid for sid in requested if sid not in DEFAULT_ALFRED_ROUTE_SERIES]
    routed = {sid: ("ALFRED" if sid in DEFAULT_ALFRED_ROUTE_SERIES else "FRED") for sid in requested}
    return alfred, fred, routed

def _cmd_binance_macro_e2e(args: argparse.Namespace) -> int:
    macro_start = args.macro_start or _default_macro_start(args.start)
    macro_end = args.macro_end or args.end
    macro_source = str(args.macro_source).upper()
    macro_date_tokens = _macro_date_tokens_for_period(args.start, args.end)
    alfred_series, fred_series, routing = _route_macro_series_for_source(args)

    routed_series = _dedupe_series(alfred_series + fred_series)
    macro_fetch: list[Any] = []
    macro_bronze_results: list[dict[str, Any]] = []

    if alfred_series:
        alfred_fetch = fetch_many_alfred_series(
            alfred_series,
            start=macro_start,
            end=macro_end,
            raw_root=args.raw_root,
            api_key=args.api_key,
            realtime_start=args.macro_realtime_start,
            realtime_end=args.macro_realtime_end,
            timeout=args.timeout,
            overwrite=args.overwrite,
            output_type=args.macro_output_type,
        )
        macro_fetch.extend(alfred_fetch)
        macro_bronze_results.extend([
            write_alfred_bronze([r.raw_path for r in alfred_fetch], bronze_root=args.bronze_root, date_token=dt, overwrite=args.overwrite).to_dict()
            for dt in macro_date_tokens
        ])

    if fred_series:
        fred_fetch = fetch_many_fred_series(
            fred_series,
            start=macro_start,
            end=macro_end,
            raw_root=args.raw_root,
            api_key=args.api_key,
            realtime_start=None,
            realtime_end=None,
            timeout=args.timeout,
            overwrite=args.overwrite,
        )
        macro_fetch.extend(fred_fetch)
        macro_bronze_results.extend([
            write_fred_bronze([r.raw_path for r in fred_fetch], bronze_root=args.bronze_root, date_token=dt, overwrite=args.overwrite).to_dict()
            for dt in macro_date_tokens
        ])

    if macro_source == "AUTO":
        macro_dataset = "auto"
    elif macro_source == "ALFRED":
        macro_dataset = "macroALFRED"
    else:
        macro_dataset = "macroFRED"

    cfg = {
        "project": {"name": f"{str(args.symbol).lower()}_macro_e2e"},
        "data": {
            "dataset": "klines",
            "datasets": args.datasets,
            "symbol": str(args.symbol).upper(),
            "interval": args.interval,
            "start": args.start,
            "end": args.end,
        },
        "paths": {"raw": args.raw_root, "bronze": args.bronze_root, "silver": args.silver_root, "logs": args.logs_root},
        "execution": {
            "overwrite": bool(args.overwrite),
            "fail_on_qa_error": bool(args.fail_on_qa_error),
            "timeout": float(args.timeout),
            "max_retries": int(args.max_retries),
            "retry_backoff_sec": float(args.retry_backoff_sec),
            "fetch_workers": int(args.fetch_workers),
            "bronze_workers": int(args.bronze_workers),
            "parser_engine": args.parser_engine,
            "bronze_validation_mode": args.bronze_validation_mode,
            "bookticker_streaming": bool(getattr(args, "bookticker_streaming", False)),
            "bookticker_direct_bronze": bool(getattr(args, "bookticker_direct_bronze", False)),
            "bookticker_chunk_rows": int(getattr(args, "bookticker_chunk_rows", 500000)),
            "bookticker_fast": bool(getattr(args, "bookticker_fast", False)),
            "bookticker_compute_std": not bool(getattr(args, "bookticker_no_std", False)),
            "bookticker_engine": getattr(args, "bookticker_engine", "auto"),
            "reuse_raw": bool(getattr(args, "reuse_raw", False)),
            "reuse_raw_mode": getattr(args, "reuse_raw_mode", "fast"),
            "reuse_bronze": bool(getattr(args, "reuse_bronze", False)),
            "reuse_silver": bool(getattr(args, "reuse_silver", False)),
            "retention_mode": args.retention_mode,
            "max_memory_percent": float(getattr(args, "max_memory_percent", 88.0) or 0.0),
        },
        "raw_qa": {"min_rows": 1, "null_threshold_critical": 0.05, "null_threshold_warning": 0.01},
        "silver": {
            "metrics_tolerance": "6h",
            "funding_tolerance": "12h",
            "qa_min_rows": 10,
            "qa_base_null_threshold_error": 0.01,
            "qa_derived_null_threshold_warning": 0.25,
            "qa_metrics_coverage_warning": 0.50,
            "qa_funding_coverage_warning": 0.20,
            "qa_policy": args.qa_policy,
            "parquet_engine": args.parquet_engine,
            "aggtrades_engine": args.aggtrades_engine,
            "single_output": bool(args.single_silver_output),
            "snapshot_asset_root": args.snapshot_asset_root,
            "macro_series": routed_series,
            "macro_dataset": macro_dataset,
            "macro_tolerance": args.macro_tolerance,
            "macro_publication_lag": args.macro_publication_lag,
            "strict_feature_availability": bool(getattr(args, "strict_feature_availability", False)),
            "bar_publication_lag": getattr(args, "bar_publication_lag", "0s"),
        },
        "pit": {"as_of_time": None, "metrics_publication_lag": "0s", "funding_publication_lag": "0s"},
    }
    log_path = setup_logging(cfg["paths"]["logs"])
    result = run_full_pipeline(cfg, config_path="<binance-macro-e2e>")
    print(json.dumps({
        "status": "ok",
        "command": "binance-macro-e2e",
        "log_path": str(log_path),
        "macro": {
            "dataset": macro_dataset,
            "source_mode": macro_source,
            "routing": routing,
            "alfred_series": alfred_series,
            "fred_series": fred_series,
            "observation_start": macro_start,
            "observation_end": macro_end,
            "date_tokens_materialized": macro_date_tokens,
            "fetch": [r.to_dict() for r in macro_fetch],
            "bronze": macro_bronze_results,
            "publication_lag": args.macro_publication_lag,
            "strict_macro_pit": not bool(getattr(args, "allow_fred_revised_proxy", False)),
        },
        "result": result.to_dict(),
    }, ensure_ascii=False, indent=2))
    return 0



def _cmd_binance_macro_defillama_e2e(args: argparse.Namespace) -> int:
    """Sprint55 one-shot orchestration: Binance+Macro -> DefiLlama Bronze -> enriched Silver.

    The Binance/Macro stage intentionally reuses the existing hardened command path.
    DefiLlama is then integrated into the monthly Silver outputs with isolated output_root,
    so the original Binance/Macro Silver remains untouched.
    """
    started = time.perf_counter()
    # Stage 1: existing Binance + macro orchestration. This prints its own detailed JSON.
    rc = _cmd_binance_macro_e2e(args)
    if rc != 0:
        return rc

    # Stage 2: DefiLlama fetch + bronze with non-fatal paid API skips by default.
    defi_started = time.perf_counter()
    defi_result = run_defillama_e2e(
        datasets=args.defillama_datasets,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        timeout=args.timeout,
        overwrite=args.overwrite,
        workers=args.defillama_workers,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
        skip_paid_api=not bool(getattr(args, "fail_on_paid_api_required", False)),
    )

    # Stage 3: monthly Silver enrichments.
    engine = DefiLlamaSilverIntegrator(
        binance_silver_root=args.silver_root,
        defillama_bronze_root=args.bronze_root,
        output_root=args.output_root,
    )
    silver_results = []
    merge_started = time.perf_counter()
    for dt in _macro_date_tokens_for_period(args.start, args.end):
        res = engine.merge_symbol_period(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            datasets=defi_result.get("active_datasets") or args.defillama_datasets,
            overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
            publication_lag=args.defillama_publication_lag,
            availability_mode=args.availability_mode,
            feature_mode=args.feature_mode,
        )
        silver_results.append(res.to_dict())

    total = time.perf_counter() - started
    print(json.dumps({
        "status": "ok",
        "command": "binance-macro-defillama-e2e",
        "time_contract": "[start, end)",
        "symbol": str(args.symbol).upper(),
        "interval": args.interval,
        "binance_datasets": args.datasets,
        "macro_series": args.macro_series,
        "defillama_requested_datasets": args.defillama_datasets,
        "defillama_active_datasets": defi_result.get("active_datasets"),
        "defillama_skipped_datasets": defi_result.get("skipped_datasets"),
        "defillama": defi_result,
        "silver_enriched_results": silver_results,
        "reuse": {
            "raw": bool(getattr(args, "reuse_raw", False)),
            "bronze": bool(getattr(args, "reuse_bronze", False)),
            "silver": bool(getattr(args, "reuse_silver", False)),
        },
        "performance": {
            "total_duration_sec": round(total, 6),
            "defillama_e2e_duration_sec": round(time.perf_counter() - defi_started, 6),
            "defillama_silver_merge_duration_sec": round(time.perf_counter() - merge_started, 6),
        },
    }, ensure_ascii=False, indent=2))
    return 0


def _existing_silver_date_tokens(
    silver_root: str | Path,
    symbol: str,
    interval: str,
    requested_date_tokens: list[str],
) -> tuple[list[str], list[str]]:
    """Return only date tokens that have a Binance/Macro Silver parquet on disk.

    This prevents all-in-one orchestrators from trying to enrich a month that was
    materialized by macro calendars but not produced by the crypto Silver layer
    because the user provided an exclusive end date at the first day of the next
    month, e.g. end=2024-03-01.
    """
    root = Path(silver_root)
    symbol_norm = str(symbol).upper()
    existing: list[str] = []
    skipped: list[str] = []

    for dt in requested_date_tokens:
        try:
            year, month = str(dt).split("-", 1)
        except ValueError:
            skipped.append(str(dt))
            continue

        candidates = [
            root / symbol_norm / interval / year / month / f"silver_merged_{symbol_norm}_{interval}_{dt}.parquet",
            root / symbol_norm / interval / year / month / f"silver_defillama_merged_{symbol_norm}_{interval}_{dt}.parquet",
            root / symbol_norm / interval / year / month / f"silver_yfinance_merged_{symbol_norm}_{interval}_{dt}.parquet",
            root / symbol_norm / interval / year / month / f"silver_dune_merged_{symbol_norm}_{interval}_{dt}.parquet",
            root / symbol_norm / interval / year / month / f"silver_deribit_merged_{symbol_norm}_{interval}_{dt}.parquet",
        ]
        if any(path.exists() for path in candidates):
            existing.append(str(dt))
        else:
            skipped.append(str(dt))

    return existing, skipped


def _cmd_binance_macro_defillama_yfinance_e2e(args: argparse.Namespace) -> int:
    """Sprint56.5 one-shot orchestration: Binance+Macro -> DefiLlama -> YFinance.

    Final output is written to args.output_root and keeps the Binance/Macro Silver and
    DefiLlama-intermediate Silver untouched for auditability.
    """
    started = time.perf_counter()

    # Stage 1: existing hardened Binance + Macro orchestration.
    rc = _cmd_binance_macro_e2e(args)
    if rc != 0:
        return rc

    # Stage 2: DefiLlama raw/bronze.
    defi_started = time.perf_counter()
    defi_result = run_defillama_e2e(
        datasets=args.defillama_datasets,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        timeout=args.timeout,
        overwrite=args.overwrite,
        workers=args.defillama_workers,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
        skip_paid_api=not bool(getattr(args, "fail_on_paid_api_required", False)),
    )

    # Stage 3: DefiLlama monthly Silver enrichment.
    # Important: macro materialization can include a trailing month for exclusive
    # end dates (for example end=2024-03-01), while Binance Silver only exists
    # for months with crypto bars. Enrich only months that actually have a base
    # Silver file to avoid false failures on empty/trailing months.
    requested_date_tokens = _macro_date_tokens_for_period(args.start, args.end)
    date_tokens, skipped_date_tokens = _existing_silver_date_tokens(
        args.silver_root,
        args.symbol,
        args.interval,
        requested_date_tokens,
    )
    if not date_tokens:
        print(json.dumps({
            "status": "error",
            "error_type": "AllInOneOrchestratorError",
            "message": "Aucun Silver Binance/Macro mensuel trouvé pour l'enrichissement DefiLlama/YFinance",
            "requested_date_tokens": requested_date_tokens,
            "searched_silver_root": args.silver_root,
        }, ensure_ascii=False, indent=2))
        return 1

    defi_engine = DefiLlamaSilverIntegrator(
        binance_silver_root=args.silver_root,
        defillama_bronze_root=args.bronze_root,
        output_root=args.defillama_output_root,
    )
    defi_silver_results = []
    defi_merge_started = time.perf_counter()
    for dt in date_tokens:
        res = defi_engine.merge_symbol_period(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            datasets=defi_result.get("active_datasets") or args.defillama_datasets,
            overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
            publication_lag=args.defillama_publication_lag,
            availability_mode=args.availability_mode,
            feature_mode=args.feature_mode,
        )
        defi_silver_results.append(res.to_dict())

    # Stage 4: YFinance raw/bronze.
    yf_started = time.perf_counter()
    yf_result = run_yfinance_e2e(
        tickers=args.yfinance_tickers,
        start=args.start,
        end=args.end,
        interval=args.yfinance_interval,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
        auto_adjust=bool(getattr(args, "yfinance_auto_adjust", False)),
        actions=bool(getattr(args, "yfinance_actions", False)),
        workers=args.yfinance_workers,
    )

    # Stage 5: YFinance monthly enrichment on top of DefiLlama-enriched Silver.
    yf_engine = YFinanceSilverIntegrator(
        binance_silver_root=args.defillama_output_root,
        yfinance_root=args.bronze_root,
        output_root=args.output_root,
    )
    yf_silver_results = []
    yf_merge_started = time.perf_counter()
    for dt in date_tokens:
        res = yf_engine.merge_symbol_period(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            tickers=args.yfinance_tickers,
            overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
            tolerance=args.yfinance_tolerance,
            publication_lag=args.yfinance_publication_lag,
            pit_as_of_time=None,
        )
        yf_silver_results.append(res.to_dict())

    gold_result = None
    gold_started = time.perf_counter()
    if not bool(getattr(args, "skip_gold_export", False)):
        gold_result = export_global_gold(
            symbol=args.symbol,
            interval=args.interval,
            start=args.start,
            end=args.end,
            silver_root=args.output_root,
            gold_root=args.gold_root,
            overwrite=bool(args.overwrite),
        ).to_dict()

    total = time.perf_counter() - started
    print(json.dumps({
        "status": "ok",
        "command": "binance-macro-defillama-yfinance-e2e",
        "time_contract": "[start, end)",
        "symbol": str(args.symbol).upper(),
        "interval": args.interval,
        "date_tokens_requested": requested_date_tokens,
        "date_tokens_enriched": date_tokens,
        "date_tokens_skipped_no_base_silver": skipped_date_tokens,
        "paths": {
            "raw_root": args.raw_root,
            "bronze_root": args.bronze_root,
            "binance_macro_silver_root": args.silver_root,
            "defillama_intermediate_silver_root": args.defillama_output_root,
            "final_silver_root": args.output_root,
            "gold_root": args.gold_root,
        },
        "binance_datasets": args.datasets,
        "macro_series": args.macro_series,
        "defillama_requested_datasets": args.defillama_datasets,
        "defillama_active_datasets": defi_result.get("active_datasets"),
        "defillama_skipped_datasets": defi_result.get("skipped_datasets"),
        "yfinance_tickers": args.yfinance_tickers,
        "defillama": defi_result,
        "yfinance": yf_result,
        "defillama_silver_results": defi_silver_results,
        "final_yfinance_silver_results": yf_silver_results,
        "gold_global_export": gold_result,
        "governance": {
            "silver_partitioning": "monthly_by_year_month",
            "global_export_layer": "gold",
            "warmup_policy": "warmup_v1 stored in Gold manifest and source manifests",
            "nan_policy": "nan_policy_v1 stored in Gold manifest and docs/governance/nan_policy.yml",
            "yfinance_calendar_semantics": "calendar_semantics_v1 stored in manifests",
        },
        "causality": {
            "defillama_publication_lag": args.defillama_publication_lag,
            "yfinance_publication_lag": args.yfinance_publication_lag,
            "yfinance_tolerance": args.yfinance_tolerance,
            "merge_direction": "backward_asof_only",
        },
        "reuse": {
            "raw": bool(getattr(args, "reuse_raw", False)),
            "bronze": bool(getattr(args, "reuse_bronze", False)),
            "silver": bool(getattr(args, "reuse_silver", False)),
        },
        "performance": {
            "total_duration_sec": round(total, 6),
            "defillama_e2e_duration_sec": round(time.perf_counter() - defi_started, 6),
            "defillama_silver_merge_duration_sec": round(yf_started - defi_merge_started, 6),
            "yfinance_e2e_duration_sec": round(time.perf_counter() - yf_started, 6),
            "yfinance_silver_merge_duration_sec": round(gold_started - yf_merge_started, 6),
            "gold_global_export_duration_sec": round(time.perf_counter() - gold_started, 6),
        },
    }, ensure_ascii=False, indent=2, default=str))
    return 0


def _ensure_sprint62_yfinance_defaults(ns: argparse.Namespace) -> argparse.Namespace:
    """Populate attributes expected by the Sprint56.5 orchestrator.

    The Sprint62 parser intentionally exposes a focused surface, but the reused
    Sprint56.5 implementation expects the full all-in-one namespace.
    """
    defaults: dict[str, Any] = {
        "macro_alfred_series": None,
        "macro_fred_series": None,
        "allow_fred_revised_proxy": False,
        "macro_start": None,
        "macro_end": None,
        "macro_realtime_start": "1776-07-04",
        "macro_realtime_end": "9999-12-31",
        "macro_output_type": "2",
        "logs_root": "logs",
        "max_retries": 3,
        "retry_backoff_sec": 2.0,
        "fail_on_paid_api_required": False,
        "fail_on_qa_error": True,
        "qa_policy": "degraded_allowed",
        "single_silver_output": False,
        "retention_mode": "keep_all",
        "max_memory_percent": 88.0,
        "snapshot_asset_root": None,
    }
    for key, value in defaults.items():
        if not hasattr(ns, key):
            setattr(ns, key, value)
    return ns


def _cmd_binance_macro_defillama_yfinance_dune_e2e(args: argparse.Namespace) -> int:
    """Sprint62 one-shot orchestration: Binance + Macro + DefiLlama + YFinance + Dune.

    Dune is intentionally appended as the final enrichment layer so the final
    parquet contains all sources aligned on the existing Silver 1h timeline.
    Dune API execution remains protected by Sprint61 credit guardrails.
    """
    started = time.perf_counter()

    # Cost plan mode must not accidentally execute Binance/FRED/YFinance/Dune.
    if bool(getattr(args, "dry_run_cost_plan", False)):
        plan = fetch_many_dune_metrics(
            metrics=args.dune_metrics,
            start=args.start,
            end=args.end,
            config_path=args.dune_config_path,
            raw_root=args.raw_root,
            granularity=args.dune_granularity,
            api_key=args.dune_api_key,
            overwrite=args.overwrite,
            reuse_raw=bool(getattr(args, "reuse_raw", False)),
            mode=args.dune_mode,
            timeout=args.timeout,
            poll_interval=args.dune_poll_interval,
            max_wait_sec=args.dune_max_wait_sec,
            result_limit=args.dune_result_limit,
            max_rows=args.dune_max_rows,
            dry_run_cost_plan=True,
            force_dune_execute=bool(getattr(args, "force_dune_execute", False)),
            max_dune_queries_per_run=args.max_dune_queries_per_run,
            max_dune_days_per_run=args.max_dune_days_per_run,
        )
        print(json.dumps({
            "status": "ok",
            "command": "binance-macro-defillama-yfinance-dune-e2e",
            "dry_run_cost_plan": True,
            "note": "Aucune source n'a été exécutée; plan Dune uniquement.",
            "plan": plan,
        }, ensure_ascii=False, indent=2, default=str))
        return 0

    # Stage 1-5: reuse the hardened all-in-one up to YFinance, but disable its
    # Gold export because Dune is the final Silver layer for Sprint62.
    yargs = argparse.Namespace(**vars(args))
    yargs = _ensure_sprint62_yfinance_defaults(yargs)
    yargs.output_root = args.yfinance_output_root
    yargs.skip_gold_export = True
    rc = _cmd_binance_macro_defillama_yfinance_e2e(yargs)
    if rc != 0:
        return rc

    # Recompute/resolve only months for which the YFinance-enriched base exists.
    requested_date_tokens = _macro_date_tokens_for_period(args.start, args.end)
    date_tokens, skipped_date_tokens = _existing_silver_date_tokens(
        args.yfinance_output_root,
        args.symbol,
        args.interval,
        requested_date_tokens,
    )
    if not date_tokens:
        print(json.dumps({
            "status": "error",
            "error_type": "Sprint62OrchestratorError",
            "message": "Aucun Silver Binance/Macro/DefiLlama/YFinance trouvé pour l'enrichissement Dune",
            "requested_date_tokens": requested_date_tokens,
            "searched_silver_root": args.yfinance_output_root,
        }, ensure_ascii=False, indent=2))
        return 1

    dune_fetch_started = time.perf_counter()
    dune_fetch_results = fetch_many_dune_metrics(
        metrics=args.dune_metrics,
        start=args.start,
        end=args.end,
        config_path=args.dune_config_path,
        raw_root=args.raw_root,
        granularity=args.dune_granularity,
        api_key=args.dune_api_key,
        overwrite=args.overwrite,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        mode=args.dune_mode,
        timeout=args.timeout,
        poll_interval=args.dune_poll_interval,
        max_wait_sec=args.dune_max_wait_sec,
        result_limit=args.dune_result_limit,
        max_rows=args.dune_max_rows,
        dry_run_cost_plan=False,
        force_dune_execute=bool(getattr(args, "force_dune_execute", False)),
        max_dune_queries_per_run=args.max_dune_queries_per_run,
        max_dune_days_per_run=args.max_dune_days_per_run,
    )

    dune_bronze_started = time.perf_counter()
    dune_bronze_results = write_many_dune_bronze(
        metrics=args.dune_metrics,
        start=args.start,
        end=args.end,
        config_path=args.dune_config_path,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        granularity=args.dune_granularity,
        overwrite=args.overwrite,
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
    )

    dune_merge_started = time.perf_counter()
    dune_engine = DuneSilverIntegrator(
        binance_silver_root=args.yfinance_output_root,
        dune_bronze_root=args.bronze_root,
        output_root=args.output_root,
    )
    dune_silver_results = []
    for dt in date_tokens:
        res = dune_engine.merge_symbol_period(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            metrics=args.dune_metrics,
            config_path=args.dune_config_path,
            granularity=args.dune_granularity,
            overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
            reuse_silver=bool(getattr(args, "reuse_silver", False)),
            tolerance=args.dune_tolerance,
            publication_lag=args.dune_publication_lag,
            availability_mode=args.dune_availability_mode,
            pit_as_of_time=None,
        )
        dune_silver_results.append(res.to_dict())

    gold_result = None
    gold_started = time.perf_counter()
    if not bool(getattr(args, "skip_gold_export", False)):
        gold_result = export_global_gold(
            symbol=args.symbol,
            interval=args.interval,
            start=args.start,
            end=args.end,
            silver_root=args.output_root,
            gold_root=args.gold_root,
            overwrite=bool(args.overwrite),
        ).to_dict()

    total = time.perf_counter() - started
    print(json.dumps({
        "status": "ok",
        "command": "binance-macro-defillama-yfinance-dune-e2e",
        "time_contract": "[start, end)",
        "symbol": str(args.symbol).upper(),
        "interval": args.interval,
        "date_tokens_requested": requested_date_tokens,
        "date_tokens_enriched_with_dune": date_tokens,
        "date_tokens_skipped_no_yfinance_silver": skipped_date_tokens,
        "paths": {
            "raw_root": args.raw_root,
            "bronze_root": args.bronze_root,
            "binance_macro_silver_root": args.silver_root,
            "defillama_intermediate_silver_root": args.defillama_output_root,
            "yfinance_intermediate_silver_root": args.yfinance_output_root,
            "final_dune_silver_root": args.output_root,
            "gold_root": args.gold_root,
        },
        "dune": {
            "metrics": args.dune_metrics,
            "granularity": args.dune_granularity,
            "mode": args.dune_mode,
            "tolerance": args.dune_tolerance,
            "availability_mode": args.dune_availability_mode,
            "fetch_results": [r.to_dict() for r in dune_fetch_results],
            "bronze_results": [r.to_dict() for r in dune_bronze_results],
            "silver_results": dune_silver_results,
            "credit_guardrails": {
                "max_dune_queries_per_run": args.max_dune_queries_per_run,
                "max_dune_days_per_run": args.max_dune_days_per_run,
                "force_dune_execute": bool(getattr(args, "force_dune_execute", False)),
            },
        },
        "gold_global_export": gold_result,
        "causality": {
            "merge_direction": "backward_asof_only",
            "dune_publication_lag": args.dune_publication_lag,
            "dune_tolerance": args.dune_tolerance,
            "dune_availability_mode": args.dune_availability_mode,
        },
        "performance": {
            "total_duration_sec": round(total, 6),
            "dune_fetch_duration_sec": round(dune_bronze_started - dune_fetch_started, 6),
            "dune_bronze_duration_sec": round(dune_merge_started - dune_bronze_started, 6),
            "dune_silver_merge_duration_sec": round(gold_started - dune_merge_started, 6),
            "gold_global_export_duration_sec": round(time.perf_counter() - gold_started, 6),
        },
    }, ensure_ascii=False, indent=2, default=str))
    return 0


def _infer_deribit_currency(symbol: str, explicit: str | None = None) -> str:
    if explicit:
        return explicit.upper()
    s = str(symbol).upper()
    if s.startswith("BTC"):
        return "BTC"
    if s.startswith("ETH"):
        return "ETH"
    if s.startswith("SOL"):
        return "SOL"
    return s.replace("USDT", "").replace("USD", "") or "BTC"


def _cmd_binance_macro_defillama_yfinance_dune_deribit_e2e(args: argparse.Namespace) -> int:
    """Sprint66 one-shot orchestration with Deribit as final PIT-safe risk layer.

    The existing Sprint62 pipeline produces the Dune-enriched base Silver. Deribit
    is then collected as live snapshots, aggregated into `deribit_context`, and
    merged into the Dune Silver via backward `available_at` semantics by default.
    `--allow-forward-debug` is deliberately non-PIT-safe and should only be used
    to validate column propagation on incomplete current-day Binance data.
    """
    started = time.perf_counter()

    if bool(getattr(args, "dry_run_cost_plan", False)):
        dargs = argparse.Namespace(**vars(args))
        dargs.output_root = args.dune_output_root
        return _cmd_binance_macro_defillama_yfinance_dune_e2e(dargs)

    deribit_currency = _infer_deribit_currency(args.symbol, getattr(args, "deribit_currency", None))

    # Stage 1: existing all-source pipeline up to Dune. Gold is delayed until after Deribit.
    dargs = argparse.Namespace(**vars(args))
    dargs.output_root = args.dune_output_root
    dargs.skip_gold_export = True
    rc = _cmd_binance_macro_defillama_yfinance_dune_e2e(dargs)
    if rc != 0:
        return rc

    # Stage 2: Deribit RAW + Bronze live snapshots.
    deribit_fetch_started = time.perf_counter()
    deribit_e2e = run_deribit_e2e(
        datasets=args.deribit_datasets,
        currency=deribit_currency,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        max_instruments=args.deribit_max_instruments,
        expired=bool(args.deribit_expired),
        depth=args.deribit_depth,
        timeout=args.timeout,
        overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_raw", False)),
        date_token=args.deribit_date_token,
        sleep_sec=args.deribit_sleep_sec,
        fail_on_qa_error=True,
    )
    if deribit_e2e.get("status") != "ok":
        print(json.dumps({"status": "error", "command": "binance-macro-defillama-yfinance-dune-deribit-e2e", "stage": "deribit-e2e", "deribit": deribit_e2e}, ensure_ascii=False, indent=2, default=str))
        return BATCH_EXIT_CODE_PARTIAL

    # Stage 3: Deribit Bronze snapshots -> one-row Silver Context.
    deribit_context_started = time.perf_counter()
    deribit_context = build_deribit_silver_context(
        currency=deribit_currency,
        bronze_root=args.bronze_root,
        output_root=args.deribit_silver_root,
        date_token=args.deribit_date_token,
        overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False)),
        fail_on_qa_error=True,
    )

    # Stage 4: PIT-safe merge Deribit Context into the Dune-enriched base Silver.
    deribit_merge_started = time.perf_counter()
    requested_date_tokens = _macro_date_tokens_for_period(args.start, args.end)
    date_tokens, skipped_date_tokens = _existing_silver_date_tokens(
        args.dune_output_root,
        args.symbol,
        args.interval,
        requested_date_tokens,
    )
    if not date_tokens:
        print(json.dumps({
            "status": "error",
            "error_type": "Sprint66OrchestratorError",
            "message": "Aucun Silver Dune trouvé pour l'enrichissement Deribit",
            "requested_date_tokens": requested_date_tokens,
            "searched_silver_root": args.dune_output_root,
        }, ensure_ascii=False, indent=2))
        return 1

    deribit_engine = DeribitSilverContextIntegrator(
        binance_silver_root=args.dune_output_root,
        deribit_silver_root=args.deribit_silver_root,
        output_root=args.output_root,
    )
    deribit_merge_results = []
    for dt in date_tokens:
        res = deribit_engine.merge_symbol_period(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            currency=deribit_currency,
            tolerance=args.deribit_tolerance,
            deribit_context_date_token=args.deribit_date_token,
            allow_forward_debug=bool(getattr(args, "allow_forward_debug", False)),
            overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
            reuse_silver=bool(getattr(args, "reuse_silver", False)),
        )
        deribit_merge_results.append(res.to_dict())

    # Stage 5: optional Gold export from the Deribit-final Silver root.
    gold_result = None
    gold_started = time.perf_counter()
    if not bool(getattr(args, "skip_gold_export", False)):
        gold_result = export_global_gold(
            symbol=args.symbol,
            interval=args.interval,
            start=args.start,
            end=args.end,
            silver_root=args.output_root,
            gold_root=args.gold_root,
            overwrite=bool(args.overwrite),
        ).to_dict()

    total = time.perf_counter() - started
    print(json.dumps({
        "status": "ok",
        "command": "binance-macro-defillama-yfinance-dune-deribit-e2e",
        "time_contract": "[start, end)",
        "symbol": str(args.symbol).upper(),
        "interval": args.interval,
        "date_tokens_requested": requested_date_tokens,
        "date_tokens_enriched_with_deribit": date_tokens,
        "date_tokens_skipped_no_dune_silver": skipped_date_tokens,
        "paths": {
            "raw_root": args.raw_root,
            "bronze_root": args.bronze_root,
            "base_dune_silver_root": args.dune_output_root,
            "deribit_silver_root": args.deribit_silver_root,
            "final_deribit_silver_root": args.output_root,
            "gold_root": args.gold_root,
        },
        "deribit": {
            "currency": deribit_currency,
            "datasets": args.deribit_datasets,
            "max_instruments": args.deribit_max_instruments,
            "context": deribit_context.to_dict(),
            "merge_results": deribit_merge_results,
            "allow_forward_debug": bool(getattr(args, "allow_forward_debug", False)),
        },
        "gold_global_export": gold_result,
        "causality": {
            "merge_direction": "forward_debug" if bool(getattr(args, "allow_forward_debug", False)) else "backward_asof_only",
            "deribit_tolerance": args.deribit_tolerance,
            "pit_safe": not bool(getattr(args, "allow_forward_debug", False)),
        },
        "performance": {
            "total_duration_sec": round(total, 6),
            "deribit_e2e_duration_sec": round(deribit_context_started - deribit_fetch_started, 6),
            "deribit_context_duration_sec": round(deribit_merge_started - deribit_context_started, 6),
            "deribit_merge_duration_sec": round(gold_started - deribit_merge_started, 6),
            "gold_global_export_duration_sec": round(time.perf_counter() - gold_started, 6),
        },
    }, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_institutional_full_e2e(args: argparse.Namespace) -> int:
    """Sprint70M full institutional orchestration.

    Produces a clean PIT-safe Gold from: Binance + Macro + DefiLlama + YFinance
    + Dune + Deribit historical options simple Silver. Deribit live/snapshot is
    optional and kept separate from the historical research dataset.
    """
    started = time.perf_counter()
    currency = _infer_deribit_currency(args.symbol, getattr(args, "currency", None))
    requested_date_tokens = _macro_date_tokens_for_period(args.start, args.end)

    # Sprint70M2 safety: the validated event-driven path requires the same
    # bookTicker controls that were used in Sprint70L5/L6. Without these flags the
    # all-in-one institutional process can retain too much memory before Silver.
    # Keep this opt-out via --no-memory-safe, but make the safe path the default.
    if bool(getattr(args, "memory_safe", True)) and "bookTicker" in set(getattr(args, "datasets", []) or []):
        args.bookticker_streaming = True
        args.bookticker_fast = True
        # Avoid the heaviest optional dispersion columns in the orchestrated full
        # run unless the caller explicitly disabled memory-safe mode.
        args.bookticker_no_std = True
        if not getattr(args, "bookticker_engine", None):
            args.bookticker_engine = "auto"

    # Stage 1: all existing sources up to Dune. Gold is deliberately delayed until
    # after Deribit historical options has been merged.
    dargs = argparse.Namespace(**vars(args))
    dargs.output_root = args.dune_output_root
    dargs.skip_gold_export = True
    rc = _cmd_binance_macro_defillama_yfinance_dune_e2e(dargs)
    if rc != 0:
        return rc

    date_tokens, skipped_date_tokens = _existing_silver_date_tokens(
        args.dune_output_root,
        args.symbol,
        args.interval,
        requested_date_tokens,
    )
    if not date_tokens:
        print(json.dumps({
            "status": "error",
            "error_type": "Sprint70MOrchestratorError",
            "message": "Aucun Silver multi-source base trouvé après l'étape Dune/YFinance/Macro/DefiLlama",
            "requested_date_tokens": requested_date_tokens,
            "searched_silver_root": args.dune_output_root,
        }, ensure_ascii=False, indent=2))
        return 1

    # Optional live context collection. It is reported but not merged into the
    # historical Gold unless the user uses the dedicated live context branch.
    deribit_live_result = None
    if bool(getattr(args, "include_deribit_live_context", False)):
        deribit_live_result = run_deribit_e2e(
            datasets=args.deribit_datasets,
            currency=currency,
            raw_root=args.raw_root,
            bronze_root=args.bronze_root,
            max_instruments=args.deribit_max_instruments,
            expired=bool(args.deribit_expired),
            depth=args.deribit_depth,
            timeout=args.timeout,
            overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_raw", False)),
            date_token=args.deribit_date_token,
            sleep_sec=args.deribit_sleep_sec,
            fail_on_qa_error=True,
        )
        if deribit_live_result.get("status") != "ok":
            print(json.dumps({"status": "error", "command": "institutional-full-e2e", "stage": "deribit-live-context", "deribit_live": deribit_live_result}, ensure_ascii=False, indent=2, default=str))
            return BATCH_EXIT_CODE_PARTIAL

    # Stage 2: Deribit historical options raw -> bronze -> simple silver.
    deribit_history_raw_root = getattr(args, "deribit_history_raw_root", None) or str(Path(args.raw_root) / "deribit_options_history")
    deribit_history_bronze_root = getattr(args, "deribit_history_bronze_root", None) or str(Path(args.bronze_root) / "deribit_options_history")
    deribit_history_simple_root = getattr(args, "deribit_history_simple_root", None) or str(Path(args.silver_root) / "deribit_options_history_simple")

    hist_fetch = fetch_deribit_options_history_trades(
        currency=currency,
        start=args.start,
        end=args.end,
        output_root=deribit_history_raw_root,
        count=args.deribit_history_count,
        timeout=args.timeout,
        sleep_sec=args.deribit_history_sleep_sec,
        overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_raw", False)),
    )
    hist_bronze = write_deribit_options_history_bronze(
        trade_paths=[hist_fetch.output_path],
        currency=currency,
        start=args.start,
        end=args.end,
        interval=args.interval,
        output_root=deribit_history_bronze_root,
        overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_bronze", False)),
    )
    hist_simple = build_deribit_options_history_simple_silver(
        bronze_paths=[hist_bronze.output_path],
        currency=currency,
        start=args.start,
        end=args.end,
        interval=args.interval,
        output_root=deribit_history_simple_root,
        overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False)),
    )

    # Stage 3: merge simple historical options into every available monthly base
    # Silver. For a short weekly run this normally means a single YYYY-MM token.
    deribit_merge_results = []
    for dt in date_tokens:
        res = merge_deribit_options_history_simple_silver(
            symbol=args.symbol,
            interval=args.interval,
            date_token=dt,
            base_silver_root=args.dune_output_root,
            options_silver_path=hist_simple.output_path,
            output_root=args.output_root,
            tolerance=args.deribit_history_tolerance,
            overwrite=bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False)),
        )
        deribit_merge_results.append(res.to_dict())

    # Stage 4: final clean Gold from Deribit-historical-enriched Silver.
    gold_result = None
    if not bool(getattr(args, "skip_gold_export", False)):
        gold_result = export_clean_multisource_gold(
            symbol=args.symbol,
            interval=args.interval,
            start=args.start,
            end=args.end,
            silver_root=args.output_root,
            gold_root=args.gold_root,
            overwrite=bool(args.overwrite),
            write_mode=args.gold_write_mode,
            use_cache=not bool(getattr(args, "no_cache", False)),
            require_deribit_history=bool(getattr(args, "require_deribit_history", True)),
        ).to_dict()

    total = time.perf_counter() - started
    print(json.dumps({
        "status": "ok",
        "command": "institutional-full-e2e",
        "time_contract": "[start, end)",
        "symbol": str(args.symbol).upper(),
        "currency": currency,
        "interval": args.interval,
        "start": args.start,
        "end": args.end,
        "date_tokens_requested": requested_date_tokens,
        "date_tokens_base_found": date_tokens,
        "date_tokens_skipped_no_base": skipped_date_tokens,
        "execution_safety": {
            "memory_safe": bool(getattr(args, "memory_safe", True)),
            "bookticker_streaming": bool(getattr(args, "bookticker_streaming", False)),
            "bookticker_fast": bool(getattr(args, "bookticker_fast", False)),
            "bookticker_no_std": bool(getattr(args, "bookticker_no_std", False)),
            "bookticker_engine": getattr(args, "bookticker_engine", "auto"),
        },
        "paths": {
            "raw_root": args.raw_root,
            "bronze_root": args.bronze_root,
            "base_multisource_silver_root": args.dune_output_root,
            "deribit_history_raw_root": deribit_history_raw_root,
            "deribit_history_bronze_root": deribit_history_bronze_root,
            "deribit_history_simple_root": deribit_history_simple_root,
            "final_deribit_history_silver_root": args.output_root,
            "gold_root": args.gold_root,
        },
        "deribit_history": {
            "fetch": hist_fetch.to_dict(),
            "bronze": hist_bronze.to_dict(),
            "simple_silver": hist_simple.to_dict(),
            "merge_results": deribit_merge_results,
        },
        "deribit_live_context_optional": deribit_live_result,
        "gold_final_clean": gold_result,
        "causality": {
            "pit_safe": True,
            "deribit_history_merge": "backward_asof_aligned_to_binance_decision_timestamp",
            "advanced_alpha_features_in_gold": False,
        },
        "performance": {"total_duration_sec": round(total, 6)},
    }, ensure_ascii=False, indent=2, default=str))
    return 0


def _build_batch_payload(execution: RawToBronzeBatchExecution) -> dict[str, Any]:
    return {
        "status": execution.status,
        "item_count": execution.item_count,
        "summary": {
            "success_count": execution.success_count,
            "failed_count": execution.failed_count,
            "qa_failed_count": execution.qa_failed_count,
            "written_count": execution.written_count,
        },
        "results": [item.to_dict() for item in execution.items],
    }


def _resolve_defillama_datasets(args: argparse.Namespace) -> list[str]:
    datasets = list(getattr(args, "datasets", None) or [])
    legacy = getattr(args, "dataset", None)
    if legacy:
        datasets.append(legacy)
    resolved = list(dict.fromkeys(datasets))
    if not resolved:
        raise DefiLlamaError("Argument requis: --datasets <dataset...> (alias rétrocompatible temporaire: --dataset <dataset>).")
    return resolved


def _cmd_defillama_fetch(args: argparse.Namespace) -> int:
    datasets = _resolve_defillama_datasets(args)
    results = fetch_many_defillama_datasets(
        datasets,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        timeout=args.timeout,
        overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_raw", False))),
        workers=args.defillama_workers,
        skip_paid_api=not bool(getattr(args, "fail_on_paid_api_required", False)),
    )
    rows = [r.to_dict() for r in results]
    body = {"status": "ok", "command": "defillama-fetch", "datasets": datasets}
    if len(rows) == 1:
        body["result"] = rows[0]
    else:
        body["results"] = rows
    print(json.dumps(body, ensure_ascii=False, indent=2))
    return 0


def _cmd_defillama_raw_to_bronze(args: argparse.Namespace) -> int:
    result = write_defillama_bronze(
        args.raw_paths,
        bronze_root=args.bronze_root,
        date_token=args.date_token,
        start=args.start,
        end=args.end,
        overwrite=args.overwrite,
    )
    print(json.dumps({"status": "ok", "command": "defillama-raw-to-bronze", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_defillama_e2e(args: argparse.Namespace) -> int:
    log_path = setup_logging(args.logs_root)
    result = run_defillama_e2e(
        datasets=args.datasets,
        start=args.start,
        end=args.end,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        timeout=args.timeout,
        overwrite=args.overwrite,
        workers=args.defillama_workers,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
        skip_paid_api=not bool(getattr(args, "fail_on_paid_api_required", False)),
    )
    print(json.dumps({"status": "ok", "command": "defillama-e2e", "log_path": str(log_path), "result": result}, ensure_ascii=False, indent=2))
    return 0


def _cmd_yfinance_fetch(args: argparse.Namespace) -> int:
    results = fetch_many_yfinance_tickers(
        tickers=args.tickers,
        start=args.start,
        end=args.end,
        interval=args.interval,
        raw_root=args.raw_root,
        overwrite=args.overwrite,
        auto_adjust=args.auto_adjust,
        actions=args.actions,
        workers=args.workers,
    )
    body = {
        "status": "ok",
        "command": "yfinance-fetch",
        "tickers": args.tickers,
        "interval": args.interval,
        "results": [r.to_dict() for r in results],
    }
    print(json.dumps(body, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_yfinance_raw_to_bronze(args: argparse.Namespace) -> int:
    results = raw_to_bronze_yfinance(
        raw_paths=args.raw_paths,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
    )
    print(json.dumps({"status": "ok", "command": "yfinance-raw-to-bronze", "results": [r.to_dict() for r in results]}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_yfinance_e2e(args: argparse.Namespace) -> int:
    result = run_yfinance_e2e(
        tickers=args.tickers,
        start=args.start,
        end=args.end,
        interval=args.interval,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        overwrite=args.overwrite,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
        auto_adjust=args.auto_adjust,
        actions=args.actions,
        workers=args.workers,
    )
    print(json.dumps({"status": "ok", "command": "yfinance-e2e", "result": result}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_dune_fetch(args: argparse.Namespace) -> int:
    results = fetch_many_dune_metrics(
        metrics=args.metrics,
        start=args.start,
        end=args.end,
        config_path=args.config_path,
        raw_root=args.raw_root,
        granularity=args.granularity,
        api_key=args.api_key,
        overwrite=args.overwrite,
        reuse_raw=bool(getattr(args, "reuse_raw", False)),
        mode=args.mode,
        timeout=args.timeout,
        poll_interval=args.poll_interval,
        max_wait_sec=args.max_wait_sec,
        result_limit=args.result_limit,
        max_rows=args.max_rows,
        dry_run_cost_plan=bool(getattr(args, "dry_run_cost_plan", False)),
        force_dune_execute=bool(getattr(args, "force_dune_execute", False)),
        max_dune_queries_per_run=getattr(args, "max_dune_queries_per_run", 1),
        max_dune_days_per_run=getattr(args, "max_dune_days_per_run", 31),
    )
    if isinstance(results, dict):
        print(json.dumps({"status": "ok", "command": "dune-fetch", "mode": args.mode, "dry_run_cost_plan": True, "plan": results}, ensure_ascii=False, indent=2, default=str))
        return 0
    body = {
        "status": "ok",
        "command": "dune-fetch",
        "mode": args.mode,
        "start": args.start,
        "end": args.end,
        "granularity": args.granularity,
        "cost_guardrails": {
            "max_dune_queries_per_run": getattr(args, "max_dune_queries_per_run", 1),
            "max_dune_days_per_run": getattr(args, "max_dune_days_per_run", 31),
            "force_dune_execute": bool(getattr(args, "force_dune_execute", False)),
        },
        "results": [r.to_dict() for r in results],
    }
    print(json.dumps(body, ensure_ascii=False, indent=2, default=str))
    return 0



def _cmd_dune_raw_to_bronze(args: argparse.Namespace) -> int:
    results = write_many_dune_bronze(
        metrics=args.metrics,
        start=args.start,
        end=args.end,
        config_path=args.config_path,
        raw_root=args.raw_root,
        bronze_root=args.bronze_root,
        granularity=args.granularity,
        overwrite=args.overwrite,
        reuse_bronze=bool(getattr(args, "reuse_bronze", False)),
    )
    body = {
        "status": "ok",
        "command": "dune-raw-to-bronze",
        "start": args.start,
        "end": args.end,
        "granularity": args.granularity,
        "results": [r.to_dict() for r in results],
    }
    print(json.dumps(body, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_dune_silver_merge(args: argparse.Namespace) -> int:
    engine = DuneSilverIntegrator(
        binance_silver_root=args.binance_silver_root,
        dune_bronze_root=args.dune_bronze_root,
        output_root=args.output_root,
    )
    result = engine.merge_symbol_period(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        metrics=args.metrics,
        config_path=args.config_path,
        granularity=args.granularity,
        overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
        reuse_silver=bool(getattr(args, "reuse_silver", False)),
        tolerance=args.tolerance,
        publication_lag=args.dune_publication_lag,
        availability_mode=args.availability_mode,
        pit_as_of_time=args.pit_as_of_time,
    )
    print(json.dumps({"status": "ok", "command": "dune-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_defillama_silver_merge(args: argparse.Namespace) -> int:
    engine = DefiLlamaSilverIntegrator(
        binance_silver_root=args.binance_silver_root,
        defillama_bronze_root=args.defillama_bronze_root,
        output_root=args.output_root,
    )
    result = engine.merge_symbol_period(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        datasets=args.datasets,
        overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
        tolerance=args.tolerance,
        publication_lag=args.defillama_publication_lag,
        availability_mode=args.availability_mode,
        pit_as_of_time=args.pit_as_of_time,
        feature_mode=args.defillama_feature_mode,
    )
    print(json.dumps({"status": "ok", "command": "defillama-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_yfinance_silver_merge(args: argparse.Namespace) -> int:
    engine = YFinanceSilverIntegrator(
        binance_silver_root=args.binance_silver_root,
        yfinance_root=args.yfinance_root,
        output_root=args.output_root,
    )
    result = engine.merge_symbol_period(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        tickers=args.tickers,
        overwrite=(bool(args.overwrite) and not bool(getattr(args, "reuse_silver", False))),
        tolerance=args.tolerance,
        publication_lag=args.yfinance_publication_lag,
        pit_as_of_time=args.pit_as_of_time,
    )
    print(json.dumps({"status": "ok", "command": "yfinance-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0


def _cmd_deribit_options_history_fetch(args: argparse.Namespace) -> int:
    result = fetch_deribit_options_history_trades(
        currency=args.currency,
        start=args.start,
        end=args.end,
        output_root=args.output_root,
        count=args.count,
        timeout=args.timeout,
        sleep_sec=args.sleep_sec,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-history-fetch", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_deribit_options_history_to_bronze(args: argparse.Namespace) -> int:
    result = write_deribit_options_history_bronze(
        args.trade_paths,
        currency=args.currency,
        start=args.start,
        end=args.end,
        output_root=args.output_root,
        interval=args.interval,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-history-to-bronze", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_collection_completeness_audit(args: argparse.Namespace) -> int:
    roots: dict[str, str] = {}
    for item in getattr(args, "root", []) or []:
        if "=" not in item:
            raise DeribitOptionsHistoryError(f"--root invalide: {item}; format attendu source=path")
        k, v = item.split("=", 1)
        roots[k.strip()] = v.strip()
    result = audit_collection_completeness(
        start=args.start,
        end=args.end,
        output_path=args.output_path,
        roots=roots or None,
        requested_sources=args.sources,
    )
    print(json.dumps({"status": "ok", "command": "collection-completeness-audit", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_deribit_options_history_features(args: argparse.Namespace) -> int:
    result = build_deribit_options_hourly_features(
        args.trade_paths,
        currency=args.currency,
        start=args.start,
        end=args.end,
        output_root=args.output_root,
        interval=args.interval,
        ffill_limit_hours=args.ffill_limit_hours,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-history-features", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0



def _cmd_deribit_options_history_simple_silver(args: argparse.Namespace) -> int:
    result = build_deribit_options_history_simple_silver(
        args.bronze_paths,
        currency=args.currency,
        start=args.start,
        end=args.end,
        output_root=args.output_root,
        interval=args.interval,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-history-simple-silver", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_deribit_options_history_silver_merge(args: argparse.Namespace) -> int:
    result = merge_deribit_options_history_simple_silver(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        base_silver_root=args.base_silver_root,
        options_silver_path=args.options_silver_path,
        output_root=args.output_root,
        tolerance=args.tolerance,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-history-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0

def _cmd_deribit_options_silver_merge(args: argparse.Namespace) -> int:
    result = merge_deribit_options_features(
        symbol=args.symbol,
        interval=args.interval,
        date_token=args.date_token,
        base_silver_root=args.base_silver_root,
        options_silver_path=args.options_silver_path,
        output_root=args.output_root,
        tolerance=args.tolerance,
        overwrite=bool(args.overwrite),
    )
    print(json.dumps({"status": "ok", "command": "deribit-options-silver-merge", "result": result.to_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_silver_global_export(args: argparse.Namespace) -> int:
    result = export_global_gold(
        symbol=args.symbol,
        interval=args.interval,
        start=args.start,
        end=args.end,
        silver_root=args.silver_root,
        gold_root=args.gold_root,
        overwrite=bool(args.overwrite),
        governance_root=getattr(args, "governance_root", "config/feature_governance"),
        enforce_feature_registry=bool(getattr(args, "enforce_feature_registry", False)),
        fail_on_unregistered_feature=bool(getattr(args, "fail_on_unregistered_feature", False)),
        fail_on_non_pit_source=bool(getattr(args, "fail_on_non_pit_source", False)),
        write_mode=getattr(args, "gold_write_mode", "single-file"),
        use_cache=not bool(getattr(args, "no_cache", False)),
    )
    print(json.dumps({"status": "ok", "command": "silver-global-export", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0




def _cmd_gold_final_multisource_clean(args: argparse.Namespace) -> int:
    result = export_clean_multisource_gold(
        symbol=args.symbol,
        interval=args.interval,
        start=args.start,
        end=args.end,
        silver_root=args.silver_root,
        gold_root=args.gold_root,
        overwrite=bool(args.overwrite),
        governance_root=getattr(args, "governance_root", "config/feature_governance"),
        enforce_feature_registry=bool(getattr(args, "enforce_feature_registry", True)),
        fail_on_unregistered_feature=bool(getattr(args, "fail_on_unregistered_feature", False)),
        fail_on_non_pit_source=bool(getattr(args, "fail_on_non_pit_source", True)),
        write_mode=getattr(args, "gold_write_mode", "single-file"),
        use_cache=not bool(getattr(args, "no_cache", False)),
        require_deribit_history=bool(getattr(args, "require_deribit_history", False)),
    )
    print(json.dumps({"status": "ok", "command": "gold-final-multisource-clean", "result": result.to_dict()}, ensure_ascii=False, indent=2))
    return 0

def _cmd_feature_registry_audit(args: argparse.Namespace) -> int:
    result = audit_feature_registry(
        dataset_path=args.dataset_path,
        governance_root=args.governance_root,
        max_unregistered=args.max_unregistered,
        enforce=False,
        fail_on_unregistered_feature=bool(getattr(args, "fail_on_unregistered_feature", False)),
        fail_on_non_pit_source=bool(getattr(args, "fail_on_non_pit_source", False)),
    )
    payload = {"status": "ok" if result.strict_pass or not bool(getattr(args, "enforce_feature_registry", False)) else "error", "command": "feature-registry-audit", "result": result.to_dict()}
    if args.output_path:
        out = write_governance_snapshot(result, args.output_path, overwrite=args.overwrite)
        payload["output_path"] = str(out)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if bool(getattr(args, "enforce_feature_registry", False)) and not result.strict_pass:
        return 2
    return 0

if __name__ == "__main__":
    sys.exit(main())
