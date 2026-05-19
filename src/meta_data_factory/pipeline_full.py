from __future__ import annotations

import json
import logging
import shutil
import time
import os
import hashlib
import platform
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

try:
    import psutil
except ImportError:  # pragma: no cover - optional diagnostics
    psutil = None

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError
from meta_data_factory.sources.binance.fetcher import BinanceVisionDownloader, build_items, parse_date
from meta_data_factory.sources.binance import parser as binance_parser
from meta_data_factory.sources.binance.pipeline import BinancePipelineError, RawToBronzeBatchExecution, build_batch_items_from_raw_root, process_many_raw_zips_to_bronze
from meta_data_factory.sources.binance.cm_snapshot_multicontract import run_cm_snapshot_multicontract

logger = logging.getLogger(__name__)


def _patch_json_file(path: str | Path | None, patch: dict[str, Any]) -> None:
    if not path:
        return
    try:
        p = Path(path)
        if not p.exists():
            return
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        data.update(patch)
        tmp = p.with_suffix(p.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, p)
    except Exception as exc:
        logger.debug("Impossible d'annoter manifest %s: %s", path, exc)


def _annotate_bronze_manifests_with_benchmark(bronze_executions, bronze_dataset_durations_sec: dict[str, float], *, reuse_bronze: bool) -> None:
    for ds, ex in bronze_executions:
        for item in getattr(ex, "items", []) or []:
            result = item.result or {}
            manifest_path = result.get("bronze_manifest_path")
            _patch_json_file(manifest_path, {
                "benchmark": {
                    "stage": "bronze",
                    "dataset": ds,
                    "dataset_duration_sec": bronze_dataset_durations_sec.get(ds),
                    "reuse_bronze_enabled": bool(reuse_bronze),
                    "reused": bool(result.get("zip_path") == ""),
                    "annotated_at_epoch": int(time.time()),
                }
            })


def _stable_json_hash(payload: dict[str, Any]) -> str:
    """Return a deterministic SHA256 hash for a JSON-compatible payload."""
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _file_sha256(path: Path) -> str | None:
    try:
        h = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


def _code_fingerprint() -> dict[str, Any]:
    """Fingerprint the code paths that materially affect Silver outputs.

    This intentionally avoids timestamps: only source bytes influence the hash,
    making reuse deterministic across machines and checkouts.
    """
    root = Path(__file__).resolve().parents[1]
    rel_paths = [
        "pipeline_full.py",
        "normalization/silver_merge.py",
        "normalization/silver_qa.py",
        "sources/binance/parser.py",
        "sources/binance/pipeline.py",
    ]
    files: dict[str, str | None] = {}
    for rel in rel_paths:
        files[rel] = _file_sha256(root / rel)
    return {
        "algorithm": "sha256-source-bytes-v1",
        "python": platform.python_version(),
        "files": files,
        "hash": _stable_json_hash({"files": files}),
    }


def _silver_reuse_fingerprint_payload(*, symbol: str, interval: str, datasets: list[str], dataset_specs: list[dict[str, Any]], silver_cfg: dict[str, Any], exec_cfg: dict[str, Any], macro_series: list[str], macro_dataset: str | None) -> dict[str, Any]:
    relevant_silver = {
        k: silver_cfg.get(k)
        for k in sorted([
            "metrics_tolerance", "funding_tolerance", "qa_min_rows", "qa_base_null_threshold_error",
            "qa_derived_null_threshold_warning", "qa_metrics_coverage_warning", "qa_funding_coverage_warning",
            "qa_policy", "parquet_engine", "aggtrades_engine", "pit_as_of_time",
            "metrics_publication_lag", "funding_publication_lag", "snapshot_asset_root",
            "macro_tolerance", "macro_publication_lag", "strict_feature_availability", "bar_publication_lag",
        ])
    }
    relevant_execution = {
        k: exec_cfg.get(k)
        for k in sorted([
            "parser_engine", "bookticker_streaming", "bookticker_direct_bronze", "bookticker_fast",
            "bookticker_compute_std", "bookticker_engine", "bookticker_chunk_rows", "bronze_validation_mode",
            "bronze_compute_file_hash",
        ])
    }
    return {
        "fingerprint_version": "silver-reuse-v1",
        "symbol": symbol.upper(),
        "interval": interval,
        "datasets": sorted([str(d) for d in datasets]),
        "dataset_specs": sorted(dataset_specs, key=lambda x: (str(x.get("dataset")), str(x.get("interval")), str(x.get("granularity")))),
        "silver_config": relevant_silver,
        "execution_config": relevant_execution,
        "macro_series": sorted([str(s) for s in macro_series]),
        "macro_dataset": macro_dataset,
        "code": _code_fingerprint(),
    }


def _build_silver_reuse_fingerprint(**kwargs: Any) -> dict[str, Any]:
    payload = _silver_reuse_fingerprint_payload(**kwargs)
    return {"version": "silver-reuse-v1", "hash": _stable_json_hash(payload), "payload": payload}


def _try_reuse_silver_month(silver_engine: SilverMergeEngine, symbol: str, interval: str, date_token: str, expected_fingerprint: dict[str, Any]) -> dict[str, Any] | None:
    try:
        output_path = silver_engine._output_path(symbol.upper(), interval, date_token)
        manifest_path = output_path.with_suffix(".manifest.json")
        if not output_path.exists() or not manifest_path.exists():
            return None
        with manifest_path.open("r", encoding="utf-8") as f:
            manifest = json.load(f)
        expected = {"storage_layer": "silver", "symbol": symbol.upper(), "interval": interval, "date_token": date_token, "write_state": "complete"}
        for k, v in expected.items():
            if manifest.get(k) != v:
                logger.warning("Silver reuse refusé: %s attendu=%r observé=%r manifest=%s", k, v, manifest.get(k), manifest_path)
                return None
        if int(manifest.get("row_count", 0) or 0) <= 0:
            return None
        observed_fp = manifest.get("reuse_fingerprint") or {}
        if observed_fp.get("hash") != expected_fingerprint.get("hash"):
            logger.warning(
                "Silver reuse refusé: fingerprint mismatch manifest=%s expected=%s observed=%s",
                manifest_path, expected_fingerprint.get("hash"), observed_fp.get("hash"),
            )
            return None
        _annotate_silver_manifest_with_benchmark(str(manifest_path), {"stage": "silver", "date_token": date_token, "reused": True, "duration_sec": 0.0, "annotated_at_epoch": int(time.time())})
        return {
            "output_path": str(output_path),
            "manifest_path": str(manifest_path),
            "row_count": int(manifest.get("row_count", 0) or 0),
            "column_count": int(manifest.get("column_count", 0) or 0),
            "reused": True,
            "reuse_fingerprint_hash": expected_fingerprint.get("hash"),
            "benchmark": {"stage": "silver", "date_token": date_token, "duration_sec": 0.0, "reused": True},
        }
    except Exception as exc:
        logger.warning("Silver reuse désactivé pour %s %s %s: %s", symbol, interval, date_token, exc)
        return None


def _annotate_silver_manifest_with_benchmark(manifest_path: str | Path | None, benchmark: dict[str, Any]) -> None:
    _patch_json_file(manifest_path, {"benchmark": benchmark})



def _bronze_parser_engine_for_dataset(dataset: str, requested_engine: str) -> str:
    """Dataset-aware parser engine selection for bronze ingestion.

    Sprint 44.3: bookTicker est le goulot bronze principal. En mode e2e,
    ``auto`` choisit donc le parser Polars natif quand Polars est disponible,
    et ``polars`` n'est plus rétrogradé silencieusement vers Pandas.
    """
    engine = str(requested_engine or "auto")
    if dataset == "bookTicker" and engine == "auto" and getattr(binance_parser, "pl", None) is not None:
        logger.info("Parser engine auto résolu en polars pour %s (Sprint 44.3 optimisation bronze).", dataset)
        return "polars"
    return engine


def _is_cm_snapshot_dataset(dataset: str) -> bool:
    return str(dataset) in {"PERPliquidationSnapshot", "liquidationSnapshot"}


def _infer_snapshot_asset_root(symbol: str) -> str | None:
    symbol = str(symbol or "").upper().strip()
    if symbol.endswith("USDT") and len(symbol) > 4:
        return f"{symbol[:-4]}USD"
    if symbol.endswith("BUSD") and len(symbol) > 4:
        return f"{symbol[:-4]}USD"
    return None


def _run_snapshot_dataset_stage(
    *,
    dataset: str,
    symbol: str,
    interval: str,
    start: date,
    end: date,
    raw_root: Path,
    bronze_root: Path,
    snapshot_asset_root: str | None,
    overwrite: bool,
    timeout: float,
    max_retries: int,
    retry_backoff_sec: float,
    workers: int,
) -> dict[str, Any]:
    raw_root = Path(raw_root)
    bronze_root = Path(bronze_root)
    asset_root = str(snapshot_asset_root or _infer_snapshot_asset_root(symbol) or "").upper().strip()
    if not asset_root:
        raise FetchStageError(
            "Asset root snapshot introuvable pour dataset CM snapshot.",
            stage="fetch",
            context={"dataset": dataset, "symbol": symbol, "snapshot_asset_root": snapshot_asset_root},
        )

    out_dir = raw_root / "cm_snapshot_runs" / asset_root / dataset / interval / f"{start.isoformat()}_{end.isoformat()}"
    try:
        execution = run_cm_snapshot_multicontract(
            asset_root=asset_root,
            dataset=dataset,
            start=start.isoformat(),
            end=end.isoformat(),
            out_dir=out_dir,
            granularity="daily",
            bar_size=interval,
            contract_scope="perp_only" if dataset == "PERPliquidationSnapshot" else "all",
            raw_root=raw_root,
            overwrite=overwrite,
            timeout=timeout,
            max_retries=max_retries,
            retry_backoff_sec=retry_backoff_sec,
            workers=workers,
            bronze_root=bronze_root,
        )
    except Exception as exc:
        raise FetchStageError(
            "Erreur pendant l'exécution snapshot multi-contrats.",
            stage="fetch",
            context={"dataset": dataset, "symbol": symbol, "asset_root": asset_root},
            cause=exc,
        ) from exc

    return {
        "dataset": dataset,
        "asset_root": asset_root,
        "item_count": execution.downloaded_count + execution.skipped_count + execution.missing_remote_count + execution.failed_count,
        "downloaded": execution.downloaded_count,
        "skipped_exists": execution.skipped_count,
        "missing": execution.missing_remote_count,
        "errors": execution.failed_count,
        "raw_event_count": execution.raw_event_count,
        "aggregated_row_count": execution.aggregated_row_count,
        "summary_path": execution.summary_path,
        "contracts_path": execution.contracts_path,
        "downloads_manifest_path": execution.downloads_manifest_path,
        "aggregated_output_path": execution.aggregated_output_path,
    }
@dataclass(frozen=True)
class FullPipelineResult:
    config_path: str
    fetch_summary: dict[str, Any]
    bronze_summary: dict[str, Any]
    silver_results: list[dict[str, Any]]
    merged_silver_output: dict[str, Any] | None
    stage_durations_sec: dict[str, float]
    raw_root: str
    bronze_root: str
    silver_root: str
    retention_mode: str
    cleanup_summary: dict[str, Any] | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class FullPipelineStageError(Exception):
    def __init__(self, message: str, *, stage: str, context: dict[str, Any] | None = None, cause: BaseException | None = None) -> None:
        super().__init__(message)
        self.stage = stage
        self.context = context or {}
        self.cause = cause

    def to_dict(self) -> dict[str, Any]:
        payload = {
            'error_type': type(self).__name__,
            'message': str(self),
            'stage': self.stage,
            'context': self.context,
        }
        if self.cause is not None:
            payload['cause_type'] = type(self.cause).__name__
            payload['cause_message'] = str(self.cause)
        return payload


class FetchStageError(FullPipelineStageError):
    pass


class BronzeStageError(FullPipelineStageError):
    pass


class SilverStageError(FullPipelineStageError):
    pass




def _normalize_retention_mode(value: str | None) -> str:
    mode = str(value or "keep_all").strip()
    allowed = {"keep_all", "keep_raw_and_silver", "keep_silver_only"}
    if mode not in allowed:
        raise ValueError(f"retention_mode invalide: {mode}. Valeurs supportées: {sorted(allowed)}")
    return mode


def _cleanup_storage_after_success(*, retention_mode: str, raw_root: str, bronze_root: str, silver_root: str) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "retention_mode": retention_mode,
        "deleted": [],
        "kept": [silver_root],
    }
    targets: list[str] = []
    if retention_mode == "keep_raw_and_silver":
        targets = [bronze_root]
        summary["kept"].append(raw_root)
    elif retention_mode == "keep_silver_only":
        targets = [raw_root, bronze_root]
    else:
        summary["kept"].extend([raw_root, bronze_root])
        summary["message"] = "Aucun nettoyage post-run demandé."
        return summary

    for target in targets:
        path = Path(target)
        if path.exists():
            shutil.rmtree(path, ignore_errors=False)
            summary["deleted"].append(str(path))
        else:
            summary.setdefault("missing", []).append(str(path))
    summary["message"] = "Nettoyage post-run appliqué avec succès."
    return summary

def _month_tokens_between(start: date, end: date) -> list[str]:
    """Return monthly tokens intersecting the half-open interval [start, end)."""
    if start >= end:
        return []
    tokens: list[str] = []
    year = start.year
    month = start.month
    while date(year, month, 1) < end:
        tokens.append(f"{year:04d}-{month:02d}")
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return tokens


def _format_seconds(seconds: float) -> str:
    minutes, sec = divmod(seconds, 60.0)
    hours, minutes = divmod(minutes, 60.0)
    if hours >= 1:
        return f"{int(hours)}h {int(minutes)}m {sec:.2f}s"
    if minutes >= 1:
        return f"{int(minutes)}m {sec:.2f}s"
    return f"{seconds:.2f}s"


def _memory_snapshot() -> dict[str, Any]:
    if psutil is None:
        return {"available": False}
    try:
        proc = psutil.Process(os.getpid())
        mem = psutil.virtual_memory()
        return {
            "available": True,
            "process_rss_mb": round(proc.memory_info().rss / (1024 * 1024), 1),
            "system_used_percent": round(float(mem.percent), 1),
            "system_available_mb": round(float(mem.available) / (1024 * 1024), 1),
        }
    except Exception as exc:
        return {"available": False, "error": str(exc)}


def _log_memory(label: str) -> dict[str, Any]:
    snap = _memory_snapshot()
    if snap.get("available"):
        logger.info(
            "MEMORY %s: process_rss_mb=%s system_used_percent=%s system_available_mb=%s",
            label, snap.get("process_rss_mb"), snap.get("system_used_percent"), snap.get("system_available_mb")
        )
    return snap


def _normalize_memory_threshold(max_percent: float | None) -> float | None:
    if max_percent is None:
        return None
    try:
        threshold = float(max_percent)
    except Exception as exc:
        raise SilverStageError(
            f"max_memory_percent invalide: {max_percent!r}. Utilise une valeur entre 0 et 100, avec 0 pour désactiver.",
            stage="memory_guard",
            context={"max_memory_percent": max_percent},
        ) from exc
    if threshold == 0:
        return None
    if threshold < 0 or threshold > 100:
        raise SilverStageError(
            f"max_memory_percent invalide: {threshold}. Utilise une valeur entre 0 et 100, avec 0 pour désactiver.",
            stage="memory_guard",
            context={"max_memory_percent": threshold},
        )
    return threshold


def _memory_guard(label: str, max_percent: float | None) -> None:
    threshold = _normalize_memory_threshold(max_percent)
    if threshold is None:
        return
    snap = _memory_snapshot()
    if not snap.get("available"):
        return
    used = float(snap.get("system_used_percent") or 0.0)
    if used >= threshold:
        raise SilverStageError(
            f"Pression mémoire trop élevée avant {label}: system_used_percent={used:.1f}% >= {threshold:.1f}%. "
            "Run arrêté proprement pour éviter un crash machine.",
            stage="memory_guard",
            context={"label": label, "memory": snap, "max_memory_percent": threshold},
        )


def _merge_monthly_silver_outputs(*, silver_results: list[dict[str, Any]], silver_root: str, symbol: str, interval: str, start: date, end: date) -> dict[str, Any]:
    paths: list[Path] = []
    for item in silver_results:
        if item.get("status") != "ok":
            continue
        result = item.get("result") or {}
        output_path = result.get("output_path")
        if output_path:
            paths.append(Path(output_path))
    if not paths:
        raise SilverStageError("Aucun fichier silver mensuel à fusionner.", stage="silver")
    frames = [pd.read_parquet(path) for path in paths]
    merged = pd.concat(frames, ignore_index=True)
    if "timestamp" in merged.columns:
        merged = merged.sort_values("timestamp", kind="stable").reset_index(drop=True)
    output_dir = Path(silver_root) / symbol / interval / f"{start:%Y%m%d}_{end:%Y%m%d}"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"silver_merged_{symbol}_{interval}_{start:%Y-%m-%d}_{end:%Y-%m-%d}.parquet"
    manifest_path = output_dir / f"silver_merged_{symbol}_{interval}_{start:%Y-%m-%d}_{end:%Y-%m-%d}.manifest.json"
    merged.to_parquet(output_path, index=False)
    manifest = {
        "symbol": symbol,
        "interval": interval,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "output_path": str(output_path),
        "source_monthly_outputs": [str(path) for path in paths],
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "columns": list(merged.columns),
        "storage_layer": "silver",
        "schema_version": "range_v1",
    }
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("Fichier silver fusionné écrit: %s", output_path)
    return manifest


def run_full_pipeline(cfg: dict[str, Any], *, config_path: str = "") -> FullPipelineResult:
    data_cfg = cfg.get("data", {})
    dataset = data_cfg.get("dataset", "klines")
    configured_datasets = data_cfg.get("datasets")
    symbol = str(data_cfg["symbol"]).upper()
    interval = data_cfg.get("interval")
    start = parse_date(str(data_cfg["start"]))
    end = parse_date(str(data_cfg["end"]))
    if start >= end:
        raise ValueError("La période doit respecter la sémantique half-open [start, end): start doit être strictement inférieur à end.")

    paths_cfg = cfg.get("paths", {})
    raw_root = str(paths_cfg.get("raw", "data_raw"))
    bronze_root = str(paths_cfg.get("bronze", "data_bronze"))
    silver_root = str(paths_cfg.get("silver", "data_silver"))

    exec_cfg = cfg.get("execution", {})
    overwrite = bool(exec_cfg.get("overwrite", False))
    fail_on_qa_error = bool(exec_cfg.get("fail_on_qa_error", True))
    timeout = float(exec_cfg.get("timeout", 30.0))
    max_retries = int(exec_cfg.get("max_retries", 3))
    retry_backoff_sec = float(exec_cfg.get("retry_backoff_sec", 2.0))
    fetch_workers = int(exec_cfg.get("fetch_workers", 1))
    bronze_workers = int(exec_cfg.get("bronze_workers", 1))
    parser_engine = str(exec_cfg.get("parser_engine", "auto"))
    bronze_validation_mode = str(exec_cfg.get("bronze_validation_mode", "fast"))
    bronze_compute_file_hash = bool(exec_cfg.get("bronze_compute_file_hash", False))
    bookticker_streaming = bool(exec_cfg.get("bookticker_streaming", False))
    bookticker_direct_bronze = bool(exec_cfg.get("bookticker_direct_bronze", False))
    bookticker_streaming = bool(bookticker_streaming or bookticker_direct_bronze)
    bookticker_chunk_rows = int(exec_cfg.get("bookticker_chunk_rows", 500_000))
    bookticker_fast = bool(exec_cfg.get("bookticker_fast", False))
    bookticker_compute_std = bool(exec_cfg.get("bookticker_compute_std", True))
    bookticker_engine = str(exec_cfg.get("bookticker_engine", "auto"))
    reuse_raw = bool(exec_cfg.get("reuse_raw", False))
    reuse_raw_mode = str(exec_cfg.get("reuse_raw_mode", "fast") or "fast")
    reuse_bronze = bool(exec_cfg.get("reuse_bronze", False))
    reuse_silver = bool(exec_cfg.get("reuse_silver", False))
    fetch_overwrite = bool(overwrite and not reuse_raw)
    retention_mode = _normalize_retention_mode(exec_cfg.get("retention_mode", "keep_all"))
    max_memory_percent = exec_cfg.get("max_memory_percent")
    max_memory_percent = None if max_memory_percent in (None, "", 0, "0") else float(max_memory_percent)

    raw_qa_cfg = cfg.get("raw_qa", {})
    min_rows = int(raw_qa_cfg.get("min_rows", 1))
    null_threshold_critical = float(raw_qa_cfg.get("null_threshold_critical", 0.05))
    null_threshold_warning = float(raw_qa_cfg.get("null_threshold_warning", 0.01))

    silver_cfg = cfg.get("silver", {})
    snapshot_asset_root = silver_cfg.get("snapshot_asset_root")
    metrics_tolerance = str(silver_cfg.get("metrics_tolerance", "6h"))
    funding_tolerance = str(silver_cfg.get("funding_tolerance", "12h"))
    qa_min_rows = int(silver_cfg.get("qa_min_rows", 10))
    qa_base_null_threshold_error = float(silver_cfg.get("qa_base_null_threshold_error", 0.01))
    qa_derived_null_threshold_warning = float(silver_cfg.get("qa_derived_null_threshold_warning", 0.25))
    qa_metrics_coverage_warning = float(silver_cfg.get("qa_metrics_coverage_warning", 0.50))
    qa_funding_coverage_warning = float(silver_cfg.get("qa_funding_coverage_warning", 0.20))
    qa_policy = silver_cfg.get("qa_policy")
    parquet_engine = str(silver_cfg.get("parquet_engine", "auto"))
    aggtrades_engine = str(silver_cfg.get("aggtrades_engine", "auto"))
    single_output = bool(silver_cfg.get("single_output", False))
    macro_series = silver_cfg.get("macro_series")
    macro_dataset = str(silver_cfg.get("macro_dataset", "auto"))
    macro_tolerance = str(silver_cfg.get("macro_tolerance", "370D"))
    macro_publication_lag = str(silver_cfg.get("macro_publication_lag", "1D"))
    strict_feature_availability = bool(silver_cfg.get("strict_feature_availability", True))  # Sprint67: production causal hardening default
    bar_publication_lag = str(silver_cfg.get("bar_publication_lag", "0s"))

    pit_cfg = cfg.get("pit", {})
    pit_as_of_time = pit_cfg.get("as_of_time")
    metrics_publication_lag = str(pit_cfg.get("metrics_publication_lag", "0s"))
    funding_publication_lag = str(pit_cfg.get("funding_publication_lag", "0s"))

    datasets = configured_datasets or [dataset]
    if "klines" not in datasets:
        datasets = ["klines", *[d for d in datasets if d != "klines"]]

    stage_durations_sec: dict[str, float] = {}
    pipeline_started = time.perf_counter()

    dataset_specs: list[dict[str, Any]] = []
    for ds in datasets:
        if _is_cm_snapshot_dataset(ds):
            ds_interval = None
            ds_granularity = "daily"
        elif ds in {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines", "spotKlines"}:
            ds_interval = interval
            ds_granularity = "daily"
        elif ds == "fundingRate":
            ds_interval = None
            ds_granularity = "monthly"
        else:
            ds_interval = None
            ds_granularity = "daily"
        dataset_specs.append({"dataset": ds, "interval": ds_interval, "granularity": ds_granularity})

    silver_reuse_fingerprint = _build_silver_reuse_fingerprint(
        symbol=symbol,
        interval=interval,
        datasets=datasets,
        dataset_specs=dataset_specs,
        silver_cfg={**silver_cfg,
            "metrics_tolerance": metrics_tolerance,
            "funding_tolerance": funding_tolerance,
            "qa_min_rows": qa_min_rows,
            "qa_base_null_threshold_error": qa_base_null_threshold_error,
            "qa_derived_null_threshold_warning": qa_derived_null_threshold_warning,
            "qa_metrics_coverage_warning": qa_metrics_coverage_warning,
            "qa_funding_coverage_warning": qa_funding_coverage_warning,
            "qa_policy": qa_policy,
            "parquet_engine": parquet_engine,
            "aggtrades_engine": aggtrades_engine,
            "pit_as_of_time": pit_as_of_time,
            "metrics_publication_lag": metrics_publication_lag,
            "funding_publication_lag": funding_publication_lag,
            "macro_tolerance": macro_tolerance,
            "macro_publication_lag": macro_publication_lag,
            "strict_feature_availability": strict_feature_availability,
            "bar_publication_lag": bar_publication_lag,
        },
        exec_cfg={**exec_cfg,
            "parser_engine": parser_engine,
            "bookticker_streaming": bookticker_streaming,
            "bookticker_direct_bronze": bookticker_direct_bronze,
            "bookticker_compute_std": bookticker_compute_std,
            "bookticker_engine": bookticker_engine,
            "bookticker_chunk_rows": bookticker_chunk_rows,
            "bronze_validation_mode": bronze_validation_mode,
            "bronze_compute_file_hash": bronze_compute_file_hash,
        },
        macro_series=macro_series or [],
        macro_dataset=macro_dataset,
    )

    # Sprint 45: warn early on large event-driven runs. The hard safety guard is
    # memory-based, but this log makes the risk visible before expensive fetch/bronze.
    event_days = max((end - start).days, 0)
    event_datasets = [d for d in datasets if d in {"bookTicker", "aggTrades"}]
    if event_datasets and event_days > 62:
        logger.warning(
            "RUN EVENT-DRIVEN LONG: symbol=%s days=%s event_datasets=%s. "
            "Sprint45 memory-safe silver is enabled, but raw fetch/bronze can still be heavy; prefer monthly batches for production.",
            symbol, event_days, event_datasets,
        )
    _log_memory("pipeline start")

    logger.info("Étape fetch démarrée pour %s sur datasets=%s reuse_raw=%s reuse_raw_mode=%s fetch_overwrite=%s", symbol, [spec['dataset'] for spec in dataset_specs], bool(reuse_raw), reuse_raw_mode, bool(fetch_overwrite))
    fetch_started = time.perf_counter()
    downloader = BinanceVisionDownloader(raw_root=raw_root, timeout=timeout, max_retries=max_retries, retry_backoff_sec=retry_backoff_sec)
    fetch_results: list[dict[str, Any]] = []
    fetch_summary = {"dataset_count": len(dataset_specs), "item_count": 0, "downloaded": 0, "skipped_exists": 0, "missing": 0, "errors": 0}
    fetch_by_dataset: dict[str, dict[str, int]] = {}
    for spec in dataset_specs:
        ds = spec["dataset"]
        if _is_cm_snapshot_dataset(ds):
            special_result = _run_snapshot_dataset_stage(
                dataset=ds,
                symbol=symbol,
                interval=interval,
                start=start,
                end=end,
                raw_root=raw_root,
                bronze_root=bronze_root,
                snapshot_asset_root=snapshot_asset_root,
                overwrite=overwrite,
                timeout=timeout,
                max_retries=max_retries,
                retry_backoff_sec=retry_backoff_sec,
                workers=fetch_workers,
            )
            fetch_results.append({"dataset": ds, "status": "special_snapshot", **special_result})
            fetch_summary["item_count"] += int(special_result["item_count"])
            fetch_summary["downloaded"] += int(special_result["downloaded"])
            fetch_summary["skipped_exists"] += int(special_result["skipped_exists"])
            fetch_summary["missing"] += int(special_result["missing"])
            fetch_summary["errors"] += int(special_result["errors"])
            fetch_by_dataset[ds] = {
                "item_count": int(special_result["item_count"]),
                "downloaded": int(special_result["downloaded"]),
                "skipped_exists": int(special_result["skipped_exists"]),
                "missing": int(special_result["missing"]),
                "errors": int(special_result["errors"]),
                "raw_event_count": int(special_result["raw_event_count"]),
                "aggregated_row_count": int(special_result["aggregated_row_count"]),
            }
            continue

        ds_items = build_items(dataset=ds, symbol=symbol, start=start, end=end, granularity=spec["granularity"], interval=spec["interval"])
        fetch_summary["item_count"] += len(ds_items)
        fetch_by_dataset[ds] = {"item_count": len(ds_items), "downloaded": 0, "skipped_exists": 0, "missing": 0, "errors": 0}
        if hasattr(downloader, "download_items"):
            if reuse_raw:
                skip_existing_validation = reuse_raw_mode == "fast"
                try:
                    ds_results = downloader.download_items(ds_items, overwrite=fetch_overwrite, workers=fetch_workers, skip_existing_validation=skip_existing_validation)
                except TypeError as exc:
                    if "skip_existing_validation" not in str(exc):
                        raise
                    ds_results = downloader.download_items(ds_items, overwrite=fetch_overwrite, workers=fetch_workers)
            else:
                ds_results = downloader.download_items(ds_items, overwrite=fetch_overwrite, workers=fetch_workers)
        else:
            ds_results = [downloader.download_item(item, overwrite=fetch_overwrite) for item in ds_items]
        for result in ds_results:
            fetch_results.append(result)
            status = result.get("status")
            if status in {"downloaded", "skipped_exists", "missing"}:
                fetch_summary[status] += 1
                fetch_by_dataset[ds][status] += 1
            else:
                fetch_summary["errors"] += 1
                fetch_by_dataset[ds]["errors"] += 1
    fetch_summary["by_dataset"] = fetch_by_dataset
    stage_durations_sec["fetch"] = round(time.perf_counter() - fetch_started, 3)
    logger.info("Étape fetch terminée en %s: %s", _format_seconds(stage_durations_sec["fetch"]), json.dumps(fetch_summary, ensure_ascii=False))
    if fetch_summary["errors"] > 0 and fail_on_qa_error:
        raise FetchStageError(
            "Des téléchargements ont échoué pendant l'étape fetch.",
            stage="fetch",
            context={"summary": fetch_summary, "errors": [r for r in fetch_results if r.get('status') not in {'downloaded', 'skipped_exists', 'missing'}][:10]},
        )

    logger.info("Étape bronze démarrée pour %s", symbol)
    bronze_started = time.perf_counter()
    bronze_executions = []
    bronze_dataset_durations_sec: dict[str, float] = {}
    for spec in dataset_specs:
        ds = spec["dataset"]
        ds_bronze_started = time.perf_counter()
        if _is_cm_snapshot_dataset(ds):
            special = fetch_by_dataset.get(ds, {})
            bronze_executions.append((ds, RawToBronzeBatchExecution(
                status="ok" if int(special.get("errors", 0)) == 0 else "partial",
                item_count=int(special.get("item_count", 0)),
                success_count=int(special.get("downloaded", 0)) + int(special.get("skipped_exists", 0)),
                failed_count=int(special.get("errors", 0)),
                qa_failed_count=0,
                written_count=1 if int(special.get("aggregated_row_count", 0)) > 0 else 0,
                items=[],
            )))
            bronze_dataset_durations_sec[ds] = round(time.perf_counter() - ds_bronze_started, 3)
            logger.info("Bronze dataset %s terminé en %s: items=%s written=%s failed=%s", ds, _format_seconds(bronze_dataset_durations_sec[ds]), int(special.get("item_count", 0)), 1 if int(special.get("aggregated_row_count", 0)) > 0 else 0, int(special.get("errors", 0)))
            continue

        bronze_items = build_batch_items_from_raw_root(raw_root=raw_root, dataset=ds, symbol=symbol, interval=spec["interval"])
        dataset_parser_engine = _bronze_parser_engine_for_dataset(ds, parser_engine)
        try:
            execution = process_many_raw_zips_to_bronze(
                items=bronze_items,
                bronze_root=bronze_root,
                overwrite=overwrite,
                fail_on_qa_error=fail_on_qa_error,
                min_rows=min_rows,
                null_threshold_critical=null_threshold_critical,
                null_threshold_warning=null_threshold_warning,
                workers=bronze_workers,
                parser_engine=dataset_parser_engine,
                bronze_validation_mode=bronze_validation_mode,
                bronze_compute_file_hash=bronze_compute_file_hash,
                bookticker_streaming=bool(bookticker_streaming and ds == "bookTicker"),
                bookticker_chunk_rows=bookticker_chunk_rows,
                bookticker_bar_interval=interval,
                bookticker_fast=bookticker_fast,
                bookticker_compute_std=bookticker_compute_std,
                bookticker_engine=bookticker_engine,
                reuse_bronze=reuse_bronze,
            )
        except BinancePipelineError as exc:
            raise BronzeStageError(
                "Erreur métier pendant l'étape bronze.",
                stage="bronze",
                context={"dataset": ds, "symbol": symbol, "interval": spec['interval']},
                cause=exc,
            ) from exc
        bronze_executions.append((ds, execution))
        bronze_dataset_durations_sec[ds] = round(time.perf_counter() - ds_bronze_started, 3)
        rows_per_sec = round(execution.written_count / max(bronze_dataset_durations_sec[ds], 1e-9), 3)
        logger.info(
            "Bronze dataset %s terminé en %s: items=%s success=%s failed=%s qa_failed=%s written=%s written/sec=%s parser_engine=%s",
            ds,
            _format_seconds(bronze_dataset_durations_sec[ds]),
            execution.item_count,
            execution.success_count,
            execution.failed_count,
            execution.qa_failed_count,
            execution.written_count,
            rows_per_sec,
            dataset_parser_engine,
        )

    bronze_summary = {
        "status": "ok" if all(ex.status == "ok" for _, ex in bronze_executions) else "partial",
        "dataset_count": len(bronze_executions),
        "item_count": sum(ex.item_count for _, ex in bronze_executions),
        "success_count": sum(ex.success_count for _, ex in bronze_executions),
        "failed_count": sum(ex.failed_count for _, ex in bronze_executions),
        "qa_failed_count": sum(ex.qa_failed_count for _, ex in bronze_executions),
        "written_count": sum(ex.written_count for _, ex in bronze_executions),
        "by_dataset": {
            ds: {
                "status": ex.status,
                "item_count": ex.item_count,
                "success_count": ex.success_count,
                "failed_count": ex.failed_count,
                "qa_failed_count": ex.qa_failed_count,
                "written_count": ex.written_count,
                "duration_sec": bronze_dataset_durations_sec.get(ds),
                "written_per_sec": round(ex.written_count / max(bronze_dataset_durations_sec.get(ds, 0.0) or 0.0, 1e-9), 3),
                "bookticker_streaming": bool(bookticker_streaming and ds == "bookTicker"),
                "bookticker_fast": bool(bookticker_fast and ds == "bookTicker"),
                "bookticker_compute_std": bool(bookticker_compute_std),
                "bookticker_engine": bookticker_engine,
                "reuse_raw": bool(reuse_raw),
                "reuse_raw_mode": reuse_raw_mode,
                "reuse_bronze": bool(reuse_bronze),
                "reused_count": sum(1 for it in (getattr(ex, "items", []) or []) if getattr(it, "result", None) and it.result.get("zip_path") == ""),
            }
            for ds, ex in bronze_executions
        },
        "dataset_durations_sec": bronze_dataset_durations_sec,
    }
    stage_durations_sec["bronze"] = round(time.perf_counter() - bronze_started, 3)
    logger.info("Étape bronze terminée en %s: %s", _format_seconds(stage_durations_sec["bronze"]), json.dumps(bronze_summary, ensure_ascii=False))
    _annotate_bronze_manifests_with_benchmark(bronze_executions, bronze_dataset_durations_sec, reuse_bronze=reuse_bronze)
    if bronze_summary["failed_count"] > 0 and fail_on_qa_error:
        raise BronzeStageError("Des items bronze ont échoué.", stage="bronze", context={"summary": bronze_summary})

    logger.info("Étape silver démarrée pour %s", symbol)
    silver_started = time.perf_counter()
    silver_engine = SilverMergeEngine(
        bronze_root=bronze_root,
        silver_root=silver_root,
        parquet_engine=parquet_engine,
        aggtrades_engine=aggtrades_engine,
    )
    silver_results: list[dict[str, Any]] = []
    for date_token in _month_tokens_between(start, end):
        month_started = time.perf_counter()
        try:
            _memory_guard(f"silver month {date_token}", max_memory_percent)
            mem_before = _log_memory(f"silver month {date_token} before")
            if reuse_silver:
                reused_result = _try_reuse_silver_month(silver_engine, symbol, interval, date_token, silver_reuse_fingerprint)
                if reused_result is not None:
                    mem_after = _log_memory(f"silver month {date_token} after reuse")
                    reused_result["memory_before"] = mem_before
                    reused_result["memory_after"] = mem_after
                    silver_results.append({"date_token": date_token, "status": "reused", "result": reused_result})
                    logger.info("Silver %s %s %s REUSED", symbol, interval, date_token)
                    continue
            result = silver_engine.merge_symbol_period(
                symbol=symbol,
                interval=interval,
                date_token=date_token,
                overwrite=overwrite,
                metrics_tolerance=metrics_tolerance,
                funding_tolerance=funding_tolerance,
                fail_on_qa_error=fail_on_qa_error,
                qa_min_rows=qa_min_rows,
                qa_base_null_threshold_error=qa_base_null_threshold_error,
                qa_derived_null_threshold_warning=qa_derived_null_threshold_warning,
                qa_metrics_coverage_warning=qa_metrics_coverage_warning,
                qa_funding_coverage_warning=qa_funding_coverage_warning,
                qa_policy_name=qa_policy,
                pit_as_of_time=pit_as_of_time,
                metrics_publication_lag=metrics_publication_lag,
                funding_publication_lag=funding_publication_lag,
                snapshot_asset_root=snapshot_asset_root,
                macro_series=macro_series,
                macro_tolerance=macro_tolerance,
                macro_dataset=macro_dataset,
                macro_publication_lag=macro_publication_lag,
                strict_feature_availability=strict_feature_availability,
                bar_publication_lag=bar_publication_lag,
                requested_datasets=datasets,
            )
            mem_after = _log_memory(f"silver month {date_token} after")
            result_dict = result.to_dict()
            result_dict["memory_before"] = mem_before
            result_dict["memory_after"] = mem_after
            month_duration_sec = round(time.perf_counter() - month_started, 3)
            result_dict["benchmark"] = {"stage": "silver", "date_token": date_token, "duration_sec": month_duration_sec, "reused": False}
            result_dict["reuse_fingerprint_hash"] = silver_reuse_fingerprint.get("hash")
            _patch_json_file(result_dict.get("manifest_path"), {"benchmark": result_dict["benchmark"], "reuse_fingerprint": silver_reuse_fingerprint})
            silver_results.append({"date_token": date_token, "status": "ok", "result": result_dict})
            logger.info("Silver %s %s %s OK", symbol, interval, date_token)
        except SilverMergeError as exc:
            logger.exception("Silver merge error pour %s %s %s", symbol, interval, date_token)
            silver_results.append({"date_token": date_token, "status": "error", "error": SilverStageError("Erreur métier silver.", stage="silver", context={"symbol": symbol, "interval": interval, "date_token": date_token}, cause=exc).to_dict()})
            if fail_on_qa_error:
                raise SilverStageError("Erreur métier silver.", stage="silver", context={"symbol": symbol, "interval": interval, "date_token": date_token}, cause=exc) from exc
        except Exception as exc:
            logger.exception("Silver unexpected error pour %s %s %s", symbol, interval, date_token)
            silver_results.append({"date_token": date_token, "status": "error", "error": SilverStageError("Erreur inattendue silver.", stage="silver", context={"symbol": symbol, "interval": interval, "date_token": date_token}, cause=exc).to_dict()})
            if fail_on_qa_error:
                raise SilverStageError("Erreur inattendue silver.", stage="silver", context={"symbol": symbol, "interval": interval, "date_token": date_token}, cause=exc) from exc
    stage_durations_sec["silver"] = round(time.perf_counter() - silver_started, 3)
    logger.info("Étape silver terminée en %s: %s", _format_seconds(stage_durations_sec["silver"]), json.dumps(silver_results, ensure_ascii=False))

    merged_silver_output = None
    if single_output:
        single_output_started = time.perf_counter()
        merged_silver_output = _merge_monthly_silver_outputs(
            silver_results=silver_results,
            silver_root=silver_root,
            symbol=symbol,
            interval=interval,
            start=start,
            end=end,
        )
        stage_durations_sec["single_silver_output"] = round(time.perf_counter() - single_output_started, 3)
        logger.info("Fusion silver unique terminée en %s", _format_seconds(stage_durations_sec["single_silver_output"]))

    cleanup_summary = _cleanup_storage_after_success(
        retention_mode=retention_mode,
        raw_root=raw_root,
        bronze_root=bronze_root,
        silver_root=silver_root,
    )
    logger.info("Nettoyage post-run retention_mode=%s: %s", retention_mode, json.dumps(cleanup_summary, ensure_ascii=False))

    stage_durations_sec["total_pipeline"] = round(time.perf_counter() - pipeline_started, 3)
    logger.info("Pipeline complet terminé en %s", _format_seconds(stage_durations_sec["total_pipeline"]))

    return FullPipelineResult(
        config_path=config_path,
        fetch_summary=fetch_summary,
        bronze_summary=bronze_summary,
        silver_results=silver_results,
        merged_silver_output=merged_silver_output,
        stage_durations_sec=stage_durations_sec,
        raw_root=raw_root,
        bronze_root=bronze_root,
        silver_root=silver_root,
        retention_mode=retention_mode,
        cleanup_summary=cleanup_summary,
    )
