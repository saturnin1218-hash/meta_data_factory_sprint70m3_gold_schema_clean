from __future__ import annotations

import datetime as dt
import json
import logging
import re
import traceback
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from meta_data_factory.sources.binance.adapter import AdaptedBinanceFrame, AdaptedBinancePolarsFrame, adapt_binance_dataframe, adapt_binance_dataframe_polars
from meta_data_factory.sources.binance.fetcher import DATASET_PATHS, INTERVAL_REQUIRED
from meta_data_factory.sources.binance.parser import ParsedBinanceFile, ParsedBinancePolarsFile, parse_binance_vision_zip, parse_binance_vision_zip_polars
from meta_data_factory.qa_policy import build_policy, evaluate_policy
from meta_data_factory.sources.binance.raw_qa import QAReport, run_binance_raw_qa, run_binance_raw_qa_polars
from meta_data_factory.storage.bronze_store import BronzeStore, BronzeWriteResult
from meta_data_factory.normalization.bookticker_streaming import BookTickerStreamingConfig, append_bookticker_streaming_manifest, stream_bookticker_bars_from_zip


logger = logging.getLogger(__name__)


class BinancePipelineError(Exception):
    def __init__(self, message: str, *, stage: Optional[str] = None, cause: Optional[BaseException] = None, context: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.stage = stage
        self.cause = cause
        self.context = context or {}

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "error_type": type(self).__name__,
            "message": str(self),
            "stage": self.stage,
            "context": self.context,
        }
        if self.cause is not None:
            payload["cause_type"] = type(self.cause).__name__
            payload["cause_message"] = str(self.cause)
        return payload


@dataclass(frozen=True)
class RawToBronzeResult:
    dataset: str
    symbol: str
    interval: Optional[str]
    date_token: str
    zip_path: str
    parsed_row_count: int
    adapted_row_count: int
    qa_passed: bool
    bronze_output_path: Optional[str]
    bronze_manifest_path: Optional[str]
    qa_issue_count: int

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class RawToBronzeBatchItemResult:
    item_index: int
    status: str
    dataset: Optional[str]
    symbol: Optional[str]
    interval: Optional[str]
    date_token: Optional[str]
    zip_path: Optional[str]
    result: Optional[dict[str, Any]] = None
    error: Optional[dict[str, Any]] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RawToBronzeBatchExecution:
    status: str
    item_count: int
    success_count: int
    failed_count: int
    qa_failed_count: int
    written_count: int
    items: list[RawToBronzeBatchItemResult]

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "item_count": self.item_count,
            "success_count": self.success_count,
            "failed_count": self.failed_count,
            "qa_failed_count": self.qa_failed_count,
            "written_count": self.written_count,
            "items": [item.to_dict() for item in self.items],
        }


def process_raw_zip_to_bronze(
    zip_path: str | Path,
    dataset: str,
    symbol: str,
    date_token: str,
    interval: Optional[str] = None,
    bronze_root: str | Path = "data/bronze/binance",
    overwrite: bool = False,
    fail_on_qa_error: bool = True,
    min_rows: int = 1,
    null_threshold_critical: float = 0.05,
    null_threshold_warning: float = 0.01,
    parser_engine: str = "auto",
    bronze_validation_mode: str = "fast",
    bronze_compute_file_hash: bool = False,
    bookticker_streaming: bool = False,
    bookticker_chunk_rows: int = 500_000,
    bookticker_bar_interval: Optional[str] = None,
    bookticker_fast: bool = False,
    bookticker_compute_std: bool = True,
    bookticker_engine: str = "auto",
    reuse_bronze: bool = False,
) -> RawToBronzeResult:
    validated = normalize_and_validate_batch_item({
        "zip_path": str(zip_path),
        "dataset": dataset,
        "symbol": symbol,
        "date_token": date_token,
        "interval": interval,
    })
    zip_path = Path(validated["zip_path"])
    dataset = validated["dataset"]
    symbol = validated["symbol"]
    date_token = validated["date_token"]
    interval = validated["interval"]

    context = {
        "zip_path": str(zip_path),
        "dataset": dataset,
        "symbol": symbol,
        "interval": interval,
        "date_token": date_token,
    }

    if reuse_bronze:
        reused = _try_reuse_bronze_bundle(bronze_root, dataset, symbol, date_token, interval)
        if reused is not None:
            logger.info("Bronze reuse: bundle validé par manifest pour %s %s %s", dataset, symbol, date_token)
            return reused

    use_native_polars = parser_engine == "polars"

    if dataset == "bookTicker" and bookticker_streaming:
        try:
            bars, streaming_stats = stream_bookticker_bars_from_zip(
                zip_path,
                BookTickerStreamingConfig(
                    interval=bookticker_bar_interval or interval or "1h",
                    chunk_rows=int(bookticker_chunk_rows),
                    symbol=symbol,
                    fast_mode=bool(bookticker_fast),
                    compute_std=bool(bookticker_compute_std),
                    engine=str(bookticker_engine or "auto"),
                ),
            )
            qa_report = QAReport(
                dataset="bookTicker",
                passed=True,
                row_count=int(streaming_stats.get("valid_event_count", 0)),
                column_count=int(len(bars.columns)),
                issues=[],
                stats={"bookticker_streaming": streaming_stats},
            )
            qa_policy = build_policy(fail_on_qa_error=fail_on_qa_error)
            qa_decision = evaluate_policy(qa_report.issues, qa_policy)
            store_result = _run_bronze_write(
                bars, dataset, symbol, date_token, interval, bronze_root, overwrite, qa_report, qa_policy.name, qa_decision.to_dict(),
                validation_mode=bronze_validation_mode, compute_file_hash=bronze_compute_file_hash
            )
            append_bookticker_streaming_manifest(store_result.manifest_path, streaming_stats)
            return RawToBronzeResult(
                dataset=dataset,
                symbol=symbol,
                interval=interval,
                date_token=date_token,
                zip_path=str(zip_path),
                parsed_row_count=int(streaming_stats.get("raw_event_count", 0)),
                adapted_row_count=int(len(bars)),
                qa_passed=True,
                bronze_output_path=store_result.output_path,
                bronze_manifest_path=store_result.manifest_path,
                qa_issue_count=0,
            )
        except BinancePipelineError:
            raise
        except Exception as exc:
            raise _wrap_stage_error("bookticker_streaming_bronze", exc, context) from exc

    try:
        parsed = _run_parse_polars(zip_path, dataset, symbol, interval) if use_native_polars else _run_parse(zip_path, dataset, symbol, interval, parser_engine=parser_engine)
    except BinancePipelineError:
        raise
    except Exception as exc:
        raise _wrap_stage_error("parse", exc, context) from exc

    try:
        qa_report = _run_qa_polars(parsed.dataframe, dataset, min_rows, null_threshold_critical, null_threshold_warning) if use_native_polars else _run_qa(parsed.dataframe, dataset, min_rows, null_threshold_critical, null_threshold_warning)
    except BinancePipelineError:
        raise
    except Exception as exc:
        raise _wrap_stage_error("qa", exc, context) from exc

    qa_policy = build_policy(fail_on_qa_error=fail_on_qa_error)
    qa_decision = evaluate_policy(qa_report.issues, qa_policy)

    try:
        adapted = _run_adapt_polars(parsed, dataset, symbol, interval) if use_native_polars else _run_adapt(parsed, dataset, symbol, interval)
    except BinancePipelineError:
        raise
    except Exception as exc:
        raise _wrap_stage_error("adapt", exc, context) from exc

    if not qa_decision.passed:
        raise BinancePipelineError(
            f"QA échouée pour {zip_path}",
            stage="qa",
            context={**context, "qa_issue_count": len(qa_report.issues), "qa_issues": qa_report.to_dict().get("issues", []), "qa_policy": qa_policy.name, "qa_decision": qa_decision.to_dict()},
        )

    bronze_output_path = None
    bronze_manifest_path = None
    should_write_bronze = qa_decision.write_allowed
    if should_write_bronze:
        try:
            store_result = _run_bronze_write(
                adapted.dataframe, dataset, symbol, date_token, interval, bronze_root, overwrite, qa_report, qa_policy.name, qa_decision.to_dict(),
                validation_mode=bronze_validation_mode, compute_file_hash=bronze_compute_file_hash
            )
        except BinancePipelineError:
            raise
        except Exception as exc:
            raise _wrap_stage_error("bronze_write", exc, context) from exc
        bronze_output_path = store_result.output_path
        bronze_manifest_path = store_result.manifest_path

    return RawToBronzeResult(
        dataset=dataset,
        symbol=symbol,
        interval=interval,
        date_token=date_token,
        zip_path=str(zip_path),
        parsed_row_count=parsed.row_count,
        adapted_row_count=_frame_len(adapted.dataframe),
        qa_passed=qa_report.passed,
        bronze_output_path=bronze_output_path,
        bronze_manifest_path=bronze_manifest_path,
        qa_issue_count=len(qa_report.issues),
    )


def process_many_raw_zips_to_bronze(
    items: list[dict],
    bronze_root: str | Path = "data/bronze/binance",
    overwrite: bool = False,
    fail_on_qa_error: bool = True,
    min_rows: int = 1,
    null_threshold_critical: float = 0.05,
    null_threshold_warning: float = 0.01,
    workers: int = 1,
    parser_engine: str = "auto",
    bronze_validation_mode: str = "fast",
    bronze_compute_file_hash: bool = False,
    bookticker_streaming: bool = False,
    bookticker_chunk_rows: int = 500_000,
    bookticker_bar_interval: Optional[str] = None,
    bookticker_fast: bool = False,
    bookticker_compute_std: bool = True,
    bookticker_process_workers: bool = True,
    bookticker_engine: str = "auto",
    reuse_bronze: bool = False,
) -> RawToBronzeBatchExecution:
    max_workers = max(1, int(workers))

    if max_workers == 1 or len(items) <= 1:
        batch_items = [
            _process_batch_item(
                idx,
                raw_item,
                bronze_root=bronze_root,
                overwrite=overwrite,
                fail_on_qa_error=fail_on_qa_error,
                min_rows=min_rows,
                null_threshold_critical=null_threshold_critical,
                null_threshold_warning=null_threshold_warning,
                parser_engine=parser_engine,
                bronze_validation_mode=bronze_validation_mode,
                bronze_compute_file_hash=bronze_compute_file_hash,
                bookticker_streaming=bookticker_streaming,
                bookticker_chunk_rows=bookticker_chunk_rows,
                bookticker_bar_interval=bookticker_bar_interval,
                bookticker_fast=bookticker_fast,
                bookticker_compute_std=bookticker_compute_std,
                bookticker_engine=bookticker_engine,
                reuse_bronze=reuse_bronze,
            )
            for idx, raw_item in enumerate(items)
        ]
    else:
        has_bookticker = any(isinstance(it, dict) and it.get("dataset") == "bookTicker" for it in items)
        max_cap = 4 if (bookticker_streaming and bookticker_fast and has_bookticker) else 3
        max_workers = min(max_workers, len(items), max_cap)
        batch_items: list[RawToBronzeBatchItemResult | None] = [None] * len(items)
        Executor = ProcessPoolExecutor if (bookticker_process_workers and bookticker_streaming and bookticker_fast and has_bookticker) else ThreadPoolExecutor
        executor_kwargs = {"max_workers": max_workers}
        if Executor is ThreadPoolExecutor:
            executor_kwargs["thread_name_prefix"] = "raw2bronze"
        logger.info(
            "Raw->bronze parallèle: executor=%s workers=%s bookticker_fast=%s",
            Executor.__name__, max_workers, bool(bookticker_fast),
        )
        with Executor(**executor_kwargs) as executor:
            futures = {
                executor.submit(
                    _process_batch_item,
                    idx,
                    raw_item,
                    bronze_root=bronze_root,
                    overwrite=overwrite,
                    fail_on_qa_error=fail_on_qa_error,
                    min_rows=min_rows,
                    null_threshold_critical=null_threshold_critical,
                    null_threshold_warning=null_threshold_warning,
                    parser_engine=parser_engine,
                    bronze_validation_mode=bronze_validation_mode,
                    bronze_compute_file_hash=bronze_compute_file_hash,
                    bookticker_streaming=bookticker_streaming,
                    bookticker_chunk_rows=bookticker_chunk_rows,
                    bookticker_bar_interval=bookticker_bar_interval,
                    bookticker_fast=bookticker_fast,
                    bookticker_compute_std=bookticker_compute_std,
                    bookticker_engine=bookticker_engine,
                    reuse_bronze=reuse_bronze,
                ): idx
                for idx, raw_item in enumerate(items)
            }
            for future in as_completed(futures):
                idx = futures[future]
                try:
                    batch_items[idx] = future.result()
                except KeyboardInterrupt:
                    raise
                except BaseException as exc:
                    raw_item = items[idx] if idx < len(items) else {}
                    batch_items[idx] = RawToBronzeBatchItemResult(
                        item_index=idx,
                        status="failed",
                        dataset=raw_item.get("dataset") if isinstance(raw_item, dict) else None,
                        symbol=raw_item.get("symbol") if isinstance(raw_item, dict) else None,
                        interval=raw_item.get("interval") if isinstance(raw_item, dict) else None,
                        date_token=raw_item.get("date_token") if isinstance(raw_item, dict) else None,
                        zip_path=raw_item.get("zip_path") if isinstance(raw_item, dict) else None,
                        error=BinancePipelineError(
                            "Erreur inattendue worker raw->bronze.",
                            stage="raw_to_bronze_parallel",
                            cause=exc,
                            context={"item_index": idx},
                        ).to_dict(),
                    )

        batch_items = [item for item in batch_items if item is not None]

    success_count = sum(1 for item in batch_items if item.status == "success")
    failed_count = sum(1 for item in batch_items if item.status == "failed")
    qa_failed_count = sum(1 for item in batch_items if ((item.status == "success" and item.result is not None and not bool(item.result.get("qa_passed", True))) or (item.status == "failed" and item.error is not None and item.error.get("stage") == "qa")))
    written_count = sum(1 for item in batch_items if item.status == "success" and item.result is not None and item.result.get("bronze_output_path") is not None)

    batch_status = "ok" if failed_count == 0 else "partial"
    return RawToBronzeBatchExecution(
        status=batch_status,
        item_count=len(items),
        success_count=success_count,
        failed_count=failed_count,
        qa_failed_count=qa_failed_count,
        written_count=written_count,
        items=batch_items,
    )


def _process_batch_item(
    idx: int,
    raw_item: dict[str, Any],
    *,
    bronze_root: str | Path,
    overwrite: bool,
    fail_on_qa_error: bool,
    min_rows: int,
    null_threshold_critical: float,
    null_threshold_warning: float,
    parser_engine: str,
    bronze_validation_mode: str,
    bronze_compute_file_hash: bool,
    bookticker_streaming: bool,
    bookticker_chunk_rows: int,
    bookticker_bar_interval: Optional[str],
    bookticker_fast: bool = False,
    bookticker_compute_std: bool = True,
    bookticker_engine: str = "auto",
    reuse_bronze: bool = False,
) -> RawToBronzeBatchItemResult:
    item_context = {
        "item_index": idx,
        "dataset": raw_item.get("dataset") if isinstance(raw_item, dict) else None,
        "symbol": raw_item.get("symbol") if isinstance(raw_item, dict) else None,
        "interval": raw_item.get("interval") if isinstance(raw_item, dict) else None,
        "date_token": raw_item.get("date_token") if isinstance(raw_item, dict) else None,
        "zip_path": raw_item.get("zip_path") if isinstance(raw_item, dict) else None,
    }
    try:
        item = _validate_batch_item(raw_item, idx)
        item_context = {
            "item_index": idx,
            "dataset": item.get("dataset"),
            "symbol": item.get("symbol"),
            "interval": item.get("interval"),
            "date_token": item.get("date_token"),
            "zip_path": item.get("zip_path"),
        }
        result = process_raw_zip_to_bronze(
            zip_path=item["zip_path"],
            dataset=item["dataset"],
            symbol=item["symbol"],
            date_token=item["date_token"],
            interval=item.get("interval"),
            bronze_root=bronze_root,
            overwrite=overwrite,
            fail_on_qa_error=fail_on_qa_error,
            min_rows=min_rows,
            null_threshold_critical=null_threshold_critical,
            null_threshold_warning=null_threshold_warning,
            parser_engine=parser_engine,
            bronze_validation_mode=bronze_validation_mode,
            bronze_compute_file_hash=bronze_compute_file_hash,
            bookticker_streaming=bookticker_streaming,
            bookticker_chunk_rows=bookticker_chunk_rows,
            bookticker_bar_interval=bookticker_bar_interval,
            bookticker_fast=bookticker_fast,
            bookticker_compute_std=bookticker_compute_std,
            bookticker_engine=bookticker_engine,
            reuse_bronze=reuse_bronze,
        )
        return RawToBronzeBatchItemResult(
            item_index=idx,
            status="success",
            dataset=result.dataset,
            symbol=result.symbol,
            interval=result.interval,
            date_token=result.date_token,
            zip_path=result.zip_path,
            result=result.to_dict(),
        )
    except BinancePipelineError as exc:
        return RawToBronzeBatchItemResult(
            item_index=idx,
            status="failed",
            dataset=item_context["dataset"],
            symbol=item_context["symbol"],
            interval=item_context["interval"],
            date_token=item_context["date_token"],
            zip_path=item_context["zip_path"],
            error=exc.to_dict(),
        )
    except Exception as exc:
        return RawToBronzeBatchItemResult(
            item_index=idx,
            status="failed",
            dataset=item_context["dataset"],
            symbol=item_context["symbol"],
            interval=item_context["interval"],
            date_token=item_context["date_token"],
            zip_path=item_context["zip_path"],
            error={
                "error_type": type(exc).__name__,
                "message": str(exc),
                "stage": "unexpected",
                "context": item_context,
                "traceback_short": "".join(traceback.format_exception_only(type(exc), exc)).strip(),
            },
        )



def _try_reuse_bronze_bundle(
    bronze_root: str | Path,
    dataset: str,
    symbol: str,
    date_token: str,
    interval: Optional[str],
) -> Optional[RawToBronzeResult]:
    """Reuse an existing Bronze parquet only when its manifest proves completeness.

    Conservative validation: parquet and manifest must both exist, manifest must be
    storage_layer=bronze, write_state=complete, and dataset/symbol/interval/date_token
    must match the requested item. No parquet scan is performed on the fast path.
    """
    try:
        store = BronzeStore(bronze_root=bronze_root, validation_mode="fast", compute_file_hash=False)
        output_path, manifest_path = store.target_paths(dataset=dataset, symbol=symbol, date_token=date_token, interval=interval)
        if not output_path.exists() or not manifest_path.exists():
            return None
        with manifest_path.open("r", encoding="utf-8") as f:
            manifest = json.load(f)
        expected = {
            "dataset": dataset,
            "symbol": symbol.upper(),
            "interval": interval,
            "date_token": date_token,
            "storage_layer": "bronze",
            "write_state": "complete",
        }
        for key, value in expected.items():
            if manifest.get(key) != value:
                logger.warning("Bronze reuse refusé: %s attendu=%r observé=%r manifest=%s", key, value, manifest.get(key), manifest_path)
                return None
        if int(manifest.get("row_count", 0) or 0) <= 0:
            logger.warning("Bronze reuse refusé: row_count nul manifest=%s", manifest_path)
            return None
        return RawToBronzeResult(
            dataset=dataset,
            symbol=symbol.upper(),
            interval=interval,
            date_token=date_token,
            zip_path="",
            parsed_row_count=0,
            adapted_row_count=int(manifest.get("row_count", 0) or 0),
            qa_passed=True,
            bronze_output_path=str(output_path),
            bronze_manifest_path=str(manifest_path),
            qa_issue_count=0,
        )
    except Exception as exc:
        logger.warning("Bronze reuse désactivé pour %s %s %s: %s", dataset, symbol, date_token, exc)
        return None

def normalize_and_validate_batch_item(item: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise BinancePipelineError(
            "Item batch invalide: dict attendu",
            stage="batch_validation",
            context={"received_type": type(item).__name__},
        )
    if "zip_path" in item and not any(key in item for key in ("dataset", "symbol", "date_token")):
        return infer_batch_item_from_zip_path(item["zip_path"])

    normalized = dict(item)
    normalized["zip_path"] = str(item["zip_path"])
    normalized["dataset"] = str(item["dataset"])
    normalized["symbol"] = str(item["symbol"]).upper()
    normalized["date_token"] = str(item["date_token"])
    normalized["interval"] = None if item.get("interval") in (None, "") else str(item.get("interval"))
    _validate_batch_item_semantics(normalized)
    return normalized


def infer_batch_item_from_zip_path(zip_path: str | Path) -> dict[str, Any]:
    path = Path(zip_path)
    name = path.name
    if not name.lower().endswith('.zip'):
        raise BinancePipelineError(
            f"zip_path invalide: extension .zip attendue ({zip_path})",
            stage="batch_validation",
            context={"zip_path": str(path)},
        )

    stem = path.stem
    parts = stem.split('-')
    path_parts = [part for part in path.parts]

    dataset = next((part for part in path_parts if part in DATASET_PATHS), None)
    if dataset is None:
        raise BinancePipelineError(
            f"Impossible d'inférer le dataset depuis le chemin: {zip_path}",
            stage="batch_validation",
            context={"zip_path": str(path)},
        )

    def _symbol_from_dataset_path() -> str | None:
        try:
            dataset_idx = path_parts.index(dataset)
        except ValueError:
            return None
        if dataset_idx + 1 >= len(path_parts):
            return None
        candidate = path_parts[dataset_idx + 1]
        return str(candidate) if candidate else None

    symbol_from_path = _symbol_from_dataset_path()

    if INTERVAL_REQUIRED.get(dataset, False):
        if len(parts) < 4:
            raise BinancePipelineError(
                f"Impossible d'inférer symbol/interval/date_token depuis le nom de fichier: {name}",
                stage="batch_validation",
                context={"zip_path": str(path), "filename": name},
            )
        symbol = symbol_from_path or parts[0]
        interval = parts[1]
        date_token = '-'.join(parts[2:])
    else:
        if len(parts) < 4:
            raise BinancePipelineError(
                f"Impossible d'inférer symbol/date_token depuis le nom de fichier: {name}",
                stage="batch_validation",
                context={"zip_path": str(path), "filename": name},
            )
        symbol = symbol_from_path or parts[0]
        interval = None
        date_token = '-'.join(parts[2:])

    if symbol_from_path and parts[0].upper() != symbol_from_path.upper():
        raise BinancePipelineError(
            "Incohérence symbole chemin/nom de fichier",
            stage="batch_validation",
            context={"zip_path": str(path), "symbol_from_path": symbol_from_path, "symbol_from_filename": parts[0], "dataset": dataset},
        )

    return normalize_and_validate_batch_item({
        "zip_path": str(path),
        "dataset": dataset,
        "symbol": symbol,
        "interval": interval,
        "date_token": date_token,
    })


def build_batch_items_from_raw_root(raw_root: str | Path, *, dataset: Optional[str] = None, symbol: Optional[str] = None, interval: Optional[str] = None) -> list[dict[str, Any]]:
    root = Path(raw_root)
    if not root.exists():
        raise FileNotFoundError(f"Répertoire raw introuvable: {root}")

    items: list[dict[str, Any]] = []
    for zip_path in sorted(root.rglob('*.zip')):
        try:
            inferred = infer_batch_item_from_zip_path(zip_path)
        except BinancePipelineError:
            # Le raw_root peut contenir des artefacts auxiliaires ou des ZIP gérés
            # par un stage spécialisé (ex: snapshots COIN-M). Ils ne doivent pas
            # faire échouer l'auto-discovery du bronze générique.
            logger.debug("ZIP ignoré pendant l'inférence batch raw->bronze: %s", zip_path)
            continue
        if dataset and inferred["dataset"] != dataset:
            continue
        if symbol and inferred["symbol"] != symbol.upper():
            continue
        if interval and INTERVAL_REQUIRED.get(inferred["dataset"], False) and inferred.get("interval") != interval:
            continue
        items.append(inferred)
    return items


def _validate_batch_item(item: dict[str, Any], idx: int) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise BinancePipelineError(
            f"Item batch invalide à l'index {idx}: dict attendu",
            stage="batch_validation",
            context={"item_index": idx, "received_type": type(item).__name__},
        )

    required_fields = ["zip_path", "dataset", "symbol", "date_token"]
    missing = [field for field in required_fields if field not in item or item[field] in (None, "")]
    if missing:
        raise BinancePipelineError(
            f"Item batch invalide à l'index {idx}: champs requis manquants {missing}",
            stage="batch_validation",
            context={"item_index": idx, "item": item},
        )

    try:
        return normalize_and_validate_batch_item(item)
    except BinancePipelineError as exc:
        raise BinancePipelineError(str(exc), stage=exc.stage or "batch_validation", cause=exc.cause, context={"item_index": idx, **exc.context}) from exc


def _validate_batch_item_semantics(item: dict[str, Any]) -> None:
    dataset = item["dataset"]
    interval = item.get("interval")
    symbol = item["symbol"]
    date_token = item["date_token"]
    zip_path = item["zip_path"]

    if dataset not in DATASET_PATHS:
        raise BinancePipelineError(
            f"Dataset non supporté: {dataset}",
            stage="batch_validation",
            context={"dataset": dataset, "supported_datasets": sorted(DATASET_PATHS.keys())},
        )

    needs_interval = INTERVAL_REQUIRED[dataset]
    if needs_interval and not interval:
        raise BinancePipelineError(
            f"Le dataset {dataset} exige un interval.",
            stage="batch_validation",
            context={"dataset": dataset, "interval": interval},
        )
    if not needs_interval and interval:
        raise BinancePipelineError(
            f"Le dataset {dataset} ne doit pas recevoir d'interval.",
            stage="batch_validation",
            context={"dataset": dataset, "interval": interval},
        )

    if not re.fullmatch(r"[A-Z0-9_\-]+", symbol):
        raise BinancePipelineError(
            f"Symbol invalide: {symbol}",
            stage="batch_validation",
            context={"symbol": symbol},
        )

    _validate_date_token(date_token)

    if not str(zip_path).lower().endswith(".zip"):
        raise BinancePipelineError(
            f"zip_path invalide: extension .zip attendue ({zip_path})",
            stage="batch_validation",
            context={"zip_path": zip_path},
        )


def _validate_date_token(date_token: str) -> None:
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_token):
            dt.datetime.strptime(date_token, "%Y-%m-%d")
            return
        if re.fullmatch(r"\d{4}-\d{2}", date_token):
            dt.datetime.strptime(date_token, "%Y-%m")
            return
    except ValueError as exc:
        raise BinancePipelineError(
            f"date_token invalide: {date_token}",
            stage="batch_validation",
            context={"date_token": date_token},
            cause=exc,
        ) from exc
    raise BinancePipelineError(
        f"date_token invalide: {date_token}",
        stage="batch_validation",
        context={"date_token": date_token, "expected_formats": ["YYYY-MM-DD", "YYYY-MM"]},
    )


def _frame_len(df: Any) -> int:
    try:
        return int(len(df))
    except Exception:
        return int(df.height)


def _wrap_stage_error(stage: str, exc: BaseException, context: dict[str, Any]) -> BinancePipelineError:
    return BinancePipelineError(
        f"Échec pipeline à l'étape '{stage}'",
        stage=stage,
        cause=exc,
        context=context,
    )


def _run_parse_polars(zip_path: Path, dataset: str, symbol: str, interval: Optional[str]) -> ParsedBinancePolarsFile:
    try:
        return parse_binance_vision_zip_polars(zip_path=zip_path, dataset=dataset, symbol=symbol, interval=interval)
    except FileNotFoundError as exc:
        raise BinancePipelineError("ZIP introuvable", stage="parse", cause=exc, context={"zip_path": str(zip_path)}) from exc


def _run_parse(zip_path: Path, dataset: str, symbol: str, interval: Optional[str], parser_engine: str = "auto") -> ParsedBinanceFile:
    try:
        return parse_binance_vision_zip(zip_path=zip_path, dataset=dataset, symbol=symbol, interval=interval, parser_engine=parser_engine)
    except FileNotFoundError as exc:
        raise BinancePipelineError("ZIP introuvable", stage="parse", cause=exc, context={"zip_path": str(zip_path)}) from exc


def _run_adapt_polars(parsed: ParsedBinancePolarsFile, dataset: str, symbol: str, interval: Optional[str]) -> AdaptedBinancePolarsFrame:
    try:
        return adapt_binance_dataframe_polars(parsed.dataframe, dataset=dataset, symbol=symbol, interval=interval)
    except Exception as exc:
        raise BinancePipelineError("Échec adaptation dataframe Binance polars", stage="adapt", cause=exc, context={"dataset": dataset, "symbol": symbol, "interval": interval}) from exc


def _run_adapt(parsed: ParsedBinanceFile, dataset: str, symbol: str, interval: Optional[str]) -> AdaptedBinanceFrame:
    try:
        return adapt_binance_dataframe(parsed.dataframe, dataset=dataset, symbol=symbol, interval=interval)
    except Exception as exc:
        raise BinancePipelineError("Échec adaptation dataframe Binance", stage="adapt", cause=exc, context={"dataset": dataset, "symbol": symbol, "interval": interval}) from exc


def _run_qa_polars(df: Any, dataset: str, min_rows: int, null_threshold_critical: float, null_threshold_warning: float) -> QAReport:
    try:
        return run_binance_raw_qa_polars(
            df=df,
            dataset=dataset,
            min_rows=min_rows,
            null_threshold_critical=null_threshold_critical,
            null_threshold_warning=null_threshold_warning,
        )
    except Exception as exc:
        raise BinancePipelineError("Échec QA raw Binance polars", stage="qa", cause=exc, context={"dataset": dataset}) from exc


def _run_qa(df: pd.DataFrame, dataset: str, min_rows: int, null_threshold_critical: float, null_threshold_warning: float) -> QAReport:
    try:
        return run_binance_raw_qa(
            df=df,
            dataset=dataset,
            min_rows=min_rows,
            null_threshold_critical=null_threshold_critical,
            null_threshold_warning=null_threshold_warning,
        )
    except Exception as exc:
        raise BinancePipelineError("Échec QA raw Binance", stage="qa", cause=exc, context={"dataset": dataset}) from exc


def _run_bronze_write(
    df,
    dataset: str,
    symbol: str,
    date_token: str,
    interval: Optional[str],
    bronze_root: str | Path,
    overwrite: bool,
    qa_report: QAReport,
    qa_policy_name: str,
    qa_decision: dict[str, Any],
    validation_mode: str = "fast",
    compute_file_hash: bool = False,
) -> BronzeWriteResult:
    try:
        store = BronzeStore(bronze_root=bronze_root, validation_mode=validation_mode, compute_file_hash=compute_file_hash)
        if not overwrite and store.bundle_exists(dataset=dataset, symbol=symbol, date_token=date_token, interval=interval):
            return store.existing_bundle_result(dataset=dataset, symbol=symbol, date_token=date_token, interval=interval)
        return store.write_dataframe(
            df=df,
            dataset=dataset,
            symbol=symbol,
            date_token=date_token,
            interval=interval,
            overwrite=overwrite,
            qa_report={**qa_report.to_dict(), "qa_policy": qa_policy_name, "qa_decision": qa_decision},
        )
    except Exception as exc:
        raise BinancePipelineError(
            "Échec écriture bronze",
            stage="bronze_write",
            cause=exc,
            context={"dataset": dataset, "symbol": symbol, "interval": interval, "date_token": date_token},
        ) from exc
