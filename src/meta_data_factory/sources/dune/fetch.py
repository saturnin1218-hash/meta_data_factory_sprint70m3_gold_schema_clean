from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from meta_data_factory.secrets import get_secret

from .client import DuneClient
from .config import load_dune_config, select_metrics
from .cost_guard import DuneCostGuardError, build_dune_cost_plan
from .manifest import sha256_file, utc_now_iso, write_json
from .schemas import SUPPORTED_GRANULARITIES, DuneMetricConfig
from .sql_manager import load_sql, render_sql


class DuneFetchError(RuntimeError):
    pass


@dataclass
class DuneFetchResult:
    metric: str
    status: str
    raw_path: str | None = None
    manifest_path: str | None = None
    row_count: int = 0
    query_id: int | None = None
    execution_id: str | None = None
    query_hash: str | None = None
    skipped_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric": self.metric,
            "status": self.status,
            "raw_path": self.raw_path,
            "manifest_path": self.manifest_path,
            "row_count": self.row_count,
            "query_id": self.query_id,
            "execution_id": self.execution_id,
            "query_hash": self.query_hash,
            "skipped_reason": self.skipped_reason,
        }


def _date_token(start: str) -> str:
    return datetime.fromisoformat(start[:10]).strftime("%Y-%m")


def _output_paths(raw_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(raw_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.json", base / f"{stem}.manifest.json"


def _execution_id(payload: dict[str, Any]) -> str:
    value = payload.get("execution_id") or payload.get("executionId")
    if not value:
        raise DuneFetchError(f"Réponse Dune sans execution_id: {payload}")
    return str(value)


def _extract_times(*payloads: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for payload in payloads:
        for key in ("submitted_at", "execution_started_at", "execution_ended_at", "expires_at"):
            if key in payload and payload[key] is not None:
                out[key] = payload[key]
    return out


def _write_raw(metric_cfg: DuneMetricConfig, *, raw_path: Path, manifest_path: Path, rows: list[dict[str, Any]], manifest: dict[str, Any], overwrite: bool) -> DuneFetchResult:
    raw_payload = {
        "source": "dune",
        "metric": metric_cfg.metric,
        "rows": rows,
        "metadata": manifest.get("dune_result_metadata", {}),
    }
    write_json(raw_path, raw_payload, overwrite=overwrite)
    manifest["raw_path"] = str(raw_path)
    manifest["raw_sha256"] = sha256_file(raw_path)
    write_json(manifest_path, manifest, overwrite=overwrite)
    return DuneFetchResult(
        metric=metric_cfg.metric,
        status="downloaded",
        raw_path=str(raw_path),
        manifest_path=str(manifest_path),
        row_count=len(rows),
        query_id=metric_cfg.query_id,
        execution_id=manifest.get("execution_id"),
        query_hash=manifest.get("query_hash"),
    )


def fetch_dune_metric(
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    raw_root: str | Path = "data_raw",
    granularity: str | None = None,
    api_key: str | None = None,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    overwrite: bool = False,
    reuse_raw: bool = False,
    mode: str = "sql-direct",
    timeout: float = 60.0,
    poll_interval: float = 5.0,
    max_wait_sec: float = 1800.0,
    result_limit: int = 10000,
    max_rows: int | None = None,
    force_dune_execute: bool = False,
) -> DuneFetchResult:
    gran = granularity or metric_cfg.granularity
    if gran not in SUPPORTED_GRANULARITIES:
        raise DuneFetchError(f"Granularité Dune non supportée: {gran}. Attendu: {sorted(SUPPORTED_GRANULARITIES)}")
    raw_path, manifest_path = _output_paths(raw_root, metric_cfg.metric, gran, start)
    local_sql = load_sql(metric_cfg.metric, metric_cfg.sql_path)
    if raw_path.exists() and manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            row_count = int(manifest.get("row_count", 0))
        except Exception:
            manifest = {}
            row_count = 0
        manifest_matches = (
            manifest.get("query_hash") == local_sql.query_hash
            and str(manifest.get("start")) == start
            and str(manifest.get("end")) == end
        )
        if (reuse_raw or manifest_matches) and not force_dune_execute:
            return DuneFetchResult(metric=metric_cfg.metric, status="skipped_exists", raw_path=str(raw_path), manifest_path=str(manifest_path), row_count=row_count, query_id=metric_cfg.query_id, query_hash=local_sql.query_hash, skipped_reason="strict_cache")
        if overwrite and not force_dune_execute:
            raise DuneFetchError(
                f"RAW Dune existe déjà pour {metric_cfg.metric} ({raw_path}). Pour éviter une consommation de crédits accidentelle, "
                "l'overwrite réel de Dune nécessite --force-dune-execute. Sinon utilise --reuse-raw."
            )
    resolved_api_key = get_secret("DUNE_API_KEY", explicit_value=api_key, required=True, min_length=8)
    assert resolved_api_key is not None
    client = DuneClient(resolved_api_key, timeout=timeout)
    params = {"start_date": start, "end_date": end, "granularity": SUPPORTED_GRANULARITIES[gran]}

    if mode == "query-id":
        if not metric_cfg.query_id:
            raise DuneFetchError(f"Mode query-id demandé mais query_id absent pour {metric_cfg.metric}")
        exec_payload = client.execute_query(metric_cfg.query_id, parameters=params, performance=metric_cfg.performance)
    elif mode == "sql-direct":
        sql = render_sql(local_sql.sql, start=start, end=end, granularity=SUPPORTED_GRANULARITIES[gran])
        exec_payload = client.execute_sql(sql, performance=metric_cfg.performance)
    else:
        raise DuneFetchError(f"Mode Dune inconnu: {mode}")

    execution_id = _execution_id(exec_payload)
    status_payload = client.wait_for_completion(execution_id, poll_interval=poll_interval, max_wait_sec=max_wait_sec)
    rows, result_payload = client.fetch_all_results(execution_id, limit=result_limit, max_rows=max_rows)

    result_meta = {}
    result_root = result_payload.get("result", result_payload)
    if isinstance(result_root, dict):
        result_meta = result_root.get("metadata", {}) or {}

    manifest = {
        "storage_layer": "raw",
        "source": "dune",
        "schema_version": "dune_raw_v1",
        "metric": metric_cfg.metric,
        "output_metrics": list(metric_cfg.output_metrics or (metric_cfg.metric,)),
        "granularity": gran,
        "query_id": metric_cfg.query_id if mode == "query-id" else 0,
        "execution_id": execution_id,
        "query_hash": local_sql.query_hash,
        "sql_path": str(local_sql.path),
        "mode": mode,
        "parameters": params,
        "start": start,
        "end": end,
        "row_count": len(rows),
        "publication_lag": metric_cfg.publication_lag,
        "tolerance": metric_cfg.tolerance,
        "unit": metric_cfg.unit,
        "created_at": utc_now_iso(),
        "executed_at": status_payload.get("execution_ended_at") or status_payload.get("submitted_at") or exec_payload.get("submitted_at") or utc_now_iso(),
        "dune_execution_payload": {k: v for k, v in exec_payload.items() if k.lower() not in {"api_key"}},
        "dune_status_payload": status_payload,
        "dune_result_metadata": result_meta,
        **_extract_times(exec_payload, status_payload),
        "cost_guardrails": {"result_limit": result_limit, "max_rows": max_rows},
        "pit_policy": "available_at=executed_at; effective_available_at=available_at+publication_lag (Bronze/Silver stage)",
    }
    return _write_raw(metric_cfg, raw_path=raw_path, manifest_path=manifest_path, rows=rows, manifest=manifest, overwrite=overwrite)


def fetch_many_dune_metrics(
    metrics: list[str] | None,
    *,
    start: str,
    end: str,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    granularity: str | None = None,
    api_key: str | None = None,
    overwrite: bool = False,
    reuse_raw: bool = False,
    mode: str = "sql-direct",
    timeout: float = 60.0,
    poll_interval: float = 5.0,
    max_wait_sec: float = 1800.0,
    result_limit: int = 10000,
    max_rows: int | None = None,
    dry_run_cost_plan: bool = False,
    force_dune_execute: bool = False,
    max_dune_queries_per_run: int | None = 1,
    max_dune_days_per_run: int | None = 31,
) -> list[DuneFetchResult] | dict[str, Any]:
    plan = build_dune_cost_plan(
        metrics,
        start=start,
        end=end,
        config_path=config_path,
        raw_root=raw_root,
        granularity=granularity,
        max_dune_queries_per_run=max_dune_queries_per_run,
        max_dune_days_per_run=max_dune_days_per_run,
        force_dune_execute=force_dune_execute,
        overwrite=overwrite,
    )
    if dry_run_cost_plan:
        return plan
    config = load_dune_config(config_path)
    selected = select_metrics(config, metrics)
    plan_items = {item["metric"]: item for item in plan.get("items", [])}
    results: list[DuneFetchResult] = []
    for metric_cfg in selected:
        item = plan_items.get(metric_cfg.metric, {})
        if item.get("action") == "reuse_raw":
            results.append(DuneFetchResult(metric=metric_cfg.metric, status="skipped_exists", raw_path=item.get("raw_path"), manifest_path=item.get("manifest_path"), row_count=int(item.get("row_count") or 0), query_id=metric_cfg.query_id, query_hash=item.get("query_hash"), skipped_reason="strict_cache"))
            continue
        results.append(fetch_dune_metric(metric_cfg, start=start, end=end, raw_root=raw_root, granularity=granularity, api_key=api_key, config_path=config_path, overwrite=overwrite, reuse_raw=reuse_raw, mode=mode, timeout=timeout, poll_interval=poll_interval, max_wait_sec=max_wait_sec, result_limit=result_limit, max_rows=max_rows, force_dune_execute=force_dune_execute))
    return results
