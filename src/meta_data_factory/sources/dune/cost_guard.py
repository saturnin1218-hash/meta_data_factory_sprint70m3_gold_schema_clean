from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

from .config import load_dune_config, select_metrics
from .schemas import DuneMetricConfig, SUPPORTED_GRANULARITIES
from .sql_manager import load_sql


class DuneCostGuardError(RuntimeError):
    pass


@dataclass(frozen=True)
class DuneCostPlanItem:
    metric: str
    output_metrics: tuple[str, ...]
    status: str
    action: str
    raw_path: str
    manifest_path: str
    query_hash: str
    row_count: int = 0
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric": self.metric,
            "output_metrics": list(self.output_metrics),
            "status": self.status,
            "action": self.action,
            "raw_path": self.raw_path,
            "manifest_path": self.manifest_path,
            "query_hash": self.query_hash,
            "row_count": self.row_count,
            "reason": self.reason,
        }


def _date_token(start: str) -> str:
    return datetime.fromisoformat(start[:10]).strftime("%Y-%m")


def output_paths(raw_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(raw_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.json", base / f"{stem}.manifest.json"


def count_days(start: str, end: str) -> int:
    s = date.fromisoformat(start[:10])
    e = date.fromisoformat(end[:10])
    if e <= s:
        raise DuneCostGuardError(f"Période Dune invalide: start={start}, end={end}")
    return (e - s).days


def _manifest_matches(manifest: dict[str, Any], *, start: str, end: str, granularity: str, query_hash: str) -> tuple[bool, str | None]:
    if manifest.get("query_hash") != query_hash:
        return False, "query_hash_changed"
    if str(manifest.get("start")) != start or str(manifest.get("end")) != end:
        return False, "date_range_changed"
    params = manifest.get("parameters", {}) if isinstance(manifest.get("parameters", {}), dict) else {}
    expected_g = SUPPORTED_GRANULARITIES.get(granularity, granularity)
    if str(manifest.get("granularity")) != granularity and str(params.get("granularity")) != expected_g:
        return False, "granularity_changed"
    return True, None


def build_dune_cost_plan(
    metrics: list[str] | None,
    *,
    start: str,
    end: str,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    granularity: str | None = None,
    max_dune_queries_per_run: int | None = 1,
    max_dune_days_per_run: int | None = 31,
    force_dune_execute: bool = False,
    overwrite: bool = False,
) -> dict[str, Any]:
    config = load_dune_config(config_path)
    selected = select_metrics(config, metrics)
    day_count = count_days(start, end)
    if max_dune_days_per_run is not None and day_count > max_dune_days_per_run and not force_dune_execute:
        raise DuneCostGuardError(
            f"Garde-fou crédits Dune: {day_count} jours demandés > max_dune_days_per_run={max_dune_days_per_run}. "
            "Découpe en mois/jours ou ajoute --force-dune-execute."
        )

    gran = granularity or (selected[0].granularity if selected else "1d")
    if gran not in SUPPORTED_GRANULARITIES:
        raise DuneCostGuardError(f"Granularité Dune non supportée: {gran}")

    items: list[DuneCostPlanItem] = []
    executable_count = 0
    for metric_cfg in selected:
        metric_gran = granularity or metric_cfg.granularity
        raw_path, manifest_path = output_paths(raw_root, metric_cfg.metric, metric_gran, start)
        local_sql = load_sql(metric_cfg.metric, metric_cfg.sql_path)
        status = "would_execute"
        action = "execute_dune_api"
        reason: str | None = None
        row_count = 0

        if raw_path.exists() and manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                row_count = int(manifest.get("row_count", 0))
                matches, mismatch = _manifest_matches(manifest, start=start, end=end, granularity=metric_gran, query_hash=local_sql.query_hash)
                if matches:
                    status = "cache_hit"
                    action = "reuse_raw"
                    reason = "manifest_matches_query_hash_parameters"
                else:
                    reason = mismatch
                    if overwrite and not force_dune_execute:
                        status = "blocked_overwrite_requires_force"
                        action = "blocked"
                    else:
                        status = "would_execute"
                        action = "execute_dune_api"
            except Exception as exc:
                reason = f"manifest_unreadable:{exc}"
                if overwrite and not force_dune_execute:
                    status = "blocked_overwrite_requires_force"
                    action = "blocked"
                else:
                    status = "would_execute"
                    action = "execute_dune_api"

        if action == "execute_dune_api":
            executable_count += 1

        items.append(
            DuneCostPlanItem(
                metric=metric_cfg.metric,
                output_metrics=metric_cfg.output_metrics or (metric_cfg.metric,),
                status=status,
                action=action,
                raw_path=str(raw_path),
                manifest_path=str(manifest_path),
                query_hash=local_sql.query_hash,
                row_count=row_count,
                reason=reason,
            )
        )

    if max_dune_queries_per_run is not None and executable_count > max_dune_queries_per_run and not force_dune_execute:
        raise DuneCostGuardError(
            f"Garde-fou crédits Dune: {executable_count} requêtes Dune seraient exécutées > max_dune_queries_per_run={max_dune_queries_per_run}. "
            "Utilise le corepack mutualisé, réduis --metrics, ou ajoute --force-dune-execute."
        )

    blocked = [i for i in items if i.action == "blocked"]
    if blocked:
        names = ", ".join(i.metric for i in blocked)
        raise DuneCostGuardError(
            f"Overwrite Dune bloqué pour éviter une consommation de crédits accidentelle: {names}. "
            "Ajoute --force-dune-execute pour relancer vraiment l'API Dune."
        )

    return {
        "status": "ok",
        "schema_version": "dune_cost_plan_v1",
        "start": start,
        "end": end,
        "day_count": day_count,
        "granularity": gran,
        "selected_metrics": [m.metric for m in selected],
        "dune_api_executions_planned": executable_count,
        "cache_hits": len([i for i in items if i.action == "reuse_raw"]),
        "max_dune_queries_per_run": max_dune_queries_per_run,
        "max_dune_days_per_run": max_dune_days_per_run,
        "force_dune_execute": force_dune_execute,
        "items": [i.to_dict() for i in items],
        "recommendation": "OK" if executable_count == 0 else "Vérifier le coût Dune avant exécution; préférer dune_corepack_v1 en 1d.",
    }
