from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from .config import load_dune_config, select_metrics
from .manifest import sha256_file, utc_now_iso, write_json
from .schemas import BRONZE_REQUIRED_COLUMNS, RAW_REQUIRED_COLUMNS, DuneMetricConfig


class DuneBronzeError(RuntimeError):
    pass


@dataclass
class DuneBronzeResult:
    metric: str
    status: str
    bronze_path: str | None = None
    manifest_path: str | None = None
    row_count: int = 0
    skipped_reason: str | None = None
    errors: list[str] | None = None
    warnings: list[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric": self.metric,
            "status": self.status,
            "bronze_path": self.bronze_path,
            "manifest_path": self.manifest_path,
            "row_count": self.row_count,
            "skipped_reason": self.skipped_reason,
            "errors": self.errors or [],
            "warnings": self.warnings or [],
        }


def _date_token(start: str) -> str:
    return pd.Timestamp(start[:10]).strftime("%Y-%m")


def _raw_paths(raw_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(raw_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.json", base / f"{stem}.manifest.json"


def _bronze_paths(bronze_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(bronze_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.parquet", base / f"{stem}.manifest.json"


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise DuneBronzeError(f"RAW Dune introuvable: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise DuneBronzeError(f"RAW Dune JSON illisible: {path}: {exc}") from exc


def _parse_lag(value: str | None) -> pd.Timedelta:
    try:
        return pd.to_timedelta(value or "4h")
    except Exception as exc:
        raise DuneBronzeError(f"publication_lag Dune invalide: {value}") from exc


def _normalise_timestamp(series: pd.Series) -> pd.Series:
    ts = pd.to_datetime(series, utc=True, errors="coerce")
    return ts.dt.floor("s")


def _canonical_rows(raw_payload: dict[str, Any]) -> list[dict[str, Any]]:
    rows = raw_payload.get("rows")
    if rows is None and isinstance(raw_payload.get("result"), dict):
        rows = raw_payload["result"].get("rows")
    if rows is None:
        rows = raw_payload.get("data")
    if not isinstance(rows, list):
        raise DuneBronzeError("RAW Dune sans liste rows/data exploitable")
    return rows


def raw_to_bronze_frame(
    raw_payload: dict[str, Any],
    raw_manifest: dict[str, Any],
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    granularity: str | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    rows = _canonical_rows(raw_payload)
    df = pd.DataFrame(rows)
    errors: list[str] = []
    warnings: list[str] = []

    missing = sorted(RAW_REQUIRED_COLUMNS.difference(df.columns))
    if missing:
        raise DuneBronzeError(f"Colonnes RAW Dune manquantes pour {metric_cfg.metric}: {missing}")

    gran = granularity or str(raw_manifest.get("granularity") or metric_cfg.granularity)
    expected_metrics = set(metric_cfg.output_metrics or (metric_cfg.metric,))
    df = df.copy()
    df["timestamp"] = _normalise_timestamp(df["timestamp"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["metric_name"] = df["metric_name"].astype(str)
    df["chain"] = df["chain"].astype(str)
    df["asset"] = df["asset"].astype(str)
    df["unit"] = df["unit"].astype(str)
    df["granularity"] = df["granularity"].astype(str)

    if df["timestamp"].isna().any():
        errors.append(f"timestamp invalide: {int(df['timestamp'].isna().sum())} lignes")
    if df["value"].isna().any():
        errors.append(f"value non numérique/NaN: {int(df['value'].isna().sum())} lignes")
    wrong_metric = df.loc[~df["metric_name"].isin(expected_metrics), "metric_name"].dropna().unique().tolist()
    if wrong_metric:
        errors.append(f"metric_name inattendu: {wrong_metric[:5]} attendu_un_de={sorted(expected_metrics)}")
    wrong_gran = df.loc[~df["granularity"].isin({gran, "hour" if gran == "1h" else gran, "day" if gran == "1d" else gran}), "granularity"].dropna().unique().tolist()
    if wrong_gran:
        errors.append(f"granularity inattendue: {wrong_gran[:5]} attendu={gran}")

    start_ts = pd.Timestamp(start, tz="UTC")
    end_ts = pd.Timestamp(end, tz="UTC")
    outside = ((df["timestamp"] < start_ts) | (df["timestamp"] >= end_ts)).sum()
    if outside:
        warnings.append(f"{int(outside)} lignes hors fenêtre [{start}, {end}) conservées pour traçabilité")

    dup_cols = ["timestamp", "metric_name", "chain", "asset"]
    dup_count = int(df.duplicated(dup_cols).sum())
    if dup_count:
        errors.append(f"doublons Bronze sur {dup_cols}: {dup_count}")

    executed_at_raw = raw_manifest.get("executed_at") or raw_manifest.get("execution_ended_at") or raw_manifest.get("submitted_at")
    executed_at = pd.to_datetime(executed_at_raw, utc=True, errors="coerce")
    if pd.isna(executed_at):
        errors.append(f"executed_at indisponible ou invalide dans manifest RAW: {executed_at_raw}")
        executed_at = pd.Timestamp.utcnow().tz_convert("UTC") if pd.Timestamp.utcnow().tzinfo else pd.Timestamp.utcnow().tz_localize("UTC")

    publication_lag = raw_manifest.get("publication_lag") or metric_cfg.publication_lag
    lag = _parse_lag(str(publication_lag))
    available_at = executed_at.floor("s")
    effective_available_at = (available_at + lag).floor("s")

    df["available_at"] = available_at
    df["effective_available_at"] = effective_available_at
    df["_dune_query_id"] = raw_manifest.get("query_id") or metric_cfg.query_id or 0
    df["_dune_execution_id"] = str(raw_manifest.get("execution_id") or "")
    df["_dune_query_hash"] = str(raw_manifest.get("query_hash") or "")
    df["_dune_executed_at"] = available_at
    df["_dune_publication_lag"] = str(publication_lag)
    df["_dune_source"] = "dune"
    df["_dune_raw_sha256"] = str(raw_manifest.get("raw_sha256") or "")
    df["_dune_age_seconds"] = (df["timestamp"] - df["effective_available_at"]).dt.total_seconds()

    negative_age_count = int((df["_dune_age_seconds"] < 0).sum())
    # En Bronze, les valeurs historiques ont souvent timestamp < executed_at: ce n'est pas bloquant.
    # Le contrôle bloquant negative_age_count appartient au merge Silver, où timestamp décisionnel >= effective_available_at.
    if negative_age_count:
        warnings.append(f"Bronze contient {negative_age_count} lignes avec timestamp < effective_available_at; attendu pour backfill historique, contrôlé au merge Silver")

    if errors:
        raise DuneBronzeError("; ".join(errors))

    df = df.sort_values(["timestamp", "metric_name", "chain", "asset"]).reset_index(drop=True)
    columns = [c for c in BRONZE_REQUIRED_COLUMNS if c in df.columns] + [c for c in df.columns if c not in BRONZE_REQUIRED_COLUMNS]
    df = df[columns]
    diagnostics = {
        "errors": errors,
        "warnings": warnings,
        "row_count": int(len(df)),
        "timestamp_min": None if df.empty else df["timestamp"].min().isoformat(),
        "timestamp_max": None if df.empty else df["timestamp"].max().isoformat(),
        "duplicate_count": dup_count,
        "negative_age_count_bronze_backfill_expected": negative_age_count,
        "null_value_count": int(df["value"].isna().sum()) if "value" in df else 0,
        "coverage_non_null_value": float(df["value"].notna().mean()) if len(df) else 0.0,
        "effective_available_at": effective_available_at.isoformat(),
    }
    return df, diagnostics


def write_dune_bronze_metric(
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    granularity: str | None = None,
    overwrite: bool = False,
    reuse_bronze: bool = False,
) -> DuneBronzeResult:
    gran = granularity or metric_cfg.granularity
    raw_path, raw_manifest_path = _raw_paths(raw_root, metric_cfg.metric, gran, start)
    bronze_path, bronze_manifest_path = _bronze_paths(bronze_root, metric_cfg.metric, gran, start)
    if reuse_bronze and bronze_path.exists() and bronze_manifest_path.exists() and not overwrite:
        try:
            manifest = _read_json(bronze_manifest_path)
            row_count = int(manifest.get("row_count", 0))
        except Exception:
            row_count = 0
        return DuneBronzeResult(metric=metric_cfg.metric, status="skipped_exists", bronze_path=str(bronze_path), manifest_path=str(bronze_manifest_path), row_count=row_count, skipped_reason="reuse_bronze")

    raw_payload = _read_json(raw_path)
    raw_manifest = _read_json(raw_manifest_path)
    df, diagnostics = raw_to_bronze_frame(raw_payload, raw_manifest, metric_cfg, start=start, end=end, granularity=gran)

    if bronze_path.exists() and not overwrite:
        raise FileExistsError(f"Fichier Bronze existant: {bronze_path}. Utilise --overwrite ou --reuse-bronze.")
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = bronze_path.with_suffix(bronze_path.suffix + ".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(bronze_path)

    manifest = {
        "storage_layer": "bronze",
        "source": "dune",
        "schema_version": "dune_bronze_v1",
        "metric": metric_cfg.metric,
        "output_metrics": list(metric_cfg.output_metrics or (metric_cfg.metric,)),
        "granularity": gran,
        "start": start,
        "end": end,
        "row_count": int(len(df)),
        "columns": list(df.columns),
        "dtypes": {c: str(t) for c, t in df.dtypes.items()},
        "bronze_path": str(bronze_path),
        "bronze_sha256": sha256_file(bronze_path),
        "raw_path": str(raw_path),
        "raw_manifest_path": str(raw_manifest_path),
        "raw_sha256": raw_manifest.get("raw_sha256"),
        "query_id": raw_manifest.get("query_id") or metric_cfg.query_id,
        "execution_id": raw_manifest.get("execution_id"),
        "query_hash": raw_manifest.get("query_hash"),
        "executed_at": raw_manifest.get("executed_at"),
        "publication_lag": raw_manifest.get("publication_lag") or metric_cfg.publication_lag,
        "tolerance": raw_manifest.get("tolerance") or metric_cfg.tolerance,
        "available_at_policy": "available_at = raw.executed_at",
        "effective_available_at_policy": "effective_available_at = available_at + publication_lag",
        "qa": diagnostics,
        "created_at": utc_now_iso(),
    }
    write_json(bronze_manifest_path, manifest, overwrite=overwrite)
    return DuneBronzeResult(metric=metric_cfg.metric, status="written", bronze_path=str(bronze_path), manifest_path=str(bronze_manifest_path), row_count=int(len(df)), warnings=diagnostics.get("warnings", []))


def write_many_dune_bronze(
    metrics: list[str] | None,
    *,
    start: str,
    end: str,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    granularity: str | None = None,
    overwrite: bool = False,
    reuse_bronze: bool = False,
) -> list[DuneBronzeResult]:
    config = load_dune_config(config_path)
    selected = select_metrics(config, metrics)
    results: list[DuneBronzeResult] = []
    for metric_cfg in selected:
        results.append(write_dune_bronze_metric(metric_cfg, start=start, end=end, raw_root=raw_root, bronze_root=bronze_root, granularity=granularity, overwrite=overwrite, reuse_bronze=reuse_bronze))
    return results
