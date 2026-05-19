from __future__ import annotations

import json
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from meta_data_factory.sources.dune.config import load_dune_config, select_metrics
from meta_data_factory.sources.dune.schemas import DUNE_CORE_METRICS, DuneMetricConfig


class DuneSilverError(RuntimeError):
    pass


@dataclass(frozen=True)
class DuneSilverResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    metrics: list[str]
    negative_age_count: int
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _clean(value: Any) -> str:
    text = str(value).strip().lower()
    text = re.sub(r"[^a-z0-9_]+", "_", text)
    return text.strip("_") or "unknown"


def _date_token_bounds(date_token: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    try:
        start = pd.Timestamp(f"{date_token}-01", tz="UTC")
        end = start + pd.offsets.MonthBegin(1)
        return start, end
    except Exception as exc:
        raise DuneSilverError(f"date_token invalide {date_token!r}; attendu YYYY-MM") from exc


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp.parquet")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _atomic_write_json(payload: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    os.replace(tmp, path)


def _parse_lag(value: str | None) -> pd.Timedelta:
    try:
        lag = pd.to_timedelta(value or "4h")
    except Exception as exc:
        raise DuneSilverError(f"publication_lag Dune invalide: {value}") from exc
    if lag < pd.Timedelta(0):
        raise DuneSilverError("publication_lag Dune négatif interdit")
    return lag


class DuneSilverIntegrator:
    """Causal/PIT-aware enrichment of an existing Silver file with Dune Bronze rows.

    Sprint 59.3 deliberately exports only raw Dune metric values plus provenance
    columns. Derived features are excluded from this module.
    """

    def __init__(
        self,
        *,
        binance_silver_root: str | Path = "data_silver",
        dune_bronze_root: str | Path = "data_bronze",
        output_root: str | Path = "data_silver_dune",
    ) -> None:
        self.binance_silver_root = Path(binance_silver_root)
        self.dune_bronze_root = Path(dune_bronze_root)
        self.output_root = Path(output_root)

    def _base_silver_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        root = self.binance_silver_root / symbol.upper() / interval / year / month
        candidates = [
            root / f"silver_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
            root / f"silver_defillama_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
            root / f"silver_yfinance_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
            root / f"silver_dune_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
        ]
        for path in candidates:
            if path.exists():
                return path
        return candidates[0]

    def _output_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        return self.output_root / symbol.upper() / interval / year / month / f"silver_dune_merged_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _manifest_path(self, symbol: str, interval: str, date_token: str) -> Path:
        return self._output_path(symbol, interval, date_token).with_suffix(".manifest.json")

    def _load_base_silver(self, symbol: str, interval: str, date_token: str) -> pd.DataFrame:
        path = self._base_silver_path(symbol, interval, date_token)
        if not path.exists():
            raise DuneSilverError(f"Silver de base introuvable: {path}")
        df = pd.read_parquet(path)
        if "timestamp" not in df.columns:
            raise DuneSilverError(f"Silver de base sans colonne timestamp: {path}")
        out = df.copy()
        out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True, errors="coerce")
        out = out.loc[out["timestamp"].notna()].copy()
        if out.empty:
            raise DuneSilverError(f"Silver de base vide après parsing timestamp: {path}")
        return out.sort_values("timestamp", kind="stable").reset_index(drop=True)

    def _bronze_path(self, metric: str, granularity: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        return self.dune_bronze_root / "dune" / metric / granularity / year / month / f"dune_{metric}_{granularity}_{date_token}.parquet"

    def _candidate_bronze_paths(self, metric: str, granularity: str, date_token: str, bundle_metric: str | None = None) -> list[Path]:
        candidates = [self._bronze_path(metric, granularity, date_token)]
        if bundle_metric and bundle_metric != metric:
            candidates.append(self._bronze_path(bundle_metric, granularity, date_token))
        # Sprint60 default fallback: allow a single cost-optimized Core Pack Bronze file to serve all core metrics.
        if "dune_corepack_v1" not in {metric, bundle_metric}:
            candidates.append(self._bronze_path("dune_corepack_v1", granularity, date_token))
        return candidates

    def _load_metric_bronze(
        self,
        cfg: DuneMetricConfig,
        *,
        date_token: str,
        request_start: pd.Timestamp,
        request_end: pd.Timestamp,
        granularity: str,
        publication_lag: str | None,
        availability_mode: str,
        pit_as_of: pd.Timestamp,
        bundle_metric: str | None = None,
    ) -> tuple[pd.DataFrame | None, dict[str, Any]]:
        candidates = self._candidate_bronze_paths(cfg.metric, granularity, date_token, bundle_metric=bundle_metric)
        path = next((p for p in candidates if p.exists()), candidates[0])
        diagnostics: dict[str, Any] = {
            "metric": cfg.metric,
            "available": False,
            "path": str(path),
            "candidate_paths": [str(p) for p in candidates],
            "granularity": granularity,
            "availability_mode": availability_mode,
        }
        if not path.exists():
            diagnostics["reason"] = "no bronze parquet found"
            return None, diagnostics
        try:
            raw = pd.read_parquet(path)
        except Exception as exc:
            raise DuneSilverError(f"Lecture Bronze Dune impossible: {path}: {exc}") from exc
        if raw.empty:
            diagnostics["reason"] = "empty bronze parquet"
            return None, diagnostics
        required = {"timestamp", "metric_name", "chain", "asset", "value"}
        missing = sorted(required.difference(raw.columns))
        if missing:
            diagnostics["reason"] = f"missing required columns: {missing}"
            return None, diagnostics

        df = raw.copy()
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.loc[df["timestamp"].notna() & df["value"].notna()].copy()
        df = df.loc[df["metric_name"].astype(str) == cfg.metric].copy()
        # Keep enough context around the target month for asof boundary conditions.
        df = df.loc[(df["timestamp"] >= request_start - pd.Timedelta(days=3)) & (df["timestamp"] < request_end + pd.Timedelta(days=3))].copy()
        if df.empty:
            diagnostics["reason"] = "no rows after timestamp/metric/value filter"
            return None, diagnostics

        lag = _parse_lag(publication_lag or cfg.publication_lag)
        if availability_mode == "reconstructed_hourly":
            # Backtest-friendly, causality-preserving reconstruction: an hourly Dune
            # observation at t is usable only after t + publication_lag. This avoids
            # future-observation leakage when historical API exports were executed later.
            df["dune_effective_available_at"] = df["timestamp"] + lag
        elif availability_mode == "bronze_strict":
            if "effective_available_at" not in df.columns:
                diagnostics["reason"] = "missing bronze effective_available_at"
                return None, diagnostics
            df["dune_effective_available_at"] = pd.to_datetime(df["effective_available_at"], utc=True, errors="coerce")
        else:
            raise DuneSilverError("availability_mode doit être 'reconstructed_hourly' ou 'bronze_strict'")
        df = df.loc[df["dune_effective_available_at"].notna()].copy()
        df = df.loc[df["dune_effective_available_at"] <= pit_as_of].copy()
        if df.empty:
            diagnostics["reason"] = "no rows after PIT as_of filter"
            return None, diagnostics

        df["_series_key"] = (
            "dune_"
            + df["metric_name"].map(_clean)
            + "_"
            + df["chain"].map(_clean)
            + "_"
            + df["asset"].map(_clean)
        )
        dup_count = int(df.duplicated(["dune_effective_available_at", "_series_key"]).sum())
        if dup_count:
            raise DuneSilverError(f"Doublons Dune {cfg.metric} sur effective_available_at/_series_key: {dup_count}")

        frames: list[pd.DataFrame] = []
        for key, part in df.groupby("_series_key", sort=True):
            part = part.sort_values("dune_effective_available_at", kind="stable").copy()
            value_col = f"{key}_value"
            ts_col = f"{key}_source_timestamp"
            eff_col = f"{key}_effective_available_at"
            age_col = f"{key}_age_seconds"
            query_col = f"{key}_query_id"
            exec_col = f"{key}_execution_id"
            one = pd.DataFrame(
                {
                    "dune_effective_available_at": part["dune_effective_available_at"],
                    value_col: part["value"].astype(float),
                    ts_col: part["timestamp"],
                    eff_col: part["dune_effective_available_at"],
                    query_col: part.get("_dune_query_id", pd.Series([None] * len(part), index=part.index)).astype(str),
                    exec_col: part.get("_dune_execution_id", pd.Series([None] * len(part), index=part.index)).astype(str),
                }
            )
            # age is filled after the asof merge because it depends on the left timestamp.
            one[age_col] = pd.NA
            frames.append(one)
        merged = None
        for frame in frames:
            if merged is None:
                merged = frame
            else:
                merged = pd.merge(merged, frame, on="dune_effective_available_at", how="outer", sort=True)
        assert merged is not None
        merged = merged.sort_values("dune_effective_available_at", kind="stable").reset_index(drop=True)
        diagnostics.update(
            {
                "available": True,
                "row_count": int(len(df)),
                "wide_row_count": int(len(merged)),
                "series_count": len(frames),
                "series_columns": sorted([c for c in merged.columns if c.endswith("_value")]),
                "timestamp_min": df["timestamp"].min().isoformat(),
                "timestamp_max": df["timestamp"].max().isoformat(),
                "effective_available_at_min": df["dune_effective_available_at"].min().isoformat(),
                "effective_available_at_max": df["dune_effective_available_at"].max().isoformat(),
                "duplicate_count": dup_count,
                "publication_lag": str(lag),
            }
        )
        return merged, diagnostics

    def merge_symbol_period(
        self,
        *,
        symbol: str,
        interval: str,
        date_token: str,
        metrics: list[str] | None = None,
        config_path: str | Path = "config/dune/dune_metrics.yml",
        granularity: str = "1h",
        overwrite: bool = False,
        reuse_silver: bool = False,
        tolerance: str | None = None,
        publication_lag: str | None = None,
        availability_mode: str = "reconstructed_hourly",
        pit_as_of_time: str | None = None,
    ) -> DuneSilverResult:
        started = time.perf_counter()
        metric_names = metrics or sorted(DUNE_CORE_METRICS)
        out_path = self._output_path(symbol, interval, date_token)
        manifest_path = self._manifest_path(symbol, interval, date_token)
        if reuse_silver and out_path.exists() and manifest_path.exists() and not overwrite:
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                return DuneSilverResult(
                    symbol=symbol.upper(), interval=interval, date_token=date_token,
                    output_path=str(out_path), manifest_path=str(manifest_path),
                    row_count=int(manifest.get("row_count", 0)), column_count=int(manifest.get("column_count", 0)),
                    metrics=list(manifest.get("dune", {}).get("metrics", metric_names)),
                    negative_age_count=int(manifest.get("dune", {}).get("negative_age_count", 0)),
                    duration_sec=0.0, reused=True,
                )
            except Exception:
                pass
        if out_path.exists() and not overwrite:
            raise FileExistsError(f"Silver Dune existante: {out_path}. Utilise --overwrite ou --reuse-silver.")

        base = self._load_base_silver(symbol, interval, date_token)
        request_start, request_end = _date_token_bounds(date_token)
        pit_as_of = pd.to_datetime(pit_as_of_time, utc=True) if pit_as_of_time else pd.Timestamp.utcnow()
        if pit_as_of.tzinfo is None:
            pit_as_of = pit_as_of.tz_localize("UTC")
        else:
            pit_as_of = pit_as_of.tz_convert("UTC")
        all_config = load_dune_config(config_path)
        cfgs = select_metrics(all_config, metric_names)
        bundle_by_metric: dict[str, str] = {}
        for bundle_name, bundle_cfg in all_config.items():
            outputs = set(bundle_cfg.output_metrics or (bundle_cfg.metric,))
            if bundle_cfg.metric != bundle_name or len(outputs) > 1 or bundle_name.startswith("dune_corepack"):
                for output_metric in outputs:
                    bundle_by_metric.setdefault(output_metric, bundle_name)
        tolerance_td = pd.to_timedelta(tolerance or "48h")
        if tolerance_td < pd.Timedelta(0):
            raise DuneSilverError("tolerance Dune négative interdite")

        out = base.sort_values("timestamp", kind="stable").reset_index(drop=True)
        diagnostics: dict[str, Any] = {
            "source": "dune",
            "schema_version": "dune_silver_v1",
            "metrics": metric_names,
            "granularity": granularity,
            "availability_mode": availability_mode,
            "tolerance": str(tolerance_td),
            "pit_as_of_time": pit_as_of.isoformat(),
            "feature_scope": "raw_values_only_no_derived_features",
            "metric_diagnostics": {},
        }
        total_negative = 0
        joined_value_cols: list[str] = []
        for cfg in cfgs:
            right, diag = self._load_metric_bronze(
                cfg,
                date_token=date_token,
                request_start=request_start,
                request_end=request_end,
                granularity=granularity,
                publication_lag=publication_lag,
                availability_mode=availability_mode,
                pit_as_of=pit_as_of,
                bundle_metric=bundle_by_metric.get(cfg.metric),
            )
            if right is None:
                diagnostics["metric_diagnostics"][cfg.metric] = diag
                continue
            left = out.sort_values("timestamp", kind="stable").reset_index(drop=True)
            right = right.sort_values("dune_effective_available_at", kind="stable").reset_index(drop=True)
            merged = pd.merge_asof(
                left,
                right,
                left_on="timestamp",
                right_on="dune_effective_available_at",
                direction="backward",
                tolerance=tolerance_td,
            )
            # Fill age columns and validate PIT for newly joined Dune series.
            value_cols = [c for c in right.columns if c.endswith("_value")]
            for vcol in value_cols:
                base_prefix = vcol[:-6]
                eff_col = f"{base_prefix}_effective_available_at"
                age_col = f"{base_prefix}_age_seconds"
                if eff_col in merged.columns:
                    merged[age_col] = (merged["timestamp"] - pd.to_datetime(merged[eff_col], utc=True, errors="coerce")).dt.total_seconds()
                    neg = int((merged[age_col] < 0).sum())
                    total_negative += neg
                    if neg:
                        raise DuneSilverError(f"Violation PIT Dune {vcol}: {neg} âges négatifs")
            out = merged.drop(columns=["dune_effective_available_at"], errors="ignore")
            joined_value_cols.extend(value_cols)
            diag.update(
                {
                    "matched_rows": int(out[value_cols].notna().any(axis=1).sum()) if value_cols else 0,
                    "coverage_any_value": float(out[value_cols].notna().any(axis=1).mean()) if value_cols and len(out) else 0.0,
                    "output_value_columns": value_cols,
                }
            )
            diagnostics["metric_diagnostics"][cfg.metric] = diag

        if total_negative != 0:
            raise DuneSilverError(f"negative_age_count Dune != 0: {total_negative}")
        _atomic_write_parquet(out, out_path)
        manifest = {
            "storage_layer": "silver",
            "source_enrichment": "dune",
            "schema_version": "dune_silver_v1",
            "symbol": symbol.upper(),
            "interval": interval,
            "date_token": date_token,
            "input_silver_path": str(self._base_silver_path(symbol, interval, date_token)),
            "output_path": str(out_path),
            "row_count": int(len(out)),
            "column_count": int(len(out.columns)),
            "columns": list(out.columns),
            "timestamp_min": out["timestamp"].min().isoformat() if len(out) else None,
            "timestamp_max": out["timestamp"].max().isoformat() if len(out) else None,
            "dune": {
                **diagnostics,
                "joined_value_columns": sorted(set(joined_value_cols)),
                "negative_age_count": int(total_negative),
            },
            "created_at": pd.Timestamp.utcnow().isoformat(),
        }
        _atomic_write_json(manifest, manifest_path)
        return DuneSilverResult(
            symbol=symbol.upper(),
            interval=interval,
            date_token=date_token,
            output_path=str(out_path),
            manifest_path=str(manifest_path),
            row_count=int(len(out)),
            column_count=int(len(out.columns)),
            metrics=metric_names,
            negative_age_count=int(total_negative),
            duration_sec=round(time.perf_counter() - started, 6),
            reused=False,
        )
