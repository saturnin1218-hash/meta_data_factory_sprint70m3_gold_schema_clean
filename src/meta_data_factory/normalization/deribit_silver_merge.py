from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pandas as pd


class DeribitSilverMergeError(RuntimeError):
    pass


@dataclass(frozen=True)
class DeribitSilverMergeResult:
    symbol: str
    interval: str
    date_token: str
    currency: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    matched_rows: int
    coverage_fraction: float
    negative_age_count: int
    tolerance: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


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


class DeribitSilverContextIntegrator:
    """PIT-safe enrichment of an existing Binance Silver with Deribit Context.

    This stage deliberately merges only the aggregated Deribit context produced
    by `deribit-silver-context`; it never joins raw option strikes into the main
    Silver. The causal key is `deribit_available_at`, not the Deribit snapshot
    timestamp, and the join is `merge_asof(..., direction='backward')`.
    """

    def __init__(
        self,
        *,
        binance_silver_root: str | Path = "data_silver",
        deribit_silver_root: str | Path = "data_silver_deribit",
        output_root: str | Path = "data_silver_deribit_merged",
    ) -> None:
        self.binance_silver_root = Path(binance_silver_root)
        self.deribit_silver_root = Path(deribit_silver_root)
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
        return (
            self.output_root
            / symbol.upper()
            / interval
            / year
            / month
            / f"silver_deribit_merged_{symbol.upper()}_{interval}_{date_token}.parquet"
        )

    def _load_base_silver(self, symbol: str, interval: str, date_token: str) -> tuple[pd.DataFrame, Path]:
        path = self._base_silver_path(symbol, interval, date_token)
        if not path.exists():
            raise DeribitSilverMergeError(f"Silver source introuvable: {path}")
        df = pd.read_parquet(path)
        if "timestamp" not in df.columns:
            raise DeribitSilverMergeError(f"Silver source sans colonne timestamp: {path}")
        out = df.copy()
        out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True, errors="coerce")
        out = out.loc[out["timestamp"].notna()].sort_values("timestamp", kind="stable").reset_index(drop=True)
        if out.empty:
            raise DeribitSilverMergeError(f"Silver source vide après normalisation timestamp: {path}")
        return out, path

    def _find_context_files(self, currency: str, date_token: str | None = None) -> list[Path]:
        base = self.deribit_silver_root / "deribit" / "context" / currency.upper()
        if date_token:
            return sorted(base.glob(f"{date_token}/silver_deribit_context_{currency.upper()}_{date_token}.parquet"))
        return sorted(base.glob("*/silver_deribit_context_*.parquet"))

    def _load_deribit_context(self, currency: str, date_token: str | None = None) -> tuple[pd.DataFrame, list[Path]]:
        paths = self._find_context_files(currency, date_token)
        if not paths:
            raise DeribitSilverMergeError(f"Aucun silver_deribit_context trouvé sous {self.deribit_silver_root} pour {currency}")
        frames = [pd.read_parquet(p) for p in paths]
        df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0].copy()
        if "available_at" not in df.columns:
            raise DeribitSilverMergeError("Deribit context sans colonne available_at")
        df["available_at"] = pd.to_datetime(df["available_at"], utc=True, errors="coerce")
        if "timestamp" in df.columns:
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        if "source_timestamp" in df.columns:
            df["source_timestamp"] = pd.to_datetime(df["source_timestamp"], utc=True, errors="coerce")
        if "published_at" in df.columns:
            df["published_at"] = pd.to_datetime(df["published_at"], utc=True, errors="coerce")
        df = df.loc[df["available_at"].notna()].sort_values("available_at", kind="stable").reset_index(drop=True)
        if df.empty:
            raise DeribitSilverMergeError("Deribit context vide après normalisation available_at")
        return df, paths

    def _prepare_context_for_merge(self, df: pd.DataFrame) -> pd.DataFrame:
        out = df.copy()
        rename = {
            "timestamp": "deribit_context_timestamp",
            "source_timestamp": "deribit_source_timestamp",
            "available_at": "deribit_available_at",
            "published_at": "deribit_published_at",
            "source": "deribit_source",
            "currency": "deribit_currency",
        }
        out = out.rename(columns={k: v for k, v in rename.items() if k in out.columns})
        # Sprint65 dtype hardening after read: all scalar Deribit feature columns
        # must be numeric except explicit identifiers.
        non_numeric = {"deribit_options_atm_instrument", "deribit_source", "deribit_currency"}
        for col in list(out.columns):
            if col.startswith("deribit_") and col not in non_numeric:
                if col not in {"deribit_context_timestamp", "deribit_source_timestamp", "deribit_available_at", "deribit_published_at"}:
                    out[col] = pd.to_numeric(out[col], errors="coerce")
        for col in ["deribit_context_timestamp", "deribit_source_timestamp", "deribit_available_at", "deribit_published_at"]:
            if col in out.columns:
                out[col] = pd.to_datetime(out[col], utc=True, errors="coerce")
        return out.sort_values("deribit_available_at", kind="stable").reset_index(drop=True)

    def merge_symbol_period(
        self,
        *,
        symbol: str,
        interval: str,
        date_token: str,
        currency: str = "BTC",
        tolerance: str = "7D",
        deribit_context_date_token: str | None = None,
        allow_forward_debug: bool = False,
        overwrite: bool = False,
        reuse_silver: bool = False,
    ) -> DeribitSilverMergeResult:
        started = time.perf_counter()
        sym = symbol.upper().strip()
        ccy = currency.upper().strip()
        out_path = self._output_path(sym, interval, date_token)
        manifest_path = out_path.with_suffix(".manifest.json")
        if out_path.exists() and manifest_path.exists() and (reuse_silver or not overwrite):
            with manifest_path.open("r", encoding="utf-8") as f:
                meta = json.load(f)
            return DeribitSilverMergeResult(
                symbol=sym,
                interval=interval,
                date_token=date_token,
                currency=ccy,
                output_path=str(out_path),
                manifest_path=str(manifest_path),
                row_count=int(meta.get("row_count", 0)),
                column_count=int(meta.get("column_count", 0)),
                matched_rows=int(meta.get("coverage_report", {}).get("matched_rows", 0)),
                coverage_fraction=float(meta.get("coverage_report", {}).get("coverage_fraction", 0.0)),
                negative_age_count=int(meta.get("merge_safety", {}).get("negative_age_count", 0)),
                tolerance=str(meta.get("merge_config", {}).get("tolerance", tolerance)),
                duration_sec=round(time.perf_counter() - started, 6),
                reused=True,
            )

        base, base_path = self._load_base_silver(sym, interval, date_token)
        ctx_raw, ctx_paths = self._load_deribit_context(ccy, deribit_context_date_token)
        ctx = self._prepare_context_for_merge(ctx_raw)

        left = base.sort_values("timestamp", kind="stable").reset_index(drop=True)
        right = ctx.sort_values("deribit_available_at", kind="stable").reset_index(drop=True)
        # pandas deprecates uppercase frequency aliases (e.g. "H").
        # Normalize user/test tolerances while preserving manifest readability.
        tolerance_for_pandas = (
            str(tolerance)
            .replace("H", "h")
            .replace("T", "min")
            .replace("S", "s")
        )
        tol = pd.Timedelta(tolerance_for_pandas)
        # Default is strict PIT-safe backward merge. The forward mode is a
        # diagnostic-only escape hatch used to verify column propagation when
        # the local Binance Vision sample stops before a live Deribit snapshot.
        # It must never be used for research, backtests, model training or prod.
        merge_direction = "forward" if allow_forward_debug else "backward"
        merged = pd.merge_asof(
            left,
            right,
            left_on="timestamp",
            right_on="deribit_available_at",
            direction=merge_direction,
            tolerance=tol,
        )

        matched_mask = merged.get("deribit_available_at", pd.Series(index=merged.index, dtype="datetime64[ns, UTC]")).notna()
        matched_rows = int(matched_mask.sum())
        coverage_fraction = float(matched_rows / len(merged)) if len(merged) else 0.0
        if matched_rows:
            age_sec = (merged["timestamp"] - merged["deribit_available_at"]).dt.total_seconds()
            merged["deribit_context_age_seconds"] = age_sec
            negative_age_count = int((age_sec < 0).sum())
        else:
            merged["deribit_context_age_seconds"] = pd.Series([pd.NA] * len(merged), dtype="Float64")
            negative_age_count = 0
        if negative_age_count and not allow_forward_debug:
            raise DeribitSilverMergeError(f"QA PIT Deribit bloquante: negative_age_count={negative_age_count}")
        if allow_forward_debug:
            merged["deribit_forward_debug_enabled"] = True

        research_safe = (not bool(allow_forward_debug)) and int(negative_age_count) == 0
        causality_verdict = {
            "causality_status": "PASS" if research_safe else "FAIL",
            "lookahead_risk": "LOW" if research_safe else "HIGH",
            "research_safe": bool(research_safe),
            "negative_age_count": int(negative_age_count),
            "forward_debug_used": bool(allow_forward_debug),
            "merge_direction": merge_direction,
            "notes": "PIT-safe backward Deribit merge" if research_safe else "Not PIT-safe: forward debug or negative age detected",
        }

        _atomic_write_parquet(merged, out_path)
        ts_min = merged["timestamp"].min().isoformat() if not merged.empty else None
        ts_max = merged["timestamp"].max().isoformat() if not merged.empty else None
        meta = {
            "storage_layer": "silver",
            "source": "binance_plus_deribit_context",
            "dataset": "silver_deribit_merged",
            "schema_version": "silver_deribit_merge_v1",
            "symbol": sym,
            "interval": interval,
            "date_token": date_token,
            "currency": ccy,
            "output_path": str(out_path),
            "input_paths": {
                "base_silver": str(base_path),
                "deribit_context": [str(p) for p in ctx_paths],
            },
            "row_count": int(len(merged)),
            "column_count": int(len(merged.columns)),
            "columns": list(merged.columns),
            "dtypes": {c: str(merged[c].dtype) for c in merged.columns},
            "timestamp_min": ts_min,
            "timestamp_max": ts_max,
            "merge_config": {
                "join": "pd.merge_asof",
                "direction": merge_direction,
                "allow_forward_debug": bool(allow_forward_debug),
                "debug_warning": "FORWARD DEBUG IS NOT PIT-SAFE; use only for column propagation diagnostics, never for backtest/prod." if allow_forward_debug else None,
                "left_on": "timestamp",
                "right_on": "deribit_available_at",
                "tolerance": str(tolerance),
                "semantics": "DEBUG forward merge: NOT PIT-safe" if allow_forward_debug else "PIT-safe: Deribit context is visible only after deribit_available_at",
                "raw_option_strikes_joined": False,
            },
            "coverage_report": {
                "matched_rows": matched_rows,
                "row_count": int(len(merged)),
                "coverage_fraction": coverage_fraction,
            },
            "merge_safety": {
                "pit_safe": bool(research_safe),
                "negative_age_count": int(negative_age_count),
                "allow_forward_debug": bool(allow_forward_debug),
            },
            "causality_verdict": causality_verdict,
            "dtype_hardening": {
                "version": "sprint65_1_forward_debug_v1",
                "numeric_deribit_feature_cast": True,
                "excluded_identifier_columns": ["deribit_options_atm_instrument", "deribit_source", "deribit_currency"],
            },
            "created_at_utc": pd.Timestamp.utcnow().isoformat(),
        }
        _atomic_write_json(meta, manifest_path)
        return DeribitSilverMergeResult(
            symbol=sym,
            interval=interval,
            date_token=date_token,
            currency=ccy,
            output_path=str(out_path),
            manifest_path=str(manifest_path),
            row_count=int(len(merged)),
            column_count=int(len(merged.columns)),
            matched_rows=matched_rows,
            coverage_fraction=coverage_fraction,
            negative_age_count=negative_age_count,
            tolerance=str(tolerance),
            duration_sec=round(time.perf_counter() - started, 6),
            reused=False,
        )
