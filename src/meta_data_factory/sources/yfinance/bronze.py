from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from .adapter import (
    YFINANCE_NORMALIZED_COLUMNS,
    YFinanceError,
    _atomic_write_json,
    _atomic_write_parquet,
    _hash_dataframe,
    _safe_ticker,
    _utc_now_iso,
    fetch_many_yfinance_tickers,
)


class YFinanceBronzeError(YFinanceError):
    pass


@dataclass(frozen=True)
class YFinanceBronzeResult:
    ticker: str
    interval: str
    date_token: str
    bronze_path: str
    manifest_path: str
    status: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
    coverage: float | None
    duplicate_timestamp_count: int
    qa_status: str
    duration_sec: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


CRITICAL_COLUMNS = ("timestamp", "ticker", "open", "high", "low", "close", "volume", "available_at")


def _ticker_calendar_semantics(ticker: str) -> dict[str, Any]:
    t = str(ticker).upper()
    if t in {"^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT"}:
        calendar, timezone, close = "US market calendar / NYSE-CBOE proxy", "America/New_York", "16:00"
    elif t in {"^FCHI", "^GDAXI"}:
        calendar, timezone, close = "Europe market calendar proxy", "Europe/Paris", "17:30"
    elif t == "^N225":
        calendar, timezone, close = "Japan Exchange calendar proxy", "Asia/Tokyo", "15:00"
    elif t in {"GC=F", "CL=F"}:
        calendar, timezone, close = "CME futures calendar proxy", "America/Chicago", "daily_settlement_varies"
    else:
        calendar, timezone, close = "unknown_yahoo_finance_calendar", "unknown", None
    return {
        "calendar": calendar,
        "timezone": timezone,
        "typical_close_local": close,
        "timestamp_semantics": "Yahoo daily bar timestamp normalized to UTC midnight",
        "available_at_policy": "timestamp_plus_1D_conservative",
        "reason": "conservative PIT policy until native exchange close calendars are implemented",
    }


def _bronze_nan_policy() -> dict[str, Any]:
    return {
        "policy_version": "nan_policy_v1",
        "critical_columns": list(CRITICAL_COLUMNS),
        "allowed_nan_reasons": ["market_closed", "missing_adj_close_for_some_yahoo_assets", "ticker_history_gap"],
        "forbidden_nulls": ["timestamp", "ticker", "open", "high", "low", "close", "volume", "available_at"],
    }


def _bronze_warmup_policy() -> dict[str, Any]:
    return {
        "policy_version": "warmup_v1",
        "warmup_required_bars": 0,
        "reason": "Bronze yfinance stores raw normalized OHLCV only; rolling features are not computed at Bronze layer.",
    }


def _month_token(ts: pd.Timestamp) -> str:
    return f"{ts.year:04d}-{ts.month:02d}"


def _monthly_output_path(bronze_root: str | Path, ticker: str, interval: str, date_token: str) -> Path:
    safe = _safe_ticker(ticker)
    year, month = date_token.split("-")
    return Path(bronze_root) / "yfinance" / safe / interval / year / month / f"yfinance_{safe}_{interval}_{date_token}.parquet"


def _normalize_loaded_raw(df: pd.DataFrame, *, ticker: str, interval: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=list(YFINANCE_NORMALIZED_COLUMNS))
    out = df.copy()
    missing = [c for c in YFINANCE_NORMALIZED_COLUMNS if c not in out.columns]
    for col in missing:
        out[col] = pd.NA
    out = out[list(YFINANCE_NORMALIZED_COLUMNS)].copy()
    out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True, errors="coerce")
    out["published_at"] = pd.to_datetime(out["published_at"], utc=True, errors="coerce")
    out["available_at"] = pd.to_datetime(out["available_at"], utc=True, errors="coerce")
    out["fetched_at"] = pd.to_datetime(out["fetched_at"], utc=True, errors="coerce")
    for col in ("open", "high", "low", "close", "adj_close", "volume"):
        out[col] = pd.to_numeric(out[col], errors="coerce")
    out["ticker"] = ticker
    out["interval"] = interval
    out["source"] = "yfinance"
    out["dataset"] = "market_ohlcv"
    out = out.dropna(subset=["timestamp"]).sort_values("timestamp", kind="stable")
    out = out.drop_duplicates(subset=["timestamp"], keep="last").reset_index(drop=True)
    return out


def validate_yfinance_bronze(df: pd.DataFrame, *, interval: str = "1d") -> dict[str, Any]:
    diagnostics: dict[str, Any] = {
        "status": "ok",
        "errors": [],
        "warnings": [],
        "row_count": int(len(df)),
        "duplicate_timestamp_count": 0,
        "critical_null_counts": {},
        "ohlc_invalid_count": 0,
        "negative_price_count": 0,
        "negative_volume_count": 0,
        "non_monotonic_timestamp": False,
    }
    if df.empty:
        diagnostics["status"] = "error"
        diagnostics["errors"].append("empty_bronze_dataframe")
        return diagnostics
    missing = [c for c in CRITICAL_COLUMNS if c not in df.columns]
    if missing:
        diagnostics["status"] = "error"
        diagnostics["errors"].append(f"missing_columns:{','.join(missing)}")
        return diagnostics
    work = df.copy()
    work["timestamp"] = pd.to_datetime(work["timestamp"], utc=True, errors="coerce")
    diagnostics["duplicate_timestamp_count"] = int(work["timestamp"].duplicated().sum())
    diagnostics["non_monotonic_timestamp"] = bool(not work["timestamp"].is_monotonic_increasing)
    for col in CRITICAL_COLUMNS:
        diagnostics["critical_null_counts"][col] = int(work[col].isna().sum())
    prices = ["open", "high", "low", "close"]
    for col in prices + ["volume"]:
        work[col] = pd.to_numeric(work[col], errors="coerce")
    price_block = work[prices]
    diagnostics["negative_price_count"] = int((price_block < 0).any(axis=1).sum())
    diagnostics["negative_volume_count"] = int((work["volume"] < 0).sum())
    valid_ohlc = (
        work["low"].notna()
        & work["high"].notna()
        & work["close"].notna()
        & (work["low"] <= work["high"])
        & (work["close"] >= work["low"])
        & (work["close"] <= work["high"])
    )
    diagnostics["ohlc_invalid_count"] = int((~valid_ohlc).sum())
    if diagnostics["duplicate_timestamp_count"] > 0:
        diagnostics["errors"].append("duplicate_timestamps")
    if diagnostics["non_monotonic_timestamp"]:
        diagnostics["errors"].append("timestamps_not_monotonic")
    if diagnostics["critical_null_counts"].get("timestamp", 0) > 0:
        diagnostics["errors"].append("null_timestamp")
    if diagnostics["critical_null_counts"].get("available_at", 0) > 0:
        diagnostics["errors"].append("null_available_at")
    if diagnostics["negative_price_count"] > 0:
        diagnostics["errors"].append("negative_prices")
    if diagnostics["negative_volume_count"] > 0:
        diagnostics["errors"].append("negative_volume")
    if diagnostics["ohlc_invalid_count"] > 0:
        diagnostics["warnings"].append("ohlc_consistency_warnings")
    if diagnostics["errors"]:
        diagnostics["status"] = "error"
    elif diagnostics["warnings"]:
        diagnostics["status"] = "warning"
    return diagnostics


def _write_one_month(
    df: pd.DataFrame,
    *,
    ticker: str,
    interval: str,
    date_token: str,
    bronze_root: str | Path,
    overwrite: bool,
    raw_paths: list[str],
) -> YFinanceBronzeResult:
    started = time.perf_counter()
    out = _monthly_output_path(bronze_root, ticker, interval, date_token)
    manifest = out.with_suffix(".manifest.json")
    if out.exists() and manifest.exists() and not overwrite:
        with manifest.open("r", encoding="utf-8") as f:
            meta = json.load(f)
        qa = meta.get("qa", {})
        return YFinanceBronzeResult(
            ticker=ticker,
            interval=interval,
            date_token=date_token,
            bronze_path=str(out),
            manifest_path=str(manifest),
            status="skipped_exists",
            row_count=int(meta.get("row_count", 0)),
            column_count=int(meta.get("column_count", 0)),
            timestamp_min=meta.get("timestamp_min"),
            timestamp_max=meta.get("timestamp_max"),
            coverage=meta.get("coverage"),
            duplicate_timestamp_count=int(qa.get("duplicate_timestamp_count", 0)),
            qa_status=str(qa.get("status", "unknown")),
            duration_sec=round(time.perf_counter() - started, 6),
        )
    work = _normalize_loaded_raw(df, ticker=ticker, interval=interval)
    qa = validate_yfinance_bronze(work, interval=interval)
    if qa["status"] == "error":
        raise YFinanceBronzeError(f"QA Bronze yfinance bloquante ticker={ticker} date_token={date_token}: {qa}")
    content_hash = _hash_dataframe(work)
    _atomic_write_parquet(work, out)
    ts_min = work["timestamp"].min().isoformat() if not work.empty else None
    ts_max = work["timestamp"].max().isoformat() if not work.empty else None
    # Coverage daily approximative: nombre de lignes / jours calendaires du mois couvert.
    coverage = None
    if not work.empty:
        start = pd.Timestamp(f"{date_token}-01", tz="UTC")
        end = start + pd.offsets.MonthBegin(1)
        days = max(1, int((end - start).days))
        coverage = round(min(1.0, len(work) / days), 6)
    meta = {
        "storage_layer": "bronze",
        "source": "yfinance",
        "dataset": "market_ohlcv",
        "schema_version": "yfinance_bronze_v1",
        "ticker": ticker,
        "ticker_path_safe": _safe_ticker(ticker),
        "interval": interval,
        "date_token": date_token,
        "row_count": int(len(work)),
        "column_count": int(len(work.columns)),
        "columns": list(work.columns),
        "timestamp_min": ts_min,
        "timestamp_max": ts_max,
        "available_at_min": work["available_at"].min().isoformat() if not work.empty else None,
        "available_at_max": work["available_at"].max().isoformat() if not work.empty else None,
        "coverage": coverage,
        "content_sha256": content_hash,
        "availability_policy": "timestamp_plus_1D_conservative",
        "revision_policy": "latest_snapshot_non_vintage",
        "calendar_semantics": _ticker_calendar_semantics(ticker),
        "nan_policy": _bronze_nan_policy(),
        "warmup_policy": _bronze_warmup_policy(),
        "time_semantics": {
            "timestamp": "market observation timestamp returned by Yahoo Finance, UTC-normalized",
            "published_at": "conservative proxy equal to timestamp in Sprint56.2",
            "available_at": "timestamp + 1D to prevent lookahead in intraday crypto backtests",
            "merge_direction": "backward_asof_only",
        },
        "raw_paths": raw_paths,
        "output_path": str(out),
        "manifest_path": str(manifest),
        "created_at": _utc_now_iso(),
        "qa": qa,
    }
    _atomic_write_json(manifest, meta)
    return YFinanceBronzeResult(
        ticker=ticker,
        interval=interval,
        date_token=date_token,
        bronze_path=str(out),
        manifest_path=str(manifest),
        status="written",
        row_count=int(len(work)),
        column_count=int(len(work.columns)),
        timestamp_min=ts_min,
        timestamp_max=ts_max,
        coverage=coverage,
        duplicate_timestamp_count=int(qa.get("duplicate_timestamp_count", 0)),
        qa_status=str(qa.get("status", "unknown")),
        duration_sec=round(time.perf_counter() - started, 6),
    )


def raw_to_bronze_yfinance(
    *,
    raw_paths: Iterable[str | Path],
    bronze_root: str | Path = "data_bronze",
    overwrite: bool = False,
) -> list[YFinanceBronzeResult]:
    paths = [Path(p) for p in raw_paths]
    if not paths:
        raise YFinanceBronzeError("Aucun raw yfinance fourni pour bronze.")
    frames: list[pd.DataFrame] = []
    for path in paths:
        if not path.exists():
            raise YFinanceBronzeError(f"Raw yfinance introuvable: {path}")
        frame = pd.read_parquet(path)
        # Keep per-row provenance so each Bronze monthly manifest only references
        # the raw file(s) that actually contributed to that ticker/month.
        frame["_raw_path"] = str(path)
        frames.append(frame)
    raw = pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()
    if raw.empty:
        raise YFinanceBronzeError("Raw yfinance vide.")
    if "ticker" not in raw.columns or "interval" not in raw.columns or "timestamp" not in raw.columns:
        raise YFinanceBronzeError("Raw yfinance doit contenir ticker, interval, timestamp.")
    raw["timestamp"] = pd.to_datetime(raw["timestamp"], utc=True, errors="coerce")
    raw = raw.loc[raw["timestamp"].notna()].copy()
    results: list[YFinanceBronzeResult] = []
    for (ticker, interval), df_ti in raw.groupby(["ticker", "interval"], dropna=False):
        tk = str(ticker)
        itv = str(interval)
        df_ti = df_ti.sort_values("timestamp", kind="stable")
        for date_token, part in df_ti.groupby(df_ti["timestamp"].map(_month_token)):
            if "_raw_path" in part.columns:
                part_raw_paths = sorted(str(p) for p in part["_raw_path"].dropna().unique().tolist())
            else:
                part_raw_paths = [str(p) for p in paths]
            results.append(
                _write_one_month(
                    part,
                    ticker=tk,
                    interval=itv,
                    date_token=str(date_token),
                    bronze_root=bronze_root,
                    overwrite=overwrite,
                    raw_paths=part_raw_paths,
                )
            )
    return results


def run_yfinance_e2e(
    *,
    tickers: Iterable[str],
    start: str,
    end: str,
    interval: str = "1d",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    overwrite: bool = False,
    reuse_raw: bool = False,
    reuse_bronze: bool = False,
    auto_adjust: bool = False,
    actions: bool = False,
    workers: int = 1,
) -> dict[str, Any]:
    raw_results = fetch_many_yfinance_tickers(
        tickers=tickers,
        start=start,
        end=end,
        interval=interval,
        raw_root=raw_root,
        overwrite=(overwrite and not reuse_raw),
        auto_adjust=auto_adjust,
        actions=actions,
        workers=workers,
    )
    raw_paths = [r.raw_path for r in raw_results]
    bronze_results = raw_to_bronze_yfinance(
        raw_paths=raw_paths,
        bronze_root=bronze_root,
        overwrite=(overwrite and not reuse_bronze),
    )
    return {
        "source": "yfinance",
        "command": "yfinance-e2e",
        "tickers": list(dict.fromkeys(str(t).strip() for t in tickers if str(t).strip())),
        "interval": interval,
        "start": start,
        "end": end,
        "raw": [r.to_dict() for r in raw_results],
        "bronze": [r.to_dict() for r in bronze_results],
        "raw_count": len(raw_results),
        "bronze_file_count": len(bronze_results),
    }
