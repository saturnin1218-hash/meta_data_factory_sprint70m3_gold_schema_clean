from __future__ import annotations

import hashlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd


YFINANCE_DEFAULT_TICKERS: tuple[str, ...] = (
    "^GSPC",     # S&P 500
    "^IXIC",     # Nasdaq Composite
    "^VIX",      # Volatility Index
    "DX-Y.NYB",  # US Dollar Index
    "TLT",       # Long US Treasuries ETF
    "GC=F",      # Gold futures
    "CL=F",      # Crude oil futures
    "^FCHI",     # CAC 40
    "^GDAXI",    # DAX
    "^N225",     # Nikkei 225
)

YFINANCE_NORMALIZED_COLUMNS: tuple[str, ...] = (
    "timestamp",
    "ticker",
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "volume",
    "source",
    "dataset",
    "interval",
    "fetched_at",
    "published_at",
    "available_at",
    "availability_policy",
    "revision_policy",
)


class YFinanceError(RuntimeError):
    pass


@dataclass(frozen=True)
class YFinanceFetchResult:
    ticker: str
    interval: str
    raw_path: str
    manifest_path: str
    status: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
    fetched_at: str
    content_sha256: str
    duration_sec: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    return datetime.strptime(str(value), "%Y-%m-%d").date()


def _date_token(start: str | date, end: str | date) -> str:
    s = _parse_date(start).isoformat()
    e = _parse_date(end).isoformat()
    return f"{s}_{e}_exclusive"


def _safe_ticker(ticker: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", str(ticker).strip())
    return safe.strip("._-") or "UNKNOWN"


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    os.replace(tmp, path)


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp.parquet")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _hash_dataframe(df: pd.DataFrame) -> str:
    if df.empty:
        return hashlib.sha256(b"empty-dataframe").hexdigest()
    payload = pd.util.hash_pandas_object(df.astype(str), index=True).values.tobytes()
    return hashlib.sha256(payload).hexdigest()


def _flatten_yfinance_columns(df: pd.DataFrame, ticker: str) -> pd.DataFrame:
    """Normalize the column layout returned by yfinance.

    yfinance may return either flat columns or a MultiIndex. For a single ticker, the
    MultiIndex can be (field, ticker) or (ticker, field), depending on version/options.
    This function keeps only the requested ticker when possible, then flattens columns.
    """
    if not isinstance(df.columns, pd.MultiIndex):
        return df.copy()

    out = df.copy()
    levels = out.columns.names
    # Prefer selecting the ticker level when it is present.
    for level_idx in range(out.columns.nlevels):
        values = [str(v) for v in out.columns.get_level_values(level_idx)]
        if ticker in values:
            try:
                out = out.xs(ticker, axis=1, level=level_idx, drop_level=True)
                return out.copy()
            except Exception:
                break

    # Fallback: join non-empty parts. This is intentionally conservative.
    out.columns = ["_".join(str(part) for part in col if str(part) and str(part) != "nan") for col in out.columns]
    return out


def _normalize_dataframe(df: pd.DataFrame, *, ticker: str, interval: str, fetched_at: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=list(YFINANCE_NORMALIZED_COLUMNS))

    work = _flatten_yfinance_columns(df, ticker=ticker).reset_index()
    work.columns = [str(c).strip().lower().replace(" ", "_") for c in work.columns]

    rename_map = {
        "date": "timestamp",
        "datetime": "timestamp",
        "open": "open",
        "high": "high",
        "low": "low",
        "close": "close",
        "adj_close": "adj_close",
        "adjclose": "adj_close",
        "volume": "volume",
    }
    work = work.rename(columns={c: rename_map.get(c, c) for c in work.columns})

    if "timestamp" not in work.columns:
        raise YFinanceError(f"Impossible d'identifier la colonne timestamp yfinance pour ticker={ticker}.")

    for col in ("open", "high", "low", "close", "volume"):
        if col not in work.columns:
            work[col] = pd.NA
    if "adj_close" not in work.columns:
        work["adj_close"] = pd.NA

    work["timestamp"] = pd.to_datetime(work["timestamp"], utc=True, errors="coerce")
    work = work.dropna(subset=["timestamp"]).copy()

    for col in ("open", "high", "low", "close", "adj_close", "volume"):
        work[col] = pd.to_numeric(work[col], errors="coerce")

    work["ticker"] = ticker
    work["source"] = "yfinance"
    work["dataset"] = "market_ohlcv"
    work["interval"] = interval
    work["fetched_at"] = fetched_at

    # Sprint 56.1 conservative PIT policy: daily Yahoo market data is only made
    # available to downstream silver merges on the next UTC day. More granular
    # exchange-close calendars can be introduced later without changing callers.
    work["published_at"] = work["timestamp"]
    work["available_at"] = work["timestamp"] + pd.Timedelta("1D")
    work["availability_policy"] = "timestamp_plus_1D_conservative"
    work["revision_policy"] = "latest_snapshot_non_vintage"

    return work[list(YFINANCE_NORMALIZED_COLUMNS)].sort_values("timestamp").reset_index(drop=True)


def _import_yfinance() -> Any:
    try:
        import yfinance as yf  # type: ignore
    except ImportError as exc:
        raise YFinanceError(
            "La dépendance yfinance est absente. Installer avec: pip install yfinance>=0.2.54"
        ) from exc
    return yf


def fetch_yfinance_ticker(
    ticker: str,
    *,
    start: str | date,
    end: str | date,
    interval: str = "1d",
    raw_root: str | Path = "data_raw",
    overwrite: bool = False,
    auto_adjust: bool = False,
    actions: bool = False,
) -> YFinanceFetchResult:
    """Fetch one Yahoo Finance ticker and persist a normalized raw parquet snapshot.

    This is intentionally source-local and does not touch Binance/Macro/DefiLlama
    pipelines. The output contract is [start, end), aligned with the rest of the
    project CLIs.
    """
    started_perf = time.perf_counter()
    started = _parse_date(start)
    ended = _parse_date(end)
    if ended <= started:
        raise YFinanceError("Contrat temporel invalide: end doit être strictement supérieur à start ([start, end)).")

    tk = str(ticker).strip()
    if not tk:
        raise YFinanceError("Ticker yfinance vide.")

    token = _date_token(started, ended)
    safe = _safe_ticker(tk)
    out_dir = Path(raw_root) / "yfinance" / safe / interval / token
    out = out_dir / f"yfinance_{safe}_{interval}_{token}.parquet"
    manifest = out.with_suffix(".manifest.json")

    if out.exists() and manifest.exists() and not overwrite:
        with manifest.open("r", encoding="utf-8") as f:
            meta = json.load(f)
        return YFinanceFetchResult(
            ticker=tk,
            interval=interval,
            raw_path=str(out),
            manifest_path=str(manifest),
            status="skipped_exists",
            row_count=int(meta.get("row_count", 0)),
            column_count=int(meta.get("column_count", 0)),
            timestamp_min=meta.get("timestamp_min"),
            timestamp_max=meta.get("timestamp_max"),
            fetched_at=str(meta.get("fetched_at", "")),
            content_sha256=str(meta.get("content_sha256", "")),
            duration_sec=round(time.perf_counter() - started_perf, 6),
        )

    yf = _import_yfinance()
    fetched_at = _utc_now_iso()
    raw_df = yf.download(
        tickers=tk,
        start=started.isoformat(),
        end=ended.isoformat(),
        interval=interval,
        auto_adjust=auto_adjust,
        actions=actions,
        progress=False,
        threads=False,
    )
    normalized = _normalize_dataframe(raw_df, ticker=tk, interval=interval, fetched_at=fetched_at)
    content_hash = _hash_dataframe(normalized)
    _atomic_write_parquet(normalized, out)

    ts_min = normalized["timestamp"].min().isoformat() if not normalized.empty else None
    ts_max = normalized["timestamp"].max().isoformat() if not normalized.empty else None
    meta = {
        "storage_layer": "raw",
        "source": "yfinance",
        "dataset": "market_ohlcv",
        "ticker": tk,
        "ticker_path_safe": safe,
        "interval": interval,
        "requested_start": started.isoformat(),
        "requested_end": ended.isoformat(),
        "time_contract": "[start, end)",
        "auto_adjust": bool(auto_adjust),
        "actions": bool(actions),
        "fetched_at": fetched_at,
        "availability_policy": "timestamp_plus_1D_conservative",
        "revision_policy": "latest_snapshot_non_vintage",
        "row_count": int(len(normalized)),
        "column_count": int(len(normalized.columns)),
        "columns": list(normalized.columns),
        "timestamp_min": ts_min,
        "timestamp_max": ts_max,
        "content_sha256": content_hash,
        "output_path": str(out),
    }
    _atomic_write_json(manifest, meta)

    return YFinanceFetchResult(
        ticker=tk,
        interval=interval,
        raw_path=str(out),
        manifest_path=str(manifest),
        status="downloaded",
        row_count=int(len(normalized)),
        column_count=int(len(normalized.columns)),
        timestamp_min=ts_min,
        timestamp_max=ts_max,
        fetched_at=fetched_at,
        content_sha256=content_hash,
        duration_sec=round(time.perf_counter() - started_perf, 6),
    )


def fetch_many_yfinance_tickers(
    tickers: Iterable[str],
    *,
    workers: int = 1,
    **kwargs: Any,
) -> list[YFinanceFetchResult]:
    unique = list(dict.fromkeys(str(t).strip() for t in tickers if str(t).strip()))
    if not unique:
        raise YFinanceError("Aucun ticker yfinance fourni.")
    if workers <= 1 or len(unique) == 1:
        return [fetch_yfinance_ticker(t, **kwargs) for t in unique]
    max_workers = max(1, min(int(workers), len(unique)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(fetch_yfinance_ticker, t, **kwargs) for t in unique]
        return [f.result() for f in futures]
