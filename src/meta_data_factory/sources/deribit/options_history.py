from __future__ import annotations

import json
import math
import os
import re
import time
import requests
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd


class DeribitOptionsHistoryError(RuntimeError):
    pass


@dataclass(frozen=True)
class DeribitOptionsFetchResult:
    currency: str
    start: str
    end: str
    output_path: str
    manifest_path: str
    row_count: int
    request_count: int
    endpoint: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeribitOptionsBronzeResult:
    currency: str
    start: str
    end: str
    output_path: str
    manifest_path: str
    row_count: int
    instrument_count: int
    expiry_count: int
    call_count: int
    put_count: int
    missing_timestamp_count: int
    coverage_fraction: float
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeribitCollectionAuditResult:
    start: str
    end: str
    output_path: str
    checked_sources: int
    complete_sources: int
    partial_sources: int
    empty_sources: int
    missing_sources: int
    duration_sec: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeribitOptionsSilverResult:
    currency: str
    interval: str
    start: str
    end: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    trade_count: int
    observed_iv_rows: int
    ffill_limit_hours: float
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeribitOptionsSimpleSilverResult:
    currency: str
    interval: str
    start: str
    end: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    trade_count: int
    matched_bars: int
    coverage_fraction: float
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeribitOptionsMergeResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    matched_rows: int
    negative_age_count: int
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



def _utc_ms(value: str | pd.Timestamp) -> int:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    return int(ts.timestamp() * 1000)



_DERIBIT_MONTHS = {"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}


def _parse_deribit_expiry_token(token: Any) -> pd.Timestamp | pd.NaT:
    """Parse Deribit option expiry tokens such as 26JAN24 into UTC expiry datetime.

    Deribit option instruments encode expiry in instrument_name. We deliberately
    derive expiry/TTM locally instead of trusting wall-clock collection time so
    historical trades remain PIT-safe and deterministic.
    """
    if token is None or pd.isna(token):
        return pd.NaT
    txt = str(token).upper().strip()
    m = re.match(r"^(?P<day>\d{1,2})(?P<mon>[A-Z]{3})(?P<yy>\d{2})$", txt)
    if not m:
        return pd.NaT
    mon = _DERIBIT_MONTHS.get(m.group("mon"))
    if not mon:
        return pd.NaT
    year = 2000 + int(m.group("yy"))
    # Deribit European options expire at 08:00 UTC; use that timestamp for TTM.
    return pd.Timestamp(year=year, month=mon, day=int(m.group("day")), hour=8, tz="UTC")


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _bs_gamma_proxy(index_price: Any, strike: Any, iv_pct: Any, ttm_days: Any) -> float | None:
    """Black-Scholes spot gamma proxy from trade payload fields.

    This is a market-context proxy, not a full position Greek: it uses the trade's
    index price, strike, IV and time-to-expiry. It is safe as a historical feature
    because every input comes from the trade/instrument record at or before the bar.
    """
    try:
        s = float(index_price)
        k = float(strike)
        vol = float(iv_pct) / 100.0
        t = float(ttm_days) / 365.0
    except Exception:
        return None
    if not (s > 0 and k > 0 and vol > 0 and t > 0):
        return None
    d1 = (math.log(s / k) + 0.5 * vol * vol * t) / (vol * math.sqrt(t))
    return float(_norm_pdf(d1) / (s * vol * math.sqrt(t)))


def fetch_deribit_options_history_trades(
    *,
    currency: str = "BTC",
    start: str,
    end: str,
    output_root: str | Path = "data_raw_deribit_options_history",
    count: int = 10000,
    timeout: float = 30.0,
    sleep_sec: float = 0.05,
    overwrite: bool = False,
    base_url: str = "https://history.deribit.com/api/v2/public",
    session: requests.Session | None = None,
) -> DeribitOptionsFetchResult:
    """Fetch historical Deribit option trades from history.deribit.com.

    Uses the public history host and the currency/time endpoint with kind=option.
    The raw parquet is normalized just enough for downstream feature building while
    keeping the Deribit trade payload columns available when returned by the API.
    """
    started = time.perf_counter()
    ccy = currency.upper().strip()
    start_ms = _utc_ms(start)
    end_ms = _utc_ms(end)
    if end_ms <= start_ms:
        raise DeribitOptionsHistoryError("end doit être > start")
    date_token = f"{pd.Timestamp(start_ms, unit='ms', tz='UTC').date()}_{pd.Timestamp(end_ms, unit='ms', tz='UTC').date()}_exclusive"
    out_path = Path(output_root) / ccy / date_token / f"deribit_options_history_trades_{ccy}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    endpoint = base_url.rstrip("/") + "/get_last_trades_by_currency_and_time"
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        return DeribitOptionsFetchResult(ccy, str(start), str(end), str(out_path), str(manifest_path), int(meta.get("row_count", 0)), int(meta.get("request_count", 0)), endpoint, round(time.perf_counter()-started, 6), True)

    http = session or requests.Session()
    cursor = start_ms
    rows: list[dict[str, Any]] = []
    request_count = 0
    seen_trade_ids: set[str] = set()
    while cursor < end_ms:
        params = {
            "currency": ccy,
            "kind": "option",
            "start_timestamp": int(cursor),
            "end_timestamp": int(end_ms),
            "count": int(count),
            "sorting": "asc",
        }
        resp = http.get(endpoint, params=params, timeout=timeout)
        request_count += 1
        if resp.status_code >= 400:
            raise DeribitOptionsHistoryError(f"Deribit history HTTP {resp.status_code}: {resp.text[:300]}")
        payload = resp.json()
        if "error" in payload and payload["error"]:
            raise DeribitOptionsHistoryError(f"Deribit history API error: {payload['error']}")
        result = payload.get("result") or {}
        trades = result.get("trades") or []
        if not trades:
            break
        max_ts = cursor
        appended = 0
        for tr in trades:
            ts = tr.get("timestamp")
            try:
                ts_i = int(ts)
            except Exception:
                continue
            if ts_i < start_ms or ts_i >= end_ms:
                continue
            tid = str(tr.get("trade_id") or tr.get("trade_seq") or f"{ts_i}-{len(rows)}")
            if tid in seen_trade_ids:
                continue
            seen_trade_ids.add(tid)
            item = dict(tr)
            item["currency"] = ccy
            item["history_source"] = "history.deribit.com"
            item["history_endpoint"] = endpoint
            rows.append(item)
            appended += 1
            max_ts = max(max_ts, ts_i)
        has_more = bool(result.get("has_more"))
        next_cursor = max_ts + 1
        if next_cursor <= cursor or appended == 0:
            break
        cursor = next_cursor
        if not has_more and len(trades) < int(count):
            break
        if sleep_sec > 0:
            time.sleep(float(sleep_sec))

    raw = pd.DataFrame(rows)
    if raw.empty:
        raw = pd.DataFrame(columns=["timestamp", "currency", "instrument_name", "trade_id", "price", "amount", "direction"])
    else:
        if "trade_datetime" not in raw.columns and "timestamp" in raw.columns:
            raw["trade_datetime"] = pd.to_datetime(raw["timestamp"], unit="ms", utc=True, errors="coerce")
        # Convenience fields used downstream; do not fail if Deribit omits some of them.
        name = raw.get("instrument_name", pd.Series(index=raw.index, dtype=object)).astype(str)
        parsed = name.str.extract(r"^(?P<underlying>[A-Z]+)-(?P<expiry>[^-]+)-(?P<strike>[0-9.]+)-(?P<option_cp>[CP])$")
        if "expiry_token" not in raw.columns:
            raw["expiry_token"] = parsed["expiry"]
        if "expiry_datetime" not in raw.columns:
            raw["expiry_datetime"] = raw["expiry_token"].map(_parse_deribit_expiry_token)
        if "option_type" not in raw.columns:
            raw["option_type"] = parsed["option_cp"].map({"C": "call", "P": "put"})
        if "strike" not in raw.columns:
            raw["strike"] = pd.to_numeric(parsed["strike"], errors="coerce")
        if "contracts" not in raw.columns and "amount" in raw.columns:
            raw["contracts"] = pd.to_numeric(raw["amount"], errors="coerce")
    _atomic_write_parquet(raw, out_path)
    meta = {
        "storage_layer": "raw",
        "source": "deribit_history_public_api",
        "dataset": "deribit_options_history_trades",
        "schema_version": "deribit_options_history_trades_raw_v1",
        "endpoint": endpoint,
        "currency": ccy,
        "start": str(start),
        "end": str(end),
        "time_contract": "[start, end)",
        "request_count": int(request_count),
        "row_count": int(len(raw)),
        "columns": list(raw.columns),
        "dtypes": {c: str(raw[c].dtype) for c in raw.columns},
        "history_host_used": "https://history.deribit.com/api/v2/public/",
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsFetchResult(ccy, str(start), str(end), str(out_path), str(manifest_path), int(len(raw)), int(request_count), endpoint, round(time.perf_counter()-started, 6), False)



def _timestamp_from_any(df: pd.DataFrame) -> pd.Series:
    """Return a UTC timestamp series from common timestamp columns."""
    if "trade_datetime" in df.columns:
        return pd.to_datetime(df["trade_datetime"], utc=True, errors="coerce")
    if "trade_timestamp" in df.columns:
        return pd.to_datetime(df["trade_timestamp"], utc=True, errors="coerce")
    if "timestamp" in df.columns:
        raw = df["timestamp"]
        # Deribit API uses milliseconds; keep ISO strings supported too.
        num = pd.to_numeric(raw, errors="coerce")
        if num.notna().any():
            return pd.to_datetime(num, unit="ms", utc=True, errors="coerce")
        return pd.to_datetime(raw, utc=True, errors="coerce")
    return pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns, UTC]")


def _coverage_status(row_count: int, coverage_fraction: float) -> str:
    if row_count <= 0:
        return "empty"
    if coverage_fraction >= 0.995:
        return "complete"
    if coverage_fraction > 0:
        return "partial"
    return "missing"


def _read_any_table(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    if path.suffix.lower() in {".csv", ".txt"}:
        return pd.read_csv(path)
    raise DeribitOptionsHistoryError(f"Format non supporté pour {path}; utiliser parquet/csv")


def write_deribit_options_history_bronze(
    trade_paths: Iterable[str | Path],
    *,
    currency: str = "BTC",
    start: str,
    end: str,
    output_root: str | Path = "data_bronze_deribit_options_history",
    interval: str = "1h",
    overwrite: bool = False,
) -> DeribitOptionsBronzeResult:
    """Normalize historical Deribit option trades to a Bronze table without alpha features.

    Sprint 70J policy: Bronze is source-faithful and only standardizes schema,
    timestamps, instrument metadata, and PIT-safe availability fields. No IV/skew/
    gamma/flow factor engineering is performed here.
    """
    started = time.perf_counter()
    ccy = currency.upper().strip()
    start_ts = pd.Timestamp(start)
    start_ts = start_ts.tz_localize("UTC") if start_ts.tzinfo is None else start_ts.tz_convert("UTC")
    end_ts = pd.Timestamp(end)
    end_ts = end_ts.tz_localize("UTC") if end_ts.tzinfo is None else end_ts.tz_convert("UTC")
    if end_ts <= start_ts:
        raise DeribitOptionsHistoryError("end doit être > start")
    date_token = f"{start_ts.date()}_{end_ts.date()}_exclusive"
    out_path = Path(output_root) / ccy / interval / date_token / f"bronze_deribit_options_history_trades_{ccy}_{interval}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        return DeribitOptionsBronzeResult(
            currency=ccy, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path),
            row_count=int(meta.get("row_count", 0)), instrument_count=int(meta.get("instrument_count", 0)), expiry_count=int(meta.get("expiry_count", 0)),
            call_count=int(meta.get("option_type_counts", {}).get("call", 0)), put_count=int(meta.get("option_type_counts", {}).get("put", 0)),
            missing_timestamp_count=int(meta.get("qa", {}).get("missing_timestamp_count", 0)), coverage_fraction=float(meta.get("coverage", {}).get("coverage_fraction", 0.0)),
            duration_sec=round(time.perf_counter()-started, 6), reused=True,
        )
    frames=[]
    source_paths=[]
    for raw_path in trade_paths:
        path=Path(raw_path)
        if not path.exists():
            raise FileNotFoundError(f"Fichier Deribit options history introuvable: {path}")
        frames.append(_read_any_table(path))
        source_paths.append(str(path))
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if df.empty:
        bronze = pd.DataFrame(columns=["source_timestamp", "available_at", "published_at", "currency", "instrument_name", "trade_id", "price", "amount", "direction", "option_type", "strike", "expiry_datetime"])
    else:
        bronze = df.copy()
        bronze["source_timestamp"] = _timestamp_from_any(bronze)
        bronze = bronze[(bronze["source_timestamp"] >= start_ts) & (bronze["source_timestamp"] < end_ts)].copy()
        bronze["available_at"] = bronze["source_timestamp"]
        bronze["published_at"] = bronze["source_timestamp"]
        bronze["currency"] = ccy
        if "instrument_name" not in bronze.columns:
            bronze["instrument_name"] = pd.NA
        name = bronze["instrument_name"].astype(str)
        parsed = name.str.extract(r"^(?P<underlying>[A-Z]+)-(?P<expiry>[^-]+)-(?P<strike>[0-9.]+)-(?P<option_cp>[CP])$")
        if "underlying" not in bronze.columns:
            bronze["underlying"] = parsed["underlying"]
        if "expiry_token" not in bronze.columns:
            bronze["expiry_token"] = parsed["expiry"]
        if "strike" not in bronze.columns:
            bronze["strike"] = pd.to_numeric(parsed["strike"], errors="coerce")
        else:
            bronze["strike"] = pd.to_numeric(bronze["strike"], errors="coerce")
        if "option_type" not in bronze.columns:
            bronze["option_type"] = parsed["option_cp"].map({"C":"call", "P":"put"})
        bronze["option_type"] = bronze["option_type"].astype(str).str.lower().replace({"c":"call", "p":"put", "nan": pd.NA})
        if "expiry_datetime" not in bronze.columns:
            bronze["expiry_datetime"] = bronze["expiry_token"].map(_parse_deribit_expiry_token)
        bronze["expiry_datetime"] = pd.to_datetime(bronze["expiry_datetime"], utc=True, errors="coerce")
        if "ttm_days" not in bronze.columns:
            bronze["ttm_days"] = (bronze["expiry_datetime"] - bronze["source_timestamp"]).dt.total_seconds() / 86400.0
        numeric_cols = ["timestamp", "price", "mark_price", "index_price", "iv", "amount", "contracts", "strike", "ttm_days", "open_interest", "open_interest_contracts"]
        for col in numeric_cols:
            if col in bronze.columns:
                bronze[col] = pd.to_numeric(bronze[col], errors="coerce")
        if "contracts" not in bronze.columns and "amount" in bronze.columns:
            bronze["contracts"] = bronze["amount"]
        if "trade_id" in bronze.columns:
            bronze = bronze.drop_duplicates(subset=["trade_id"], keep="last")
        bronze["_dataset"] = "deribit_options_history_trades"
        bronze["_source"] = "history.deribit.com"
        bronze["_pit_policy"] = "available_at equals trade source_timestamp; no forward data"
        bronze = bronze.sort_values("source_timestamp", kind="stable").reset_index(drop=True)
    expected_bars = len(pd.date_range(start_ts, end_ts - pd.Timedelta(interval), freq=interval, tz="UTC"))
    if len(bronze) and "source_timestamp" in bronze.columns:
        observed_bars = int(bronze["source_timestamp"].dt.floor(interval).nunique())
    else:
        observed_bars = 0
    coverage_fraction = float(observed_bars / expected_bars) if expected_bars else 0.0
    opt_counts = bronze.get("option_type", pd.Series(dtype=object)).value_counts(dropna=False).to_dict()
    missing_ts = int(bronze.get("source_timestamp", pd.Series(dtype="datetime64[ns, UTC]")).isna().sum()) if len(bronze) else 0
    inst_count = int(bronze.get("instrument_name", pd.Series(dtype=object)).nunique(dropna=True)) if len(bronze) else 0
    expiry_count = int(bronze.get("expiry_datetime", pd.Series(dtype="datetime64[ns, UTC]")).nunique(dropna=True)) if len(bronze) else 0
    _atomic_write_parquet(bronze, out_path)
    meta = {
        "storage_layer": "bronze",
        "source": "deribit_history_public_api",
        "dataset": "deribit_options_history_trades",
        "schema_version": "deribit_options_history_bronze_v1",
        "currency": ccy,
        "interval": interval,
        "start": str(start),
        "end": str(end),
        "time_contract": "[start, end)",
        "input_paths": source_paths,
        "output_path": str(out_path),
        "row_count": int(len(bronze)),
        "column_count": int(len(bronze.columns)),
        "columns": list(bronze.columns),
        "dtypes": {c: str(bronze[c].dtype) for c in bronze.columns},
        "instrument_count": inst_count,
        "expiry_count": expiry_count,
        "option_type_counts": {str(k): int(v) for k, v in opt_counts.items()},
        "coverage": {
            "expected_bar_count": int(expected_bars),
            "observed_bar_count": int(observed_bars),
            "coverage_fraction": coverage_fraction,
            "status": _coverage_status(int(len(bronze)), coverage_fraction),
        },
        "qa": {
            "missing_timestamp_count": missing_ts,
            "duplicate_trade_id_policy": "drop_duplicates keep=last when trade_id exists",
            "negative_age_count": 0,
        },
        "pit_metadata": {
            "source_timestamp_column": "source_timestamp",
            "available_at_column": "available_at",
            "published_at_column": "published_at",
            "pit_safe": True,
            "transformation_policy": "schema normalization only; no alpha/feature engineering",
        },
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsBronzeResult(
        currency=ccy, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path), row_count=int(len(bronze)),
        instrument_count=inst_count, expiry_count=expiry_count, call_count=int(opt_counts.get("call", 0)), put_count=int(opt_counts.get("put", 0)),
        missing_timestamp_count=missing_ts, coverage_fraction=coverage_fraction, duration_sec=round(time.perf_counter()-started, 6), reused=False,
    )


def audit_collection_completeness(
    *,
    start: str,
    end: str,
    output_path: str | Path = "data_quality/collection_completeness_audit.json",
    roots: dict[str, str | Path] | None = None,
    requested_sources: Iterable[str] | None = None,
) -> DeribitCollectionAuditResult:
    """Build a source-level collection coverage audit from manifests/parquets.

    This is intentionally generic and conservative: it does not infer alpha quality,
    it only reports whether requested source roots contain files/manifests and their
    declared row counts/coverage when available.
    """
    started = time.perf_counter()
    default_roots = {
        "binance_raw": "data_raw",
        "binance_bronze": "data_bronze",
        "silver": "data_silver",
        "macro": "data_bronze",
        "defillama": "data_bronze",
        "yfinance": "data_bronze_yfinance",
        "dune": "data_bronze_dune",
        "deribit_live": "data_bronze",
        "deribit_options_history_raw": "data_raw_deribit_options_history",
        "deribit_options_history_bronze": "data_bronze_deribit_options_history",
    }
    if roots:
        default_roots.update({str(k): v for k, v in roots.items()})
    source_names = list(requested_sources) if requested_sources else list(default_roots.keys())
    details=[]
    status_counts={"complete":0, "partial":0, "empty":0, "missing":0}
    for name in source_names:
        root=Path(default_roots.get(name, name))
        item={"source": name, "root": str(root), "exists": root.exists(), "manifest_count": 0, "parquet_count": 0, "row_count": None, "coverage_fraction": None, "status": "missing"}
        if root.exists():
            manifests=list(root.rglob("*.manifest.json")) + list(root.rglob("manifest.json"))
            parquets=list(root.rglob("*.parquet"))
            item["manifest_count"] = len(manifests)
            item["parquet_count"] = len(parquets)
            row_sum=0
            row_seen=False
            cov_values=[]
            manifest_samples=[]
            for mp in manifests[:200]:
                try:
                    meta=json.loads(mp.read_text(encoding="utf-8"))
                except Exception:
                    continue
                manifest_samples.append(str(mp))
                if "row_count" in meta:
                    row_sum += int(meta.get("row_count") or 0); row_seen=True
                cov=meta.get("coverage", {}).get("coverage_fraction") if isinstance(meta.get("coverage"), dict) else meta.get("coverage_fraction")
                try:
                    if cov is not None:
                        cov_values.append(float(cov))
                except Exception:
                    pass
            item["sample_manifests"] = manifest_samples[:10]
            if row_seen:
                item["row_count"] = row_sum
            elif parquets:
                item["row_count"] = None
            if cov_values:
                item["coverage_fraction"] = min(cov_values)
            if parquets or manifests:
                if item["row_count"] == 0:
                    item["status"] = "empty"
                elif item["coverage_fraction"] is not None:
                    item["status"] = _coverage_status(1 if (item["row_count"] is None or item["row_count"] > 0) else 0, float(item["coverage_fraction"]))
                else:
                    item["status"] = "partial"
        status_counts[item["status"]] = status_counts.get(item["status"], 0) + 1
        details.append(item)
    payload={
        "audit_type": "collection_completeness",
        "schema_version": "collection_completeness_audit_v1",
        "start": str(start),
        "end": str(end),
        "time_contract": "[start, end)",
        "summary": {"checked_sources": len(details), **status_counts},
        "sources": details,
        "policy": "Reports collection/storage completeness only; no alpha feature quality inferred.",
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    out=Path(output_path)
    _atomic_write_json(payload, out)
    return DeribitCollectionAuditResult(str(start), str(end), str(out), len(details), status_counts.get("complete",0), status_counts.get("partial",0), status_counts.get("empty",0), status_counts.get("missing",0), round(time.perf_counter()-started, 6))


def _read_options_trades(paths: Iterable[str | Path]) -> tuple[pd.DataFrame, list[str]]:
    files = [Path(p) for p in paths]
    if not files:
        raise DeribitOptionsHistoryError("Aucun fichier trades options Deribit fourni")
    frames = []
    for path in files:
        if not path.exists():
            raise FileNotFoundError(f"Fichier trades options Deribit introuvable: {path}")
        if path.suffix.lower() == ".parquet":
            df = pd.read_parquet(path)
        elif path.suffix.lower() in {".csv", ".txt"}:
            df = pd.read_csv(path)
        else:
            raise DeribitOptionsHistoryError(f"Format non supporté pour {path}; utiliser parquet/csv")
        frames.append(df)
    out = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0].copy()
    return out, [str(p) for p in files]


def _normalize_trades(df: pd.DataFrame, *, currency: str) -> pd.DataFrame:
    out = df.copy()
    if "trade_datetime" in out.columns:
        out["trade_timestamp"] = pd.to_datetime(out["trade_datetime"], utc=True, errors="coerce")
    elif "timestamp" in out.columns:
        # Deribit history package uses millisecond epoch.
        out["trade_timestamp"] = pd.to_datetime(out["timestamp"], unit="ms", utc=True, errors="coerce")
    else:
        raise DeribitOptionsHistoryError("Colonnes timestamp/trade_datetime absentes")

    for col in [
        "price", "mark_price", "iv", "index_price", "contracts", "amount", "strike", "ttm_days",
        "moneyness_strike_over_index", "block_trade_leg_count", "open_interest", "open_interest_contracts",
    ]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")

    if "contracts" not in out.columns and "amount" in out.columns:
        out["contracts"] = out["amount"]
    if "amount" not in out.columns and "contracts" in out.columns:
        out["amount"] = out["contracts"]
    if "direction" not in out.columns:
        out["direction"] = pd.NA
    if "option_type" not in out.columns:
        # Infer from instrument_name suffix when possible: BTC-...-C/P.
        name = out.get("instrument_name", pd.Series(index=out.index, dtype=object)).astype(str)
        out["option_type"] = name.str.extract(r"-([CP])$", expand=False).map({"C": "call", "P": "put"})
    out["option_type"] = out["option_type"].astype(str).str.lower().replace({"c": "call", "p": "put"})

    if "expiry_token" not in out.columns:
        name = out.get("instrument_name", pd.Series(index=out.index, dtype=object)).astype(str)
        parsed = name.str.extract(r"^[A-Z]+-(?P<expiry>[^-]+)-(?P<strike>[0-9.]+)-(?P<option_cp>[CP])$")
        out["expiry_token"] = parsed["expiry"]
        if "strike" not in out.columns:
            out["strike"] = pd.to_numeric(parsed["strike"], errors="coerce")
    if "expiry_datetime" not in out.columns:
        out["expiry_datetime"] = out["expiry_token"].map(_parse_deribit_expiry_token)
    out["expiry_datetime"] = pd.to_datetime(out["expiry_datetime"], utc=True, errors="coerce")
    if "ttm_days" not in out.columns:
        out["ttm_days"] = (out["expiry_datetime"] - out["trade_timestamp"]).dt.total_seconds() / 86400.0

    if "moneyness_strike_over_index" not in out.columns and {"strike", "index_price"}.issubset(out.columns):
        out["moneyness_strike_over_index"] = out["strike"] / out["index_price"]
    if "notional_usd" not in out.columns:
        price = pd.to_numeric(out.get("price"), errors="coerce") if "price" in out.columns else pd.Series(index=out.index, dtype=float)
        index = pd.to_numeric(out.get("index_price"), errors="coerce") if "index_price" in out.columns else pd.Series(index=out.index, dtype=float)
        contracts = pd.to_numeric(out.get("contracts"), errors="coerce") if "contracts" in out.columns else pd.Series(1.0, index=out.index)
        out["notional_usd"] = price * index * contracts
    if "gamma_proxy" not in out.columns:
        out["gamma_proxy"] = [
            _bs_gamma_proxy(ip, st, iv, ttm)
            for ip, st, iv, ttm in zip(
                out.get("index_price", pd.Series(index=out.index, dtype=float)),
                out.get("strike", pd.Series(index=out.index, dtype=float)),
                out.get("iv", pd.Series(index=out.index, dtype=float)),
                out.get("ttm_days", pd.Series(index=out.index, dtype=float)),
            )
        ]
    out["gamma_proxy"] = pd.to_numeric(out["gamma_proxy"], errors="coerce")

    out["currency"] = currency.upper()
    out = out.loc[out["trade_timestamp"].notna()].copy()
    if "trade_id" in out.columns:
        out = out.drop_duplicates(subset=["trade_id"], keep="last")
    return out.sort_values("trade_timestamp", kind="stable").reset_index(drop=True)


def _weighted_mean(values: pd.Series, weights: pd.Series) -> float | None:
    v = pd.to_numeric(values, errors="coerce")
    w = pd.to_numeric(weights, errors="coerce").fillna(0).clip(lower=0)
    mask = v.notna() & w.notna() & (w > 0)
    if not mask.any():
        return None
    denom = float(w[mask].sum())
    if denom <= 0:
        return None
    return float((v[mask] * w[mask]).sum() / denom)


def _nearest_iv(df: pd.DataFrame, *, target_moneyness: float, target_days: float | None = None, option_type: str | None = None) -> float | None:
    if df.empty or "iv" not in df.columns:
        return None
    work = df.copy()
    if option_type is not None and "option_type" in work.columns:
        work = work[work["option_type"].astype(str).str.lower().eq(option_type)]
    work = work.dropna(subset=["iv", "moneyness_strike_over_index"])
    work = work[(work["iv"] > 0) & (work["iv"] < 1000)]
    if work.empty:
        return None
    dist = (work["moneyness_strike_over_index"] - target_moneyness).abs()
    if target_days is not None and "ttm_days" in work.columns:
        dist = dist + ((pd.to_numeric(work["ttm_days"], errors="coerce") - target_days).abs() / 30.0)
    work = work.assign(_dist=dist).sort_values(["_dist", "trade_timestamp"], kind="stable")
    return float(work.iloc[0]["iv"]) if not work.empty else None


def _aggregate_one_hour(group: pd.DataFrame) -> dict[str, Any]:
    calls = group[group["option_type"].astype(str).str.lower().eq("call")]
    puts = group[group["option_type"].astype(str).str.lower().eq("put")]
    buys = group[group.get("direction", pd.Series(index=group.index, dtype=object)).astype(str).str.lower().eq("buy")]
    sells = group[group.get("direction", pd.Series(index=group.index, dtype=object)).astype(str).str.lower().eq("sell")]
    contracts = pd.to_numeric(group.get("contracts"), errors="coerce").fillna(0)
    notional = pd.to_numeric(group.get("notional_usd"), errors="coerce").fillna(0)
    call_contracts = pd.to_numeric(calls.get("contracts"), errors="coerce").fillna(0) if not calls.empty else pd.Series(dtype=float)
    put_contracts = pd.to_numeric(puts.get("contracts"), errors="coerce").fillna(0) if not puts.empty else pd.Series(dtype=float)
    call_notional = pd.to_numeric(calls.get("notional_usd"), errors="coerce").fillna(0) if not calls.empty else pd.Series(dtype=float)
    put_notional = pd.to_numeric(puts.get("notional_usd"), errors="coerce").fillna(0) if not puts.empty else pd.Series(dtype=float)
    iv = pd.to_numeric(group.get("iv"), errors="coerce")
    buy_notional = pd.to_numeric(buys.get("notional_usd"), errors="coerce").fillna(0) if not buys.empty else pd.Series(dtype=float)
    sell_notional = pd.to_numeric(sells.get("notional_usd"), errors="coerce").fillna(0) if not sells.empty else pd.Series(dtype=float)
    gamma = pd.to_numeric(group.get("gamma_proxy"), errors="coerce") if "gamma_proxy" in group.columns else pd.Series(index=group.index, dtype=float)
    gamma_weight = contracts.fillna(0).clip(lower=0)
    gamma_notional = pd.to_numeric(group.get("notional_usd"), errors="coerce").fillna(0).clip(lower=0)
    oi_col = None
    for candidate in ("open_interest", "open_interest_contracts"):
        if candidate in group.columns:
            oi_col = pd.to_numeric(group[candidate], errors="coerce")
            break
    row: dict[str, Any] = {
        "deribit_opt_trade_count": int(len(group)),
        "deribit_opt_call_trade_count": int(len(calls)),
        "deribit_opt_put_trade_count": int(len(puts)),
        "deribit_opt_buy_trade_count": int(len(buys)),
        "deribit_opt_sell_trade_count": int(len(sells)),
        "deribit_opt_contracts": float(contracts.sum()),
        "deribit_opt_notional_usd": float(notional.sum()),
        "deribit_opt_buy_notional_usd": float(buy_notional.sum()) if len(buy_notional) else 0.0,
        "deribit_opt_sell_notional_usd": float(sell_notional.sum()) if len(sell_notional) else 0.0,
        "deribit_opt_flow": float((buy_notional.sum() if len(buy_notional) else 0.0) - (sell_notional.sum() if len(sell_notional) else 0.0)),
        "deribit_opt_gamma": _weighted_mean(gamma, gamma_weight),
        "deribit_opt_gamma_notional": float((gamma.fillna(0) * gamma_notional).sum()) if gamma.notna().any() else None,
        "deribit_opt_oi": float(oi_col.dropna().iloc[-1]) if oi_col is not None and oi_col.notna().any() else None,
        "deribit_opt_call_contracts": float(call_contracts.sum()) if len(call_contracts) else 0.0,
        "deribit_opt_put_contracts": float(put_contracts.sum()) if len(put_contracts) else 0.0,
        "deribit_opt_call_notional_usd": float(call_notional.sum()) if len(call_notional) else 0.0,
        "deribit_opt_put_notional_usd": float(put_notional.sum()) if len(put_notional) else 0.0,
        "deribit_opt_block_trade_count": int(group.get("block_trade_id", pd.Series(index=group.index)).notna().sum()),
        "deribit_opt_combo_trade_count": int(group.get("combo_trade_id", pd.Series(index=group.index)).notna().sum()),
        "deribit_opt_iv_observation_count": int(iv.dropna().shape[0]),
        "deribit_opt_iv_mean_observed": float(iv.mean()) if iv.notna().any() else None,
        "deribit_opt_iv_median_observed": float(iv.median()) if iv.notna().any() else None,
        "deribit_opt_iv_weighted_observed": _weighted_mean(iv, notional),
        "deribit_opt_atm_iv_observed": _nearest_iv(group, target_moneyness=1.0),
        "deribit_opt_atm_iv_7d_observed": _nearest_iv(group, target_moneyness=1.0, target_days=7),
        "deribit_opt_atm_iv_30d_observed": _nearest_iv(group, target_moneyness=1.0, target_days=30),
        "deribit_opt_atm_iv_90d_observed": _nearest_iv(group, target_moneyness=1.0, target_days=90),
        "deribit_opt_put_95_iv_observed": _nearest_iv(group, target_moneyness=0.95, option_type="put"),
        "deribit_opt_call_105_iv_observed": _nearest_iv(group, target_moneyness=1.05, option_type="call"),
    }
    row["deribit_opt_put_call_contract_ratio"] = float(row["deribit_opt_put_contracts"] / row["deribit_opt_call_contracts"]) if row["deribit_opt_call_contracts"] > 0 else None
    row["deribit_opt_put_call_notional_ratio"] = float(row["deribit_opt_put_notional_usd"] / row["deribit_opt_call_notional_usd"]) if row["deribit_opt_call_notional_usd"] > 0 else None
    row["deribit_opt_put_call_ratio"] = row["deribit_opt_put_call_contract_ratio"]
    if row["deribit_opt_put_95_iv_observed"] is not None and row["deribit_opt_call_105_iv_observed"] is not None:
        row["deribit_opt_skew_95p_105c_observed"] = float(row["deribit_opt_put_95_iv_observed"] - row["deribit_opt_call_105_iv_observed"])
    else:
        row["deribit_opt_skew_95p_105c_observed"] = None
    if row["deribit_opt_atm_iv_30d_observed"] is not None and row["deribit_opt_atm_iv_7d_observed"] is not None:
        row["deribit_opt_term_slope_30d_7d_observed"] = float(row["deribit_opt_atm_iv_30d_observed"] - row["deribit_opt_atm_iv_7d_observed"])
    else:
        row["deribit_opt_term_slope_30d_7d_observed"] = None
    return row



def build_deribit_options_history_simple_silver(
    bronze_paths: Iterable[str | Path],
    *,
    currency: str = "BTC",
    start: str,
    end: str,
    output_root: str | Path = "data_silver_deribit_options_history",
    interval: str = "1h",
    overwrite: bool = False,
) -> DeribitOptionsSimpleSilverResult:
    """Aggregate Bronze Deribit historical option trades into a simple PIT-safe Silver table.

    Sprint 70K policy: this layer is collection/merge infrastructure, not alpha
    feature engineering. It emits only source-faithful bar aggregates (counts,
    volumes, notional, active contracts, OI when present) with explicit bar-close
    availability. No IV surface, skew, gamma, regime, z-score, signal or forward
    interpolation is produced here.
    """
    started = time.perf_counter()
    ccy = currency.upper().strip()
    start_ts = pd.Timestamp(start)
    start_ts = start_ts.tz_localize("UTC") if start_ts.tzinfo is None else start_ts.tz_convert("UTC")
    end_ts = pd.Timestamp(end)
    end_ts = end_ts.tz_localize("UTC") if end_ts.tzinfo is None else end_ts.tz_convert("UTC")
    if end_ts <= start_ts:
        raise DeribitOptionsHistoryError("end doit être > start")
    freq = pd.Timedelta(interval)
    date_token = f"{start_ts.date()}_{end_ts.date()}_exclusive"
    out_path = Path(output_root) / ccy / interval / date_token / f"silver_deribit_options_history_simple_{ccy}_{interval}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        cov = meta.get("coverage", {})
        return DeribitOptionsSimpleSilverResult(
            currency=ccy, interval=interval, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path),
            row_count=int(meta.get("row_count", 0)), column_count=int(meta.get("column_count", 0)), trade_count=int(meta.get("trade_count", 0)),
            matched_bars=int(cov.get("matched_bars", 0)), coverage_fraction=float(cov.get("coverage_fraction", 0.0)),
            duration_sec=round(time.perf_counter()-started, 6), reused=True,
        )
    frames: list[pd.DataFrame] = []
    source_paths: list[str] = []
    for raw_path in bronze_paths:
        path = Path(raw_path)
        if not path.exists():
            raise FileNotFoundError(f"Bronze Deribit options history introuvable: {path}")
        frames.append(_read_any_table(path))
        source_paths.append(str(path))
    trades = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if trades.empty:
        trades = pd.DataFrame(columns=["source_timestamp", "available_at", "instrument_name", "option_type", "price", "amount", "contracts"])
    if "source_timestamp" not in trades.columns:
        trades["source_timestamp"] = _timestamp_from_any(trades)
    trades["source_timestamp"] = pd.to_datetime(trades["source_timestamp"], utc=True, errors="coerce")
    if "available_at" not in trades.columns:
        trades["available_at"] = trades["source_timestamp"]
    trades["available_at"] = pd.to_datetime(trades["available_at"], utc=True, errors="coerce")
    trades = trades[(trades["source_timestamp"] >= start_ts) & (trades["source_timestamp"] < end_ts)].copy()
    if "currency" in trades.columns:
        trades = trades[trades["currency"].astype(str).str.upper().eq(ccy)].copy()

    for col in ["amount", "contracts", "price", "index_price", "mark_price", "open_interest", "open_interest_contracts"]:
        if col in trades.columns:
            trades[col] = pd.to_numeric(trades[col], errors="coerce")
    if "contracts" not in trades.columns and "amount" in trades.columns:
        trades["contracts"] = trades["amount"]
    if "contracts" not in trades.columns:
        trades["contracts"] = pd.NA
    if "option_type" not in trades.columns:
        trades["option_type"] = pd.NA
    if "instrument_name" not in trades.columns:
        trades["instrument_name"] = pd.NA
    price_ref = None
    for candidate in ("index_price", "mark_price", "price"):
        if candidate in trades.columns:
            price_ref = pd.to_numeric(trades[candidate], errors="coerce")
            if price_ref.notna().any():
                break
    if price_ref is None:
        price_ref = pd.Series(index=trades.index, dtype="float64")
    contracts = pd.to_numeric(trades.get("contracts"), errors="coerce").fillna(0).abs()
    if "notional_usd" not in trades.columns:
        trades["notional_usd"] = contracts * price_ref.abs()
    else:
        trades["notional_usd"] = pd.to_numeric(trades["notional_usd"], errors="coerce")
    trades["bar_open_time"] = trades["source_timestamp"].dt.floor(interval)

    bar_opens = pd.date_range(start_ts, end_ts - freq, freq=interval, tz="UTC")
    base = pd.DataFrame({"bar_open_time": bar_opens})
    base["timestamp"] = base["bar_open_time"] + freq
    base["deribit_opt_hist_available_at"] = base["timestamp"]
    base["deribit_opt_hist_source_timestamp"] = pd.NaT

    rows: list[dict[str, Any]] = []
    if not trades.empty:
        for bar, grp in trades.dropna(subset=["bar_open_time"]).groupby("bar_open_time", sort=True):
            calls = grp[grp["option_type"].astype(str).str.lower().isin(["call", "c"])]
            puts = grp[grp["option_type"].astype(str).str.lower().isin(["put", "p"])]
            call_contracts = pd.to_numeric(calls.get("contracts"), errors="coerce").fillna(0).abs() if len(calls) else pd.Series(dtype="float64")
            put_contracts = pd.to_numeric(puts.get("contracts"), errors="coerce").fillna(0).abs() if len(puts) else pd.Series(dtype="float64")
            contracts_all = pd.to_numeric(grp.get("contracts"), errors="coerce").fillna(0).abs()
            notional = pd.to_numeric(grp.get("notional_usd"), errors="coerce").fillna(0).abs()
            oi_series = None
            for oi_col in ("open_interest", "open_interest_contracts"):
                if oi_col in grp.columns and pd.to_numeric(grp[oi_col], errors="coerce").notna().any():
                    oi_series = pd.to_numeric(grp[oi_col], errors="coerce")
                    break
            rows.append({
                "bar_open_time": bar,
                "deribit_opt_hist_source_timestamp": grp["source_timestamp"].max(),
                "deribit_opt_hist_trade_count": int(len(grp)),
                "deribit_opt_hist_call_trade_count": int(len(calls)),
                "deribit_opt_hist_put_trade_count": int(len(puts)),
                "deribit_opt_hist_contracts": float(contracts_all.sum()),
                "deribit_opt_hist_call_contracts": float(call_contracts.sum()) if len(call_contracts) else 0.0,
                "deribit_opt_hist_put_contracts": float(put_contracts.sum()) if len(put_contracts) else 0.0,
                "deribit_opt_hist_notional_usd": float(notional.sum()),
                "deribit_opt_hist_active_contract_count": int(grp["instrument_name"].nunique(dropna=True)),
                "deribit_opt_hist_oi": float(oi_series.dropna().iloc[-1]) if oi_series is not None and oi_series.notna().any() else None,
            })
    agg = pd.DataFrame(rows)
    silver = base.merge(agg, on="bar_open_time", how="left") if not agg.empty else base.copy()
    count_cols = [c for c in silver.columns if c.startswith("deribit_opt_hist_") and any(k in c for k in ["count", "contracts", "notional_usd"])]
    for col in count_cols:
        silver[col] = pd.to_numeric(silver[col], errors="coerce").fillna(0)
    if "deribit_opt_hist_put_contracts" in silver.columns and "deribit_opt_hist_call_contracts" in silver.columns:
        call = pd.to_numeric(silver["deribit_opt_hist_call_contracts"], errors="coerce")
        put = pd.to_numeric(silver["deribit_opt_hist_put_contracts"], errors="coerce")
        silver["deribit_opt_hist_put_call_volume_ratio"] = (put / call).where(call > 0)
    if "deribit_opt_hist_source_timestamp_y" in silver.columns:
        silver["deribit_opt_hist_source_timestamp"] = silver.pop("deribit_opt_hist_source_timestamp_y")
        silver = silver.drop(columns=["deribit_opt_hist_source_timestamp_x"], errors="ignore")
    silver["deribit_opt_hist_age_seconds"] = (silver["deribit_opt_hist_available_at"] - pd.to_datetime(silver["deribit_opt_hist_source_timestamp"], utc=True, errors="coerce")).dt.total_seconds()
    negative_age_count = int((pd.to_numeric(silver["deribit_opt_hist_age_seconds"], errors="coerce") < 0).sum())
    if negative_age_count:
        raise DeribitOptionsHistoryError(f"QA PIT Deribit historical simple silver bloquante: negative_age_count={negative_age_count}")
    matched_bars = int(pd.to_numeric(silver.get("deribit_opt_hist_trade_count", pd.Series(0, index=silver.index)), errors="coerce").fillna(0).gt(0).sum())
    coverage_fraction = float(matched_bars / len(silver)) if len(silver) else 0.0
    _atomic_write_parquet(silver, out_path)
    meta = {
        "storage_layer": "silver",
        "source": "deribit_history_public_api",
        "dataset": "silver_deribit_options_history_simple",
        "schema_version": "deribit_options_history_simple_silver_v1",
        "currency": ccy,
        "interval": interval,
        "start": str(start),
        "end": str(end),
        "time_contract": "[start, end)",
        "input_paths": source_paths,
        "output_path": str(out_path),
        "row_count": int(len(silver)),
        "column_count": int(len(silver.columns)),
        "trade_count": int(pd.to_numeric(silver.get("deribit_opt_hist_trade_count", pd.Series(dtype=float)), errors="coerce").fillna(0).sum()),
        "columns": list(silver.columns),
        "dtypes": {c: str(silver[c].dtype) for c in silver.columns},
        "coverage": {"expected_bars": int(len(silver)), "matched_bars": matched_bars, "coverage_fraction": coverage_fraction, "status": _coverage_status(matched_bars, coverage_fraction)},
        "aggregation_policy": "simple bar-close aggregates only; no IV/skew/gamma/regime/signal/ffill alpha engineering",
        "pit_metadata": {
            "source_timestamp_column": "deribit_opt_hist_source_timestamp",
            "available_at_column": "deribit_opt_hist_available_at",
            "availability_policy": "bar aggregates are available at bar close timestamp only",
            "pit_safe": True,
            "negative_age_count": negative_age_count,
        },
        "feature_lineage": {c: {"source": "deribit_options_history_bronze", "available_at": "deribit_opt_hist_available_at", "pit_policy": "bar-close backward-only", "alpha_feature": False} for c in silver.columns if str(c).startswith("deribit_opt_hist_")},
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsSimpleSilverResult(
        currency=ccy, interval=interval, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path),
        row_count=int(len(silver)), column_count=int(len(silver.columns)), trade_count=int(meta["trade_count"]), matched_bars=matched_bars,
        coverage_fraction=coverage_fraction, duration_sec=round(time.perf_counter()-started, 6), reused=False,
    )


def build_deribit_options_hourly_features(
    trade_paths: Iterable[str | Path],
    *,
    currency: str = "BTC",
    start: str,
    end: str,
    output_root: str | Path = "data_silver_deribit_options",
    interval: str = "1h",
    ffill_limit_hours: float = 6.0,
    overwrite: bool = False,
) -> DeribitOptionsSilverResult:
    started = time.perf_counter()
    ccy = currency.upper()
    start_ts = pd.Timestamp(start, tz="UTC") if pd.Timestamp(start).tzinfo is None else pd.Timestamp(start).tz_convert("UTC")
    end_ts = pd.Timestamp(end, tz="UTC") if pd.Timestamp(end).tzinfo is None else pd.Timestamp(end).tz_convert("UTC")
    if end_ts <= start_ts:
        raise DeribitOptionsHistoryError("end doit être > start")
    date_token = f"{start_ts.date()}_{end_ts.date()}_exclusive"
    out_path = Path(output_root) / ccy / interval / date_token / f"silver_deribit_options_features_{ccy}_{interval}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        return DeribitOptionsSilverResult(
            currency=ccy, interval=interval, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path),
            row_count=int(meta.get("row_count", 0)), column_count=int(meta.get("column_count", 0)), trade_count=int(meta.get("trade_count", 0)),
            observed_iv_rows=int(meta.get("observed_iv_rows", 0)), ffill_limit_hours=float(meta.get("ffill_policy", {}).get("limit_hours", ffill_limit_hours)),
            duration_sec=round(time.perf_counter()-started, 6), reused=True,
        )
    raw, source_paths = _read_options_trades(trade_paths)
    trades = _normalize_trades(raw, currency=ccy)
    trades = trades[(trades["trade_timestamp"] >= start_ts) & (trades["trade_timestamp"] < end_ts)].copy()
    if not trades.empty:
        trades["bar_open_time"] = trades["trade_timestamp"].dt.floor(interval)
    bar_opens = pd.date_range(start_ts, end_ts - pd.Timedelta(interval), freq=interval, tz="UTC")
    base = pd.DataFrame({"bar_open_time": bar_opens})
    base["timestamp"] = base["bar_open_time"] + pd.Timedelta(interval)
    base["deribit_opt_feature_available_at"] = base["timestamp"]
    rows = []
    if not trades.empty:
        for bar, grp in trades.groupby("bar_open_time", sort=True):
            r = {"bar_open_time": bar}
            r.update(_aggregate_one_hour(grp))
            rows.append(r)
    agg = pd.DataFrame(rows)
    merged = base.merge(agg, on="bar_open_time", how="left")
    zero_cols = [c for c in merged.columns if c.startswith("deribit_opt_") and any(k in c for k in ["count", "contracts", "notional_usd"])]
    for col in zero_cols:
        merged[col] = pd.to_numeric(merged[col], errors="coerce").fillna(0)
    # Ratios and IV/surface values remain NaN when no observation exists.
    observed_cols = [c for c in merged.columns if c.startswith("deribit_opt_") and c.endswith("_observed")]
    observed_cols += ["deribit_opt_put_call_contract_ratio", "deribit_opt_put_call_notional_ratio"]
    for col in observed_cols:
        if col in merged.columns:
            merged[col] = pd.to_numeric(merged[col], errors="coerce")
    limit = max(int(float(ffill_limit_hours)), 0)
    continuous_cols = [c for c in merged.columns if c.startswith("deribit_opt_") and (c.endswith("_observed") or c.endswith("_ratio"))]
    if "deribit_opt_oi" in merged.columns:
        continuous_cols.append("deribit_opt_oi")
    for col in continuous_cols:
        src = pd.to_numeric(merged[col], errors="coerce")
        ffilled = src.ffill(limit=limit) if limit > 0 else src.copy()
        last_time = pd.Series(pd.NaT, index=merged.index, dtype="datetime64[ns, UTC]")
        last_time.loc[src.notna()] = merged.loc[src.notna(), "deribit_opt_feature_available_at"]
        last_time = last_time.ffill(limit=limit) if limit > 0 else last_time
        age_hours = (merged["deribit_opt_feature_available_at"] - last_time).dt.total_seconds() / 3600.0
        stale = age_hours.isna() | (age_hours > float(ffill_limit_hours))
        base_name = col.removesuffix("_observed")
        merged[f"{base_name}_ffill_{int(ffill_limit_hours)}h"] = ffilled.where(~stale)
        merged[f"{base_name}_age_hours"] = age_hours
        merged[f"{base_name}_is_stale"] = stale.astype("boolean")
    # Stable institutional feature aliases requested by the Gold registry.
    alias_pairs = {
        "deribit_opt_atm_iv": f"deribit_opt_atm_iv_ffill_{int(ffill_limit_hours)}h",
        "deribit_opt_skew": f"deribit_opt_skew_95p_105c_ffill_{int(ffill_limit_hours)}h",
        "deribit_opt_put_call_ratio": f"deribit_opt_put_call_ratio_ffill_{int(ffill_limit_hours)}h",
        "deribit_opt_oi": f"deribit_opt_oi_ffill_{int(ffill_limit_hours)}h",
    }
    for alias, source_col in alias_pairs.items():
        if source_col in merged.columns:
            merged[alias] = merged[source_col]
    if "deribit_opt_gamma" in merged.columns:
        merged["deribit_opt_gamma"] = pd.to_numeric(merged["deribit_opt_gamma"], errors="coerce")
    if "deribit_opt_flow" in merged.columns:
        merged["deribit_opt_flow"] = pd.to_numeric(merged["deribit_opt_flow"], errors="coerce").fillna(0)

    merged["deribit_opt_source_trade_count_total"] = int(len(trades))
    merged["deribit_opt_no_trade_hour"] = (merged.get("deribit_opt_trade_count", pd.Series(0, index=merged.index)).fillna(0) == 0).astype("boolean")
    _atomic_write_parquet(merged, out_path)
    observed_iv_rows = int(pd.to_numeric(merged.get("deribit_opt_iv_observation_count", pd.Series(0, index=merged.index)), errors="coerce").fillna(0).gt(0).sum())
    meta = {
        "storage_layer": "silver",
        "source": "deribit_history_public_api",
        "dataset": "silver_deribit_options_features",
        "schema_version": "deribit_options_history_features_v2",
        "currency": ccy,
        "interval": interval,
        "start": str(start),
        "end": str(end),
        "time_contract": "[start, end)",
        "output_path": str(out_path),
        "input_paths": source_paths,
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "trade_count": int(len(trades)),
        "observed_iv_rows": observed_iv_rows,
        "columns": list(merged.columns),
        "dtypes": {c: str(merged[c].dtype) for c in merged.columns},
        "availability_policy": "features aggregated over [bar_open_time, timestamp) and available only at timestamp/bar close",
        "nan_policy": {
            "counts_volumes_notionals": "0 when no trade in hour",
            "iv_skew_term_structure_observed": "NaN when no observed option trade supports the feature",
            "ffill": "limited forward fill only from past observations with explicit age_hours and is_stale flags",
        },
        "ffill_policy": {"limit_hours": float(ffill_limit_hours), "no_future_interpolation": True},
        "v2_features": {
            "required_aliases": ["deribit_opt_atm_iv", "deribit_opt_skew", "deribit_opt_gamma", "deribit_opt_put_call_ratio", "deribit_opt_flow", "deribit_opt_oi"],
            "gamma_policy": "Black-Scholes spot gamma proxy weighted by contracts when IV/index/strike/TTM are available",
            "oi_policy": "uses open_interest/open_interest_contracts if present in raw trades or optional enriched payload; otherwise NaN with explicit lineage",
            "flow_policy": "buy_notional_usd - sell_notional_usd per closed bar",
        },
        "feature_lineage": {c: {"source": "deribit_history_public_api", "available_at": "deribit_opt_feature_available_at", "pit_policy": "bar-close backward-only"} for c in list(merged.columns) if str(c).startswith("deribit_opt_")},
        "merge_safety": {"pit_safe": True, "negative_age_count": 0},
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsSilverResult(
        currency=ccy, interval=interval, start=str(start), end=str(end), output_path=str(out_path), manifest_path=str(manifest_path),
        row_count=int(len(merged)), column_count=int(len(merged.columns)), trade_count=int(len(trades)), observed_iv_rows=observed_iv_rows,
        ffill_limit_hours=float(ffill_limit_hours), duration_sec=round(time.perf_counter()-started, 6), reused=False,
    )



def merge_deribit_options_history_simple_silver(
    *,
    symbol: str,
    interval: str,
    date_token: str,
    base_silver_root: str | Path,
    options_silver_path: str | Path,
    output_root: str | Path = "data_silver_all_deribit_options",
    tolerance: str = "0s",
    overwrite: bool = False,
) -> DeribitOptionsMergeResult:
    """PIT-safe as-of merge for Sprint 70K simple Deribit historical option Silver.

    Merges only the simple `deribit_opt_hist_*` collection aggregates generated
    from Bronze. This deliberately avoids the older advanced feature table.
    """
    started = time.perf_counter()
    sym = symbol.upper()
    year, month = date_token.split("-")
    base_dir = Path(base_silver_root) / sym / interval / year / month
    candidates = [
        base_dir / f"silver_deribit_options_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_deribit_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_dune_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_yfinance_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_defillama_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_merged_{sym}_{interval}_{date_token}.parquet",
    ]
    base_path = next((p for p in candidates if p.exists()), candidates[-1])
    if not base_path.exists():
        raise FileNotFoundError(f"Silver base introuvable: {base_path}")
    out_path = Path(output_root) / sym / interval / year / month / f"silver_deribit_options_history_merged_{sym}_{interval}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        return DeribitOptionsMergeResult(sym, interval, date_token, str(out_path), str(manifest_path), int(meta.get("row_count", 0)), int(meta.get("column_count", 0)), int(meta.get("coverage_report", {}).get("matched_rows", 0)), int(meta.get("merge_safety", {}).get("negative_age_count", 0)), round(time.perf_counter()-started, 6), True)
    base = pd.read_parquet(base_path)
    opt = pd.read_parquet(options_silver_path)
    base["timestamp"] = pd.to_datetime(base["timestamp"], utc=True, errors="coerce")
    if "deribit_opt_hist_available_at" not in opt.columns:
        raise DeribitOptionsHistoryError("options_silver_path doit contenir deribit_opt_hist_available_at généré par Sprint70K")
    opt["deribit_opt_hist_available_at"] = pd.to_datetime(opt["deribit_opt_hist_available_at"], utc=True, errors="coerce")

    # Sprint 70L6: Binance Silver rows are labelled at candle close
    # (e.g. 00:59:59.999), while the Sprint70K Deribit simple Silver stores
    # bar aggregates with `timestamp/available_at` at the next hour boundary
    # (e.g. 01:00:00). A strict zero-tolerance asof on those two fields
    # therefore yields matched_rows=0 even though both tables contain the same
    # hourly bars. For PIT safety, Deribit bar aggregates are considered
    # available at the exact Binance decision timestamp: bar_open + interval - 1ms.
    freq = pd.Timedelta(interval)
    one_ms = pd.Timedelta(milliseconds=1)
    if "bar_open_time" in opt.columns:
        opt["bar_open_time"] = pd.to_datetime(opt["bar_open_time"], utc=True, errors="coerce")
        opt["deribit_opt_hist_merge_available_at"] = opt["bar_open_time"] + freq - one_ms
        merge_right_on = "deribit_opt_hist_merge_available_at"
        merge_semantics = "bar_open_plus_interval_minus_1ms_matches_binance_decision_timestamp"
    else:
        # Compatibility fallback:
        # if timestamps already align exactly with the base Silver,
        # preserve exact equality to allow tolerance="0s" PIT merges.
        # Otherwise keep the historical -1ms fallback semantics.
        base_ts = set(base["timestamp"].dropna())
        opt_ts = set(opt["deribit_opt_hist_available_at"].dropna())

        if base_ts.intersection(opt_ts):
            opt["deribit_opt_hist_merge_available_at"] = opt["deribit_opt_hist_available_at"]
            merge_semantics = "exact_available_at_matches_base_timestamp"
        else:
            opt["deribit_opt_hist_merge_available_at"] = opt["deribit_opt_hist_available_at"] - one_ms
            merge_semantics = "available_at_minus_1ms_compatibility_fallback"

        merge_right_on = "deribit_opt_hist_merge_available_at"

    left = base.dropna(subset=["timestamp"]).sort_values("timestamp", kind="stable")
    right = opt.dropna(subset=[merge_right_on]).sort_values(merge_right_on, kind="stable")
    right = right.drop(columns=["timestamp"], errors="ignore")
    tol = pd.Timedelta(str(tolerance).replace("H", "h").replace("T", "min").replace("S", "s"))
    merged = pd.merge_asof(left, right, left_on="timestamp", right_on=merge_right_on, direction="backward", tolerance=tol)
    matched = merged[merge_right_on].notna() if merge_right_on in merged.columns else pd.Series(False, index=merged.index)

    # If a legacy file still fails the asof despite an identical hourly grid,
    # rescue by strict bar_open_time equality. This is safer than positional rescue
    # because it keeps a concrete temporal key.
    if not matched.any() and "bar_open_time" in opt.columns and "bar_open_time" in base.columns:
        left2 = left.copy()
        left2["bar_open_time"] = pd.to_datetime(left2["bar_open_time"], utc=True, errors="coerce")
        right2 = opt.drop(columns=["timestamp"], errors="ignore").copy()
        right2["bar_open_time"] = pd.to_datetime(right2["bar_open_time"], utc=True, errors="coerce")
        merged2 = left2.merge(right2, on="bar_open_time", how="left", suffixes=("", "_deribit_opt_hist"))
        if "deribit_opt_hist_merge_available_at" in merged2.columns:
            matched2 = merged2["deribit_opt_hist_merge_available_at"].notna()
            if matched2.any():
                merged = merged2
                matched = matched2
                merge_semantics = "strict_bar_open_time_equality_rescue_after_failed_asof"

    if not matched.any() and len(left) and len(right):
        raise DeribitOptionsHistoryError(
            "Deribit historical options merge matched_rows=0: probable désalignement timestamp. "
            f"left_min={left['timestamp'].min()} left_max={left['timestamp'].max()} "
            f"right_min={right[merge_right_on].min()} right_max={right[merge_right_on].max()} "
            f"semantics={merge_semantics}"
        )

    if matched.any():
        merge_available = pd.to_datetime(merged[merge_right_on], utc=True, errors="coerce")
        age = (merged["timestamp"] - merge_available).dt.total_seconds()
        merged["deribit_opt_hist_merge_age_seconds"] = age
        negative = int((age < 0).sum())
    else:
        merged["deribit_opt_hist_merge_age_seconds"] = pd.Series([pd.NA] * len(merged), dtype="Float64")
        negative = 0
    if negative:
        raise DeribitOptionsHistoryError(f"QA PIT Deribit options history bloquante: negative_age_count={negative}")

    trade_count_series = pd.to_numeric(
        merged.get("deribit_opt_hist_trade_count", pd.Series(0, index=merged.index)),
        errors="coerce",
    ).fillna(0)
    matched_trade_rows = int((matched & trade_count_series.gt(0)).sum())
    matched_trade_fraction = float(matched_trade_rows / len(merged)) if len(merged) else 0.0
    if matched.any() and matched_trade_rows == 0:
        # Important: with the simple hourly option Silver, an empty bar can still match
        # exactly on available_at. This warning prevents false confidence where
        # matched_rows_asof == row_count but no historical option trade was actually
        # present in the merged month.
        merged["_deribit_opt_hist_warning_no_trade_rows"] = True
    else:
        merged["_deribit_opt_hist_warning_no_trade_rows"] = False

    alpha_like = [c for c in merged.columns if str(c).startswith(("deribit_opt_atm_iv", "deribit_opt_skew", "deribit_opt_gamma", "deribit_opt_flow"))]
    if alpha_like:
        raise DeribitOptionsHistoryError(f"Sprint70K interdit les colonnes options alpha avancées dans ce merge: {alpha_like[:10]}")
    _atomic_write_parquet(merged, out_path)
    meta = {
        "storage_layer": "silver",
        "source": "binance_plus_deribit_historical_option_trades_simple",
        "dataset": "silver_deribit_options_history_merged",
        "schema_version": "deribit_options_history_simple_merge_v1",
        "symbol": sym,
        "interval": interval,
        "date_token": date_token,
        "output_path": str(out_path),
        "input_paths": {"base_silver": str(base_path), "deribit_options_history_simple_silver": str(options_silver_path)},
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "columns": list(merged.columns),
        "merge_config": {"join": "pd.merge_asof", "direction": "backward", "left_on": "timestamp", "right_on": merge_right_on, "tolerance": str(tolerance), "merge_semantics": merge_semantics, "pit_alignment_hotfix": "Sprint70L6"},
        "coverage_report": {
            "matched_rows": int(matched.sum()),
            "matched_rows_asof": int(matched.sum()),
            "matched_trade_rows": matched_trade_rows,
            "row_count": int(len(merged)),
            "coverage_fraction": float(matched.mean()) if len(merged) else 0.0,
            "trade_coverage_fraction": matched_trade_fraction,
            "coverage_status": _coverage_status(int(matched.sum()), float(matched.mean()) if len(merged) else 0.0),
            "trade_coverage_status": _coverage_status(matched_trade_rows, matched_trade_fraction),
        },
        "merge_safety": {"pit_safe": True, "negative_age_count": negative, "advanced_alpha_columns_blocked": True, "empty_bars_do_not_count_as_trade_coverage": True},
        "feature_lineage": {c: {"source": "deribit_options_history_simple_silver", "available_at": "deribit_opt_hist_available_at", "pit_policy": "backward merge_asof only", "alpha_feature": False} for c in merged.columns if str(c).startswith("deribit_opt_hist_")},
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsMergeResult(sym, interval, date_token, str(out_path), str(manifest_path), int(len(merged)), int(len(merged.columns)), int(matched.sum()), negative, round(time.perf_counter()-started, 6), False)


def merge_deribit_options_features(
    *,
    symbol: str,
    interval: str,
    date_token: str,
    base_silver_root: str | Path,
    options_silver_path: str | Path,
    output_root: str | Path = "data_silver_deribit_options_merged",
    tolerance: str = "0s",
    overwrite: bool = False,
) -> DeribitOptionsMergeResult:
    started = time.perf_counter()
    sym = symbol.upper()
    year, month = date_token.split("-")
    base_dir = Path(base_silver_root) / sym / interval / year / month
    candidates = [
        base_dir / f"silver_deribit_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_dune_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_yfinance_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_defillama_merged_{sym}_{interval}_{date_token}.parquet",
        base_dir / f"silver_merged_{sym}_{interval}_{date_token}.parquet",
    ]
    base_path = next((p for p in candidates if p.exists()), candidates[-1])
    if not base_path.exists():
        raise FileNotFoundError(f"Silver base introuvable: {base_path}")
    out_path = Path(output_root) / sym / interval / year / month / f"silver_deribit_options_merged_{sym}_{interval}_{date_token}.parquet"
    manifest_path = out_path.with_suffix(".manifest.json")
    if out_path.exists() and manifest_path.exists() and not overwrite:
        meta = json.loads(manifest_path.read_text(encoding="utf-8"))
        return DeribitOptionsMergeResult(sym, interval, date_token, str(out_path), str(manifest_path), int(meta.get("row_count", 0)), int(meta.get("column_count", 0)), int(meta.get("coverage_report", {}).get("matched_rows", 0)), int(meta.get("merge_safety", {}).get("negative_age_count", 0)), round(time.perf_counter()-started, 6), True)
    base = pd.read_parquet(base_path)
    opt = pd.read_parquet(options_silver_path)
    base["timestamp"] = pd.to_datetime(base["timestamp"], utc=True, errors="coerce")
    opt["deribit_opt_feature_available_at"] = pd.to_datetime(opt["deribit_opt_feature_available_at"], utc=True, errors="coerce")
    left = base.dropna(subset=["timestamp"]).sort_values("timestamp", kind="stable")
    right = opt.dropna(subset=["deribit_opt_feature_available_at"]).sort_values("deribit_opt_feature_available_at", kind="stable")
    # Avoid timestamp_x/timestamp_y after merge; the causal key is deribit_opt_feature_available_at.
    right = right.drop(columns=["timestamp"], errors="ignore")
    tol = pd.Timedelta(str(tolerance).replace("H", "h").replace("T", "min").replace("S", "s"))
    merged = pd.merge_asof(left, right, left_on="timestamp", right_on="deribit_opt_feature_available_at", direction="backward", tolerance=tol)
    matched = merged["deribit_opt_feature_available_at"].notna() if "deribit_opt_feature_available_at" in merged.columns else pd.Series(False, index=merged.index)
    if matched.any():
        age = (merged["timestamp"] - merged["deribit_opt_feature_available_at"]).dt.total_seconds()
        merged["deribit_opt_age_seconds"] = age
        negative = int((age < 0).sum())
    else:
        merged["deribit_opt_age_seconds"] = pd.Series([pd.NA] * len(merged), dtype="Float64")
        negative = 0
    if negative:
        raise DeribitOptionsHistoryError(f"QA PIT Deribit options bloquante: negative_age_count={negative}")
    _atomic_write_parquet(merged, out_path)
    meta = {
        "storage_layer": "silver",
        "source": "binance_plus_deribit_historical_option_trades_features",
        "dataset": "silver_deribit_options_merged",
        "schema_version": "deribit_options_history_merge_v2",
        "symbol": sym,
        "interval": interval,
        "date_token": date_token,
        "output_path": str(out_path),
        "input_paths": {"base_silver": str(base_path), "deribit_options_features": str(options_silver_path)},
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "columns": list(merged.columns),
        "merge_config": {"join": "pd.merge_asof", "direction": "backward", "left_on": "timestamp", "right_on": "deribit_opt_feature_available_at", "tolerance": str(tolerance)},
        "coverage_report": {"matched_rows": int(matched.sum()), "row_count": int(len(merged)), "coverage_fraction": float(matched.mean()) if len(merged) else 0.0},
        "merge_safety": {"pit_safe": True, "negative_age_count": negative},
        "created_at_utc": pd.Timestamp.utcnow().isoformat(),
    }
    _atomic_write_json(meta, manifest_path)
    return DeribitOptionsMergeResult(sym, interval, date_token, str(out_path), str(manifest_path), int(len(merged)), int(len(merged.columns)), int(matched.sum()), negative, round(time.perf_counter()-started, 6), False)
