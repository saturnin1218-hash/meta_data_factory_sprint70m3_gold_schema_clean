from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import requests


DERIBIT_BASE_URL = "https://www.deribit.com/api/v2"
DERIBIT_DATASETS = {"futures_snapshot", "options_snapshot"}
DERIBIT_KINDS = {"futures_snapshot": "future", "options_snapshot": "option"}


class DeribitError(RuntimeError):
    pass


@dataclass(frozen=True)
class DeribitFetchResult:
    dataset: str
    currency: str
    raw_path: str
    instrument_count: int
    snapshot_count: int
    fetched_at: str
    status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()




@dataclass(frozen=True)
class DeribitSilverContextResult:
    currency: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
    qa_status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()

@dataclass(frozen=True)
class DeribitBronzeResult:
    dataset: str
    currency: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
    qa_status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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


def _json_sha256(payload: Any) -> str:
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _normalize_dataset(dataset: str) -> str:
    ds = str(dataset).strip()
    aliases = {
        "futures": "futures_snapshot",
        "future": "futures_snapshot",
        "deribitFuturesSnapshot": "futures_snapshot",
        "options": "options_snapshot",
        "option": "options_snapshot",
        "deribitOptionsSnapshot": "options_snapshot",
    }
    ds = aliases.get(ds, ds)
    if ds not in DERIBIT_DATASETS:
        raise DeribitError(f"Dataset Deribit inconnu: {dataset}. Choix: {sorted(DERIBIT_DATASETS)}")
    return ds


def _deribit_get(endpoint: str, *, params: dict[str, Any] | None = None, timeout: float = 30.0, session: requests.Session | None = None) -> Any:
    client = session or requests.Session()
    response = client.get(f"{DERIBIT_BASE_URL}/{endpoint}", params=params, timeout=timeout)
    try:
        payload = response.json()
    except Exception as exc:
        raise DeribitError(f"Réponse Deribit non JSON endpoint={endpoint} status={response.status_code}") from exc
    if response.status_code != 200:
        raise DeribitError(f"Erreur HTTP Deribit endpoint={endpoint} status={response.status_code} payload={payload}")
    if not isinstance(payload, dict) or "result" not in payload:
        raise DeribitError(f"Réponse Deribit invalide endpoint={endpoint}: {payload}")
    return payload["result"]


def _safe_date_token(value: str | None = None) -> str:
    if value:
        return str(value)
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")


def _raw_path(raw_root: str | Path, dataset: str, currency: str, date_token: str) -> Path:
    return Path(raw_root) / "deribit" / dataset / currency.upper() / date_token / f"deribit_{dataset}_{currency.upper()}_{date_token}.json"


def _bronze_path(bronze_root: str | Path, dataset: str, currency: str, date_token: str) -> Path:
    return Path(bronze_root) / "deribit" / dataset / currency.upper() / date_token / f"deribit_{dataset}_{currency.upper()}_{date_token}.parquet"


def fetch_deribit_dataset(
    dataset: str,
    *,
    currency: str = "BTC",
    raw_root: str | Path = "data_raw",
    max_instruments: int = 25,
    expired: bool = False,
    depth: int = 20,
    timeout: float = 30.0,
    overwrite: bool = False,
    date_token: str | None = None,
    sleep_sec: float = 0.2,
    session: requests.Session | None = None,
) -> DeribitFetchResult:
    """Fetch a live Deribit instruments + orderbook snapshot into Raw JSON.

    This V1 is intentionally snapshot-based. It stores fetched_at/available_at so
    Bronze/Silver can remain point-in-time safe and never pretend this is a
    historical backfill.
    """
    started_perf = time.perf_counter()
    ds = _normalize_dataset(dataset)
    ccy = currency.upper().strip()
    if not ccy:
        raise DeribitError("currency Deribit vide")
    if max_instruments < 1:
        raise DeribitError("max_instruments doit être >= 1")
    if depth < 1:
        raise DeribitError("depth doit être >= 1")
    token = _safe_date_token(date_token)
    out = _raw_path(raw_root, ds, ccy, token)
    if out.exists() and not overwrite:
        with out.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        return DeribitFetchResult(
            dataset=ds,
            currency=ccy,
            raw_path=str(out),
            instrument_count=int(len(payload.get("instruments", []))),
            snapshot_count=int(len(payload.get("snapshots", []))),
            fetched_at=str(payload.get("fetched_at", "")),
            status="skipped_exists",
            duration_sec=round(time.perf_counter() - started_perf, 6),
            reused=True,
        )

    client = session or requests.Session()
    fetched_at = _utc_now_iso()
    params: dict[str, Any] = {"currency": ccy, "kind": DERIBIT_KINDS[ds]}
    # Important: do not send expired=False; Deribit REST can reject it.
    if expired:
        params["expired"] = "true"
    instruments = _deribit_get("public/get_instruments", params=params, timeout=timeout, session=client)
    if not isinstance(instruments, list):
        raise DeribitError(f"get_instruments n'a pas renvoyé une liste: {type(instruments).__name__}")
    selected = instruments[: int(max_instruments)]
    snapshots: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for inst in selected:
        name = inst.get("instrument_name") if isinstance(inst, dict) else None
        if not name:
            continue
        try:
            ob = _deribit_get(
                "public/get_order_book",
                params={"instrument_name": name, "depth": int(depth)},
                timeout=timeout,
                session=client,
            )
            snapshots.append({"instrument_name": name, "result": ob})
        except Exception as exc:  # keep partial raw evidence
            errors.append({"instrument_name": name, "error": str(exc)})
        if sleep_sec > 0:
            time.sleep(float(sleep_sec))

    payload = {
        "source": "deribit",
        "storage_layer": "raw",
        "schema_version": "deribit_raw_snapshot_v1",
        "dataset": ds,
        "currency": ccy,
        "kind": DERIBIT_KINDS[ds],
        "date_token": token,
        "fetched_at": fetched_at,
        "available_at": fetched_at,
        "request": {
            "base_url": DERIBIT_BASE_URL,
            "max_instruments": int(max_instruments),
            "expired": bool(expired),
            "depth": int(depth),
        },
        "instruments": selected,
        "snapshots": snapshots,
        "errors": errors,
    }
    payload["content_sha256"] = _json_sha256(payload)
    _atomic_write_json(out, payload)
    return DeribitFetchResult(
        dataset=ds,
        currency=ccy,
        raw_path=str(out),
        instrument_count=len(selected),
        snapshot_count=len(snapshots),
        fetched_at=fetched_at,
        status="ok" if not errors else "partial",
        duration_sec=round(time.perf_counter() - started_perf, 6),
        reused=False,
    )


def _to_utc_ms(value: Any) -> pd.Timestamp | pd.NaT:
    try:
        if value is None or pd.isna(value):
            return pd.NaT
        return pd.to_datetime(int(value), unit="ms", utc=True)
    except Exception:
        return pd.NaT


def _flatten_snapshot(snapshot: dict[str, Any], instrument_lookup: dict[str, dict[str, Any]], *, dataset: str, currency: str, fetched_at: str, available_at: str) -> dict[str, Any]:
    name = snapshot.get("instrument_name")
    result = snapshot.get("result") or {}
    inst = instrument_lookup.get(str(name), {})
    stats = result.get("stats") if isinstance(result.get("stats"), dict) else {}
    greeks = result.get("greeks") if isinstance(result.get("greeks"), dict) else {}
    bids = result.get("bids") if isinstance(result.get("bids"), list) else []
    asks = result.get("asks") if isinstance(result.get("asks"), list) else []
    best_bid_price = result.get("best_bid_price")
    best_ask_price = result.get("best_ask_price")
    mark_price = result.get("mark_price")
    index_price = result.get("index_price")
    underlying_price = result.get("underlying_price")
    row: dict[str, Any] = {
        "timestamp": _to_utc_ms(result.get("timestamp")),
        "source_timestamp": _to_utc_ms(result.get("timestamp")),
        "published_at": pd.to_datetime(fetched_at, utc=True, errors="coerce"),
        "available_at": pd.to_datetime(available_at, utc=True, errors="coerce"),
        "fetched_at": pd.to_datetime(fetched_at, utc=True, errors="coerce"),
        "source": "deribit",
        "dataset": dataset,
        "currency": currency,
        "instrument_name": name,
        "instrument_id": inst.get("instrument_id"),
        "kind": inst.get("kind"),
        "instrument_type": inst.get("instrument_type"),
        "state": result.get("state") or inst.get("state"),
        "is_active": inst.get("is_active"),
        "base_currency": inst.get("base_currency"),
        "quote_currency": inst.get("quote_currency"),
        "settlement_currency": inst.get("settlement_currency"),
        "expiration_timestamp": _to_utc_ms(inst.get("expiration_timestamp")),
        "creation_timestamp": _to_utc_ms(inst.get("creation_timestamp")),
        "settlement_period": inst.get("settlement_period"),
        "contract_size": inst.get("contract_size"),
        "strike": inst.get("strike"),
        "option_type": inst.get("option_type"),
        "tick_size": inst.get("tick_size"),
        "change_id": result.get("change_id"),
        "index_price": index_price,
        "underlying_price": underlying_price,
        "underlying_index": result.get("underlying_index"),
        "estimated_delivery_price": result.get("estimated_delivery_price"),
        "last_price": result.get("last_price"),
        "settlement_price": result.get("settlement_price"),
        "mark_price": mark_price,
        "min_price": result.get("min_price"),
        "max_price": result.get("max_price"),
        "open_interest": result.get("open_interest"),
        "best_bid_price": best_bid_price,
        "best_ask_price": best_ask_price,
        "best_bid_amount": result.get("best_bid_amount"),
        "best_ask_amount": result.get("best_ask_amount"),
        "bid_depth_levels": len(bids),
        "ask_depth_levels": len(asks),
        "stats_high": stats.get("high"),
        "stats_low": stats.get("low"),
        "stats_price_change": stats.get("price_change"),
        "volume": stats.get("volume"),
        "volume_usd": stats.get("volume_usd"),
        "volume_notional": stats.get("volume_notional"),
        "mark_iv": result.get("mark_iv"),
        "bid_iv": result.get("bid_iv"),
        "ask_iv": result.get("ask_iv"),
        "delta": greeks.get("delta"),
        "gamma": greeks.get("gamma"),
        "vega": greeks.get("vega"),
        "theta": greeks.get("theta"),
        "rho": greeks.get("rho"),
    }
    try:
        row["bid_ask_spread"] = float(best_ask_price) - float(best_bid_price)
    except Exception:
        row["bid_ask_spread"] = pd.NA
    try:
        row["bid_ask_spread_pct"] = (float(best_ask_price) / float(best_bid_price)) - 1.0 if float(best_bid_price) > 0 else pd.NA
    except Exception:
        row["bid_ask_spread_pct"] = pd.NA
    try:
        row["basis"] = float(mark_price) - float(index_price)
    except Exception:
        row["basis"] = pd.NA
    try:
        row["basis_pct"] = (float(mark_price) / float(index_price)) - 1.0 if float(index_price) > 0 else pd.NA
    except Exception:
        row["basis_pct"] = pd.NA
    try:
        row["moneyness"] = float(row["strike"]) / float(underlying_price) if float(underlying_price) > 0 else pd.NA
    except Exception:
        row["moneyness"] = pd.NA
    try:
        row["iv_spread"] = float(row["ask_iv"]) - float(row["bid_iv"])
    except Exception:
        row["iv_spread"] = pd.NA
    return row


def normalize_deribit_raw_payload(payload: dict[str, Any]) -> pd.DataFrame:
    dataset = _normalize_dataset(payload.get("dataset", ""))
    currency = str(payload.get("currency", "")).upper()
    fetched_at = str(payload.get("fetched_at") or _utc_now_iso())
    available_at = str(payload.get("available_at") or fetched_at)
    instruments = payload.get("instruments") if isinstance(payload.get("instruments"), list) else []
    snapshots = payload.get("snapshots") if isinstance(payload.get("snapshots"), list) else []
    lookup = {str(i.get("instrument_name")): i for i in instruments if isinstance(i, dict) and i.get("instrument_name")}
    rows = [_flatten_snapshot(s, lookup, dataset=dataset, currency=currency, fetched_at=fetched_at, available_at=available_at) for s in snapshots if isinstance(s, dict)]
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    for col in ("timestamp", "source_timestamp", "published_at", "available_at", "fetched_at", "expiration_timestamp", "creation_timestamp"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")
    numeric_cols = [
        "contract_size", "strike", "tick_size", "index_price", "underlying_price", "estimated_delivery_price",
        "last_price", "settlement_price", "mark_price", "min_price", "max_price", "open_interest",
        "best_bid_price", "best_ask_price", "best_bid_amount", "best_ask_amount", "stats_high", "stats_low",
        "stats_price_change", "volume", "volume_usd", "volume_notional", "mark_iv", "bid_iv", "ask_iv",
        "delta", "gamma", "vega", "theta", "rho", "bid_ask_spread", "bid_ask_spread_pct", "basis", "basis_pct",
        "moneyness", "iv_spread",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["timestamp", "instrument_name"]).sort_values(["timestamp", "instrument_name"], kind="stable")
    df = df.drop_duplicates(subset=["timestamp", "instrument_name"], keep="last").reset_index(drop=True)
    return df


def validate_deribit_bronze(df: pd.DataFrame, *, dataset: str) -> dict[str, Any]:
    ds = _normalize_dataset(dataset)
    diagnostics: dict[str, Any] = {
        "status": "ok",
        "errors": [],
        "warnings": [],
        "row_count": int(len(df)),
        "duplicate_timestamp_instrument_count": 0,
        "critical_null_counts": {},
        "invalid_price_count": 0,
        "invalid_open_interest_count": 0,
        "invalid_option_iv_count": 0,
    }
    critical = ["timestamp", "instrument_name", "available_at", "mark_price", "open_interest"]
    if ds == "futures_snapshot":
        critical += ["index_price"]
    if ds == "options_snapshot":
        critical += ["strike", "option_type", "underlying_price", "mark_iv"]
    if df.empty:
        diagnostics["status"] = "error"
        diagnostics["errors"].append("empty_bronze_dataframe")
        return diagnostics
    missing = [c for c in critical if c not in df.columns]
    if missing:
        diagnostics["status"] = "error"
        diagnostics["errors"].append(f"missing_columns:{','.join(missing)}")
        return diagnostics
    work = df.copy()
    diagnostics["duplicate_timestamp_instrument_count"] = int(work.duplicated(subset=["timestamp", "instrument_name"]).sum())
    for col in critical:
        diagnostics["critical_null_counts"][col] = int(work[col].isna().sum())
    for col in ("mark_price", "index_price", "underlying_price", "best_bid_price", "best_ask_price", "open_interest", "mark_iv", "bid_iv", "ask_iv"):
        if col in work.columns:
            work[col] = pd.to_numeric(work[col], errors="coerce")
    price_cols = [c for c in ["mark_price", "index_price", "underlying_price", "best_bid_price", "best_ask_price"] if c in work.columns]
    diagnostics["invalid_price_count"] = int((work[price_cols] < 0).any(axis=1).sum()) if price_cols else 0
    diagnostics["invalid_open_interest_count"] = int((work["open_interest"] < 0).sum()) if "open_interest" in work.columns else 0
    if ds == "options_snapshot":
        iv = work[[c for c in ["mark_iv", "bid_iv", "ask_iv"] if c in work.columns]]
        diagnostics["invalid_option_iv_count"] = int(((iv <= 0) | (iv >= 1000)).any(axis=1).sum()) if not iv.empty else 0
        if diagnostics["invalid_option_iv_count"]:
            diagnostics["warnings"].append("option_iv_outliers_present_filter_before_feature_use")
    if diagnostics["duplicate_timestamp_instrument_count"] > 0:
        diagnostics["errors"].append("duplicate_timestamp_instrument")
    if diagnostics["critical_null_counts"].get("timestamp", 0) > 0:
        diagnostics["errors"].append("null_timestamp")
    if diagnostics["critical_null_counts"].get("available_at", 0) > 0:
        diagnostics["errors"].append("null_available_at")
    if diagnostics["critical_null_counts"].get("instrument_name", 0) > 0:
        diagnostics["errors"].append("null_instrument_name")
    if diagnostics["invalid_price_count"] > 0:
        diagnostics["errors"].append("negative_prices")
    if diagnostics["invalid_open_interest_count"] > 0:
        diagnostics["errors"].append("negative_open_interest")
    if diagnostics["errors"]:
        diagnostics["status"] = "error"
    elif diagnostics["warnings"]:
        diagnostics["status"] = "warning"
    return diagnostics


def write_deribit_bronze(
    raw_paths: Iterable[str | Path],
    *,
    bronze_root: str | Path = "data_bronze",
    date_token: str | None = None,
    overwrite: bool = False,
    fail_on_qa_error: bool = True,
) -> list[DeribitBronzeResult]:
    results: list[DeribitBronzeResult] = []
    for raw_path in raw_paths:
        started = time.perf_counter()
        path = Path(raw_path)
        if not path.exists():
            raise FileNotFoundError(f"RAW Deribit introuvable: {path}")
        with path.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        ds = _normalize_dataset(payload.get("dataset", ""))
        currency = str(payload.get("currency", "")).upper()
        token = str(date_token or payload.get("date_token") or path.parent.name)
        out = _bronze_path(bronze_root, ds, currency, token)
        manifest = out.with_suffix(".manifest.json")
        if out.exists() and manifest.exists() and not overwrite:
            with manifest.open("r", encoding="utf-8") as f:
                meta = json.load(f)
            results.append(DeribitBronzeResult(
                dataset=ds,
                currency=currency,
                date_token=token,
                output_path=str(out),
                manifest_path=str(manifest),
                row_count=int(meta.get("row_count", 0)),
                column_count=int(meta.get("column_count", 0)),
                timestamp_min=meta.get("timestamp_min"),
                timestamp_max=meta.get("timestamp_max"),
                qa_status=str(meta.get("qa", {}).get("status", "unknown")),
                duration_sec=round(time.perf_counter() - started, 6),
                reused=True,
            ))
            continue
        df = normalize_deribit_raw_payload(payload)
        qa = validate_deribit_bronze(df, dataset=ds)
        if qa["status"] == "error" and fail_on_qa_error:
            raise DeribitError(f"QA Bronze Deribit bloquante dataset={ds} currency={currency} date_token={token}: {qa}")
        _atomic_write_parquet(df, out)
        ts_min = df["timestamp"].min().isoformat() if not df.empty and "timestamp" in df.columns else None
        ts_max = df["timestamp"].max().isoformat() if not df.empty and "timestamp" in df.columns else None
        meta = {
            "storage_layer": "bronze",
            "source": "deribit",
            "dataset": ds,
            "schema_version": "deribit_bronze_snapshot_v1",
            "currency": currency,
            "date_token": token,
            "output_path": str(out),
            "raw_paths": [str(path)],
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "columns": list(df.columns),
            "dtypes": {c: str(df[c].dtype) for c in df.columns},
            "timestamp_min": ts_min,
            "timestamp_max": ts_max,
            "available_at_policy": "snapshot_available_at_equals_fetched_at_v1",
            "timestamp_semantics": "Deribit order_book result.timestamp; live snapshot, not historical backfill",
            "qa": qa,
            "content_sha256": _json_sha256(df.to_dict(orient="records")),
            "created_at_utc": _utc_now_iso(),
        }
        _atomic_write_json(manifest, meta)
        results.append(DeribitBronzeResult(
            dataset=ds,
            currency=currency,
            date_token=token,
            output_path=str(out),
            manifest_path=str(manifest),
            row_count=int(len(df)),
            column_count=int(len(df.columns)),
            timestamp_min=ts_min,
            timestamp_max=ts_max,
            qa_status=str(qa.get("status")),
            duration_sec=round(time.perf_counter() - started, 6),
            reused=False,
        ))
    return results



def _silver_context_path(output_root: str | Path, currency: str, date_token: str) -> Path:
    return Path(output_root) / "deribit" / "context" / currency.upper() / date_token / f"silver_deribit_context_{currency.upper()}_{date_token}.parquet"

def _find_deribit_bronze_files(bronze_root: str | Path, currency: str, dataset: str, date_token: str | None = None) -> list[Path]:
    root = Path(bronze_root) / "deribit" / _normalize_dataset(dataset) / currency.upper()
    if date_token:
        pattern_root = root / str(date_token)
        return sorted(pattern_root.glob("*.parquet"))
    if not root.exists():
        return []
    token_dirs = sorted([p for p in root.iterdir() if p.is_dir()], key=lambda p: p.name)
    if not token_dirs:
        return []
    # Default to the latest snapshot token rather than silently mixing several live snapshots.
    return sorted(token_dirs[-1].glob("*.parquet"))

def _read_many_parquets(paths: Iterable[str | Path]) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for p in paths:
        path = Path(p)
        if path.exists():
            frames.append(pd.read_parquet(path))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)

def _safe_sum(series: pd.Series) -> float:
    return float(pd.to_numeric(series, errors="coerce").fillna(0).sum())

def _safe_mean(series: pd.Series) -> float | None:
    s = pd.to_numeric(series, errors="coerce").dropna()
    if s.empty:
        return None
    return float(s.mean())

def _nearest_row(df: pd.DataFrame, target_col: str = "moneyness", target: float = 1.0) -> pd.Series | None:
    if df.empty or target_col not in df.columns:
        return None
    work = df.copy()
    work["_distance"] = (pd.to_numeric(work[target_col], errors="coerce") - target).abs()
    work = work.dropna(subset=["_distance"]).sort_values(["_distance", "open_interest"], ascending=[True, False])
    if work.empty:
        return None
    return work.iloc[0]

def _build_deribit_context_row(futures_df: pd.DataFrame, options_df: pd.DataFrame, *, currency: str) -> dict[str, Any]:
    frames = [x for x in (futures_df, options_df) if x is not None and not x.empty and "timestamp" in x.columns]
    if not frames:
        raise DeribitError("Impossible de construire Silver Deribit: aucun timestamp Bronze disponible")
    all_ts = pd.concat([x[["timestamp", "available_at"]] for x in frames if "available_at" in x.columns], ignore_index=True)
    timestamp = pd.to_datetime(all_ts["timestamp"], utc=True, errors="coerce").max()
    available_at = pd.to_datetime(all_ts["available_at"], utc=True, errors="coerce").max()
    # Deribit snapshots are fetched instrument-by-instrument. In Bronze, available_at is
    # the API collection timestamp, while each instrument also has its own exchange
    # timestamp. A later instrument timestamp can be a few milliseconds/seconds after
    # the batch-level fetched_at, which would make available_at < timestamp and trigger
    # a false anti-lookahead failure in Silver. For a snapshot context row, the
    # conservative PIT-safe availability is the later of exchange timestamp and
    # collection timestamp.
    if pd.notna(timestamp) and (pd.isna(available_at) or available_at < timestamp):
        available_at = timestamp
    row: dict[str, Any] = {
        "timestamp": timestamp,
        "source_timestamp": timestamp,
        "available_at": available_at,
        "published_at": available_at,
        "source": "deribit",
        "currency": currency.upper(),
    }

    # Futures/perpetual context: keep PERPETUAL as the most comparable Binance-like perp signal,
    # and aggregate dated futures separately for basis/term pressure.
    if futures_df is not None and not futures_df.empty:
        fut = futures_df.copy()
        for col in ["mark_price", "index_price", "basis", "basis_pct", "open_interest", "volume", "volume_usd", "bid_ask_spread", "bid_ask_spread_pct"]:
            if col in fut.columns:
                fut[col] = pd.to_numeric(fut[col], errors="coerce")
        perp = fut[fut["instrument_name"].astype(str).str.contains("PERPETUAL", na=False)] if "instrument_name" in fut.columns else pd.DataFrame()
        if not perp.empty:
            p = perp.sort_values("timestamp").iloc[-1]
            for src, dst in [
                ("mark_price", "deribit_perp_mark_price"),
                ("index_price", "deribit_perp_index_price"),
                ("basis", "deribit_perp_basis"),
                ("basis_pct", "deribit_perp_basis_pct"),
                ("open_interest", "deribit_perp_open_interest"),
                ("volume", "deribit_perp_volume"),
                ("volume_usd", "deribit_perp_volume_usd"),
                ("bid_ask_spread", "deribit_perp_spread"),
                ("bid_ask_spread_pct", "deribit_perp_spread_pct"),
            ]:
                row[dst] = p.get(src) if src in p.index else None
        dated = fut[~fut["instrument_name"].astype(str).str.contains("PERPETUAL", na=False)] if "instrument_name" in fut.columns else fut
        row["deribit_futures_contract_count"] = int(len(fut))
        row["deribit_dated_futures_contract_count"] = int(len(dated))
        row["deribit_futures_total_open_interest"] = _safe_sum(fut.get("open_interest", pd.Series(dtype=float)))
        row["deribit_dated_futures_total_open_interest"] = _safe_sum(dated.get("open_interest", pd.Series(dtype=float))) if not dated.empty else 0.0
        row["deribit_dated_futures_avg_basis_pct"] = _safe_mean(dated.get("basis_pct", pd.Series(dtype=float))) if not dated.empty else None
        row["deribit_dated_futures_oi_weighted_basis_pct"] = None
        if not dated.empty and {"basis_pct", "open_interest"}.issubset(dated.columns):
            valid = dated.dropna(subset=["basis_pct", "open_interest"])
            denom = pd.to_numeric(valid["open_interest"], errors="coerce").clip(lower=0).sum()
            if denom and denom > 0:
                row["deribit_dated_futures_oi_weighted_basis_pct"] = float((valid["basis_pct"] * valid["open_interest"].clip(lower=0)).sum() / denom)

    if options_df is not None and not options_df.empty:
        opt = options_df.copy()
        for col in ["strike", "underlying_price", "mark_price", "mark_iv", "bid_iv", "ask_iv", "delta", "gamma", "vega", "theta", "rho", "open_interest", "volume", "volume_usd", "moneyness", "iv_spread"]:
            if col in opt.columns:
                opt[col] = pd.to_numeric(opt[col], errors="coerce")
        opt["expiration_timestamp"] = pd.to_datetime(opt.get("expiration_timestamp"), utc=True, errors="coerce")
        opt["timestamp"] = pd.to_datetime(opt.get("timestamp"), utc=True, errors="coerce")
        if "moneyness" not in opt.columns or opt["moneyness"].isna().all():
            opt["moneyness"] = opt["strike"] / opt["underlying_price"]
        opt["days_to_expiry"] = (opt["expiration_timestamp"] - opt["timestamp"]).dt.total_seconds() / 86400.0
        valid = opt[
            (opt["underlying_price"] > 0)
            & (opt["strike"] > 0)
            & (opt["mark_iv"] > 0)
            & (opt["mark_iv"] < 300)
            & (opt["open_interest"] >= 0)
            & (opt["days_to_expiry"] > 0)
        ].copy()
        liquid = valid[(valid["open_interest"] > 0)].copy()
        row["deribit_options_contract_count_raw"] = int(len(opt))
        row["deribit_options_contract_count_valid"] = int(len(valid))
        row["deribit_options_contract_count_liquid"] = int(len(liquid))
        row["deribit_options_invalid_iv_count"] = int(((opt["mark_iv"] <= 0) | (opt["mark_iv"] >= 300) | opt["mark_iv"].isna()).sum()) if "mark_iv" in opt.columns else int(len(opt))
        base = liquid if not liquid.empty else valid
        row["deribit_options_total_open_interest"] = _safe_sum(base.get("open_interest", pd.Series(dtype=float)))
        row["deribit_options_total_volume_usd"] = _safe_sum(base.get("volume_usd", pd.Series(dtype=float)))
        calls = base[base.get("option_type", pd.Series(dtype=str)).astype(str).str.lower().eq("call")] if "option_type" in base.columns else pd.DataFrame()
        puts = base[base.get("option_type", pd.Series(dtype=str)).astype(str).str.lower().eq("put")] if "option_type" in base.columns else pd.DataFrame()
        call_oi = _safe_sum(calls.get("open_interest", pd.Series(dtype=float))) if not calls.empty else 0.0
        put_oi = _safe_sum(puts.get("open_interest", pd.Series(dtype=float))) if not puts.empty else 0.0
        row["deribit_options_call_open_interest"] = call_oi
        row["deribit_options_put_open_interest"] = put_oi
        row["deribit_options_put_call_oi_ratio"] = float(put_oi / call_oi) if call_oi > 0 else None
        row["deribit_options_avg_mark_iv"] = _safe_mean(base.get("mark_iv", pd.Series(dtype=float))) if not base.empty else None
        # OI-weighted IV, gamma and vega are more robust than raw averages.
        if not base.empty and {"mark_iv", "open_interest"}.issubset(base.columns):
            w = base["open_interest"].clip(lower=0)
            row["deribit_options_oi_weighted_mark_iv"] = float((base["mark_iv"] * w).sum() / w.sum()) if w.sum() > 0 else row["deribit_options_avg_mark_iv"]
        else:
            row["deribit_options_oi_weighted_mark_iv"] = None
        row["deribit_options_net_gamma"] = _safe_sum(base.get("gamma", pd.Series(dtype=float)) * base.get("open_interest", pd.Series(dtype=float))) if not base.empty and {"gamma", "open_interest"}.issubset(base.columns) else None
        row["deribit_options_net_vega"] = _safe_sum(base.get("vega", pd.Series(dtype=float)) * base.get("open_interest", pd.Series(dtype=float))) if not base.empty and {"vega", "open_interest"}.issubset(base.columns) else None
        atm = _nearest_row(base, "moneyness", 1.0)
        if atm is not None:
            row["deribit_options_atm_instrument"] = atm.get("instrument_name")
            row["deribit_options_atm_mark_iv"] = atm.get("mark_iv")
            row["deribit_options_atm_moneyness"] = atm.get("moneyness")
            row["deribit_options_atm_days_to_expiry"] = atm.get("days_to_expiry")
        # Simple skew proxy: nearest OTM put around 0.95 moneyness minus nearest OTM call around 1.05.
        put_skew_row = _nearest_row(puts, "moneyness", 0.95) if not puts.empty else None
        call_skew_row = _nearest_row(calls, "moneyness", 1.05) if not calls.empty else None
        row["deribit_options_put_95_mark_iv"] = put_skew_row.get("mark_iv") if put_skew_row is not None else None
        row["deribit_options_call_105_mark_iv"] = call_skew_row.get("mark_iv") if call_skew_row is not None else None
        if put_skew_row is not None and call_skew_row is not None:
            row["deribit_options_95p_105c_skew"] = float(put_skew_row.get("mark_iv") - call_skew_row.get("mark_iv"))
        else:
            row["deribit_options_95p_105c_skew"] = None
        # Term structure proxy: nearest ATM IV by common buckets.
        for label, target_days in [("1d", 1), ("7d", 7), ("30d", 30), ("90d", 90)]:
            bucket = base.copy()
            bucket["_term_distance"] = (bucket["days_to_expiry"] - target_days).abs() + ((bucket["moneyness"] - 1.0).abs() * 30.0)
            bucket = bucket.dropna(subset=["_term_distance", "mark_iv"]).sort_values("_term_distance")
            row[f"deribit_options_atm_iv_{label}"] = float(bucket.iloc[0]["mark_iv"]) if not bucket.empty else None
        iv7 = row.get("deribit_options_atm_iv_7d")
        iv30 = row.get("deribit_options_atm_iv_30d")
        row["deribit_options_iv_term_slope_30d_7d"] = float(iv30 - iv7) if iv30 is not None and iv7 is not None else None
    return row

def validate_deribit_silver_context(df: pd.DataFrame) -> dict[str, Any]:
    diagnostics: dict[str, Any] = {
        "status": "ok",
        "errors": [],
        "warnings": [],
        "row_count": int(len(df)),
        "negative_age_count": 0,
        "required_null_counts": {},
    }
    required = ["timestamp", "available_at", "currency"]
    if df.empty:
        diagnostics["status"] = "error"
        diagnostics["errors"].append("empty_silver_context")
        return diagnostics
    for col in required:
        diagnostics["required_null_counts"][col] = int(df[col].isna().sum()) if col in df.columns else int(len(df))
        if col not in df.columns or diagnostics["required_null_counts"][col] > 0:
            diagnostics["errors"].append(f"null_or_missing_{col}")
    if {"timestamp", "available_at"}.issubset(df.columns):
        age = (pd.to_datetime(df["timestamp"], utc=True) - pd.to_datetime(df["available_at"], utc=True)).dt.total_seconds()
        diagnostics["negative_age_count"] = int((age > 0).sum())
        if diagnostics["negative_age_count"] > 0:
            diagnostics["errors"].append("available_at_before_source_timestamp")
    valid_count = int(df.get("deribit_options_contract_count_valid", pd.Series([0])).fillna(0).iloc[0]) if "deribit_options_contract_count_valid" in df.columns else 0
    if valid_count == 0:
        diagnostics["warnings"].append("no_valid_options_contracts_for_context")
    if diagnostics["errors"]:
        diagnostics["status"] = "error"
    elif diagnostics["warnings"]:
        diagnostics["status"] = "warning"
    return diagnostics

def build_deribit_silver_context(
    *,
    currency: str = "BTC",
    bronze_root: str | Path = "data_bronze",
    output_root: str | Path = "data_silver_deribit",
    date_token: str | None = None,
    futures_paths: Iterable[str | Path] | None = None,
    options_paths: Iterable[str | Path] | None = None,
    overwrite: bool = False,
    fail_on_qa_error: bool = True,
) -> DeribitSilverContextResult:
    started = time.perf_counter()
    ccy = currency.upper().strip()
    fut_paths = list(futures_paths or _find_deribit_bronze_files(bronze_root, ccy, "futures_snapshot", date_token))
    opt_paths = list(options_paths or _find_deribit_bronze_files(bronze_root, ccy, "options_snapshot", date_token))
    if not fut_paths and not opt_paths:
        raise FileNotFoundError(f"Aucun Bronze Deribit trouvé pour {ccy} sous {bronze_root}")
    token = str(date_token or Path((fut_paths or opt_paths)[-1]).parent.name)
    out = _silver_context_path(output_root, ccy, token)
    manifest = out.with_suffix(".manifest.json")
    if out.exists() and manifest.exists() and not overwrite:
        with manifest.open("r", encoding="utf-8") as f:
            meta = json.load(f)
        return DeribitSilverContextResult(
            currency=ccy, date_token=token, output_path=str(out), manifest_path=str(manifest),
            row_count=int(meta.get("row_count", 0)), column_count=int(meta.get("column_count", 0)),
            timestamp_min=meta.get("timestamp_min"), timestamp_max=meta.get("timestamp_max"),
            qa_status=str(meta.get("qa", {}).get("status", "unknown")),
            duration_sec=round(time.perf_counter() - started, 6), reused=True,
        )
    futures_df = _read_many_parquets(fut_paths)
    options_df = _read_many_parquets(opt_paths)
    row = _build_deribit_context_row(futures_df, options_df, currency=ccy)
    df = pd.DataFrame([row])
    for col in ["timestamp", "source_timestamp", "available_at", "published_at"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")

    # Sprint65 dtype hardening: all scalar Deribit risk metrics must stay numeric.
    # Pandas may infer object when the single context row contains None values; this
    # breaks downstream ML/governance and merge manifests. Keep identifiers as
    # object, but force every other deribit_* feature candidate to numeric.
    non_numeric_deribit_columns = {
        "deribit_options_atm_instrument",
    }
    for col in list(df.columns):
        if col.startswith("deribit_") and col not in non_numeric_deribit_columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.sort_values("timestamp").reset_index(drop=True)
    qa = validate_deribit_silver_context(df)
    if qa["status"] == "error" and fail_on_qa_error:
        raise DeribitError(f"QA Silver Deribit bloquante currency={ccy} date_token={token}: {qa}")
    _atomic_write_parquet(df, out)
    ts_min = df["timestamp"].min().isoformat() if not df.empty else None
    ts_max = df["timestamp"].max().isoformat() if not df.empty else None
    meta = {
        "storage_layer": "silver",
        "source": "deribit",
        "dataset": "deribit_context",
        "schema_version": "deribit_silver_context_v1",
        "currency": ccy,
        "date_token": token,
        "output_path": str(out),
        "source_paths": {"futures_snapshot": [str(p) for p in fut_paths], "options_snapshot": [str(p) for p in opt_paths]},
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns": list(df.columns),
        "dtypes": {c: str(df[c].dtype) for c in df.columns},
        "timestamp_min": ts_min,
        "timestamp_max": ts_max,
        "available_at_policy": "max_source_available_at_from_deribit_live_snapshots",
        "merge_safety": {"pit_safe": True, "negative_age_count": qa.get("negative_age_count", 0)},
        "qa": qa,
        "feature_notes": {
            "options_filter": "valid options require underlying_price>0, strike>0, 0<mark_iv<300, days_to_expiry>0; liquid subset open_interest>0",
            "atm_iv": "nearest moneyness to 1.0 in liquid subset when available, otherwise valid subset",
            "skew": "nearest put moneyness 0.95 mark_iv minus nearest call moneyness 1.05 mark_iv",
            "term_structure": "nearest ATM-like contract to 1d/7d/30d/90d buckets",
        },
        "content_sha256": _json_sha256(df.to_dict(orient="records")),
        "created_at_utc": _utc_now_iso(),
    }
    _atomic_write_json(manifest, meta)
    return DeribitSilverContextResult(
        currency=ccy, date_token=token, output_path=str(out), manifest_path=str(manifest),
        row_count=int(len(df)), column_count=int(len(df.columns)), timestamp_min=ts_min, timestamp_max=ts_max,
        qa_status=str(qa.get("status")), duration_sec=round(time.perf_counter() - started, 6), reused=False,
    )

def run_deribit_e2e(
    *,
    datasets: Iterable[str] = ("futures_snapshot", "options_snapshot"),
    currency: str = "BTC",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    max_instruments: int = 25,
    expired: bool = False,
    depth: int = 20,
    timeout: float = 30.0,
    overwrite: bool = False,
    date_token: str | None = None,
    sleep_sec: float = 0.2,
    fail_on_qa_error: bool = True,
) -> dict[str, Any]:
    fetch_results: list[DeribitFetchResult] = []
    raw_paths: list[str] = []
    for ds in datasets:
        fr = fetch_deribit_dataset(
            ds,
            currency=currency,
            raw_root=raw_root,
            max_instruments=max_instruments,
            expired=expired,
            depth=depth,
            timeout=timeout,
            overwrite=overwrite,
            date_token=date_token,
            sleep_sec=sleep_sec,
        )
        fetch_results.append(fr)
        raw_paths.append(fr.raw_path)
    bronze_results = write_deribit_bronze(raw_paths, bronze_root=bronze_root, date_token=date_token, overwrite=overwrite, fail_on_qa_error=fail_on_qa_error)
    return {
        "status": "ok" if all(r.status == "ok" or r.reused for r in fetch_results) else "partial",
        "source": "deribit",
        "currency": currency.upper(),
        "fetch": [r.to_dict() for r in fetch_results],
        "bronze": [r.to_dict() for r in bronze_results],
    }
