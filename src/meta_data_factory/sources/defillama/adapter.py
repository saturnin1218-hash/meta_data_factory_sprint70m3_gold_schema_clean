from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests


DEFILLAMA_DATASETS: dict[str, dict[str, Any]] = {
    # Sprint 51 core datasets. Endpoints are free/no-auth DefiLlama endpoints.
    "stablecoins": {
        # Sprint 52.1 hotfix: historical daily stablecoin market cap/supply chart.
        # The former /stablecoins endpoint is a current snapshot and produced empty
        # Bronze tables for historical [start, end) requests.
        "url": "https://stablecoins.llama.fi/stablecoincharts/all",
        "params": {},
        "granularity": "daily",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "chain_tvl": {
        "url": "https://api.llama.fi/v2/historicalChainTvl",
        "params": {},
        "granularity": "daily",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "protocol_tvl": {
        "url": "https://api.llama.fi/protocols",
        "params": {},
        "granularity": "daily_snapshot_current_protocols",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "dex_volumes": {
        "url": "https://api.llama.fi/overview/dexs",
        "params": {"excludeTotalDataChart": "false", "excludeTotalDataChartBreakdown": "false"},
        "granularity": "daily",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "perp_volumes": {
        "requires_paid_api": True,
        "url": "https://api.llama.fi/overview/derivatives",
        "params": {"excludeTotalDataChart": "false", "excludeTotalDataChartBreakdown": "false"},
        "granularity": "daily",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "fees_revenue": {
        "url": "https://api.llama.fi/overview/fees",
        "params": {"excludeTotalDataChart": "false", "excludeTotalDataChartBreakdown": "false"},
        "granularity": "daily",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "yields": {
        "url": "https://yields.llama.fi/pools",
        "params": {},
        "granularity": "snapshot_intraday_possible",
        "revision_policy": "snapshot_based_current_pools",
    },
    "bridges": {
        "url": "https://bridges.llama.fi/bridges",
        "params": {},
        "granularity": "daily_or_snapshot_by_endpoint",
        "revision_policy": "snapshot_based_reconstructed_history",
    },
    "hacks": {
        "url": "https://api.llama.fi/hacks",
        "params": {},
        "granularity": "event_driven",
        "revision_policy": "event_snapshot_based",
    },
}


class DefiLlamaError(RuntimeError):
    pass


@dataclass(frozen=True)
class DefiLlamaFetchResult:
    dataset: str
    raw_path: str
    url: str
    status: str
    row_hint: int | None
    fetched_at: str
    content_sha256: str
    duration_sec: float = 0.0
    requires_paid_api: bool = False
    skip_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass(frozen=True)
class DefiLlamaBronzeResult:
    dataset: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
    duration_sec: float = 0.0
    reused: bool = False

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


def _json_sha256(payload: Any) -> str:
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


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


def _count_hint(payload: Any) -> int | None:
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict):
        for key in ("protocols", "peggedAssets", "pools", "bridges", "hacks", "chainTvls", "data"):
            value = payload.get(key)
            if isinstance(value, list):
                return len(value)
        for key in ("totalDataChart", "totalDataChartBreakdown"):
            value = payload.get(key)
            if isinstance(value, list):
                return len(value)
    return None


def fetch_defillama_dataset(
    dataset: str,
    *,
    start: str | date,
    end: str | date,
    raw_root: str | Path = "data_raw_defillama",
    timeout: float = 30.0,
    overwrite: bool = False,
    session: requests.Session | None = None,
    skip_paid_api: bool = True,
) -> DefiLlamaFetchResult:
    """Fetch one DefiLlama free-API dataset into an immutable raw JSON snapshot.

    The API is mostly snapshot/reconstructed-history oriented, so the raw file stores
    fetched_at and the requested [start, end) contract. Bronze is responsible for
    filtering rows that have an observation timestamp.
    """
    started_perf = time.perf_counter()
    ds = str(dataset).strip()
    if ds not in DEFILLAMA_DATASETS:
        raise DefiLlamaError(f"Dataset DefiLlama inconnu: {dataset}. Choix: {sorted(DEFILLAMA_DATASETS)}")
    started = _parse_date(start)
    ended = _parse_date(end)
    if ended <= started:
        raise DefiLlamaError("Contrat temporel invalide: end doit être strictement supérieur à start ([start, end)).")

    spec = DEFILLAMA_DATASETS[ds]
    fetched_at = _utc_now_iso()
    token = _date_token(started, ended)
    out = Path(raw_root) / "defillama" / ds / token / f"{ds}_{token}.json"
    if out.exists() and not overwrite:
        with out.open("r", encoding="utf-8") as f:
            existing = json.load(f)
        payload = existing.get("payload")
        return DefiLlamaFetchResult(ds, str(out), spec["url"], "skipped_exists", _count_hint(payload), existing.get("fetched_at", ""), existing.get("content_sha256", ""), round(time.perf_counter() - started_perf, 6), bool(spec.get("requires_paid_api", False)), None)

    http = session or requests.Session()
    response = http.get(spec["url"], params=spec.get("params") or {}, timeout=timeout)
    if response.status_code == 402 and skip_paid_api:
        return DefiLlamaFetchResult(
            ds,
            "",
            spec["url"],
            "skipped_requires_paid_api",
            None,
            fetched_at,
            "",
            round(time.perf_counter() - started_perf, 6),
            True,
            "HTTP 402 Payment Required / paid API plan required",
        )
    if response.status_code >= 400:
        raise DefiLlamaError(f"HTTP {response.status_code} DefiLlama dataset={ds} url={spec['url']}: {response.text[:300]}")
    payload = response.json()
    content_hash = _json_sha256(payload)
    envelope = {
        "storage_layer": "raw",
        "source": "defillama",
        "dataset": ds,
        "endpoint_url": spec["url"],
        "endpoint_params": spec.get("params") or {},
        "requested_start": started.isoformat(),
        "requested_end": ended.isoformat(),
        "time_contract": "[start, end)",
        "fetched_at": fetched_at,
        "available_at": fetched_at,
        "granularity": spec.get("granularity"),
        "revision_policy": spec.get("revision_policy"),
        "availability_quality": "snapshot_api_not_true_vintage",
        "content_sha256": content_hash,
        "payload": payload,
    }
    _atomic_write_json(out, envelope)
    return DefiLlamaFetchResult(ds, str(out), spec["url"], "downloaded", _count_hint(payload), fetched_at, content_hash, round(time.perf_counter() - started_perf, 6), bool(spec.get("requires_paid_api", False)), None)


def fetch_many_defillama_datasets(datasets: Iterable[str], *, workers: int = 1, **kwargs: Any) -> list[DefiLlamaFetchResult]:
    """Fetch multiple DefiLlama datasets with deterministic ordering.

    Sprint 53 aligns DefiLlama with the Binance multi-dataset CLI contract.
    `workers=1` remains the default for reproducibility and easier debugging; values >1
    parallelize independent dataset HTTP calls while preserving result order. A custom
    `session` is treated as non-thread-safe and forces sequential mode.
    """
    unique = list(dict.fromkeys(str(ds) for ds in datasets))
    if not unique:
        raise DefiLlamaError("Aucun dataset DefiLlama fourni.")
    session = kwargs.get("session")
    if workers <= 1 or session is not None or len(unique) == 1:
        return [fetch_defillama_dataset(ds, **kwargs) for ds in unique]
    max_workers = max(1, min(int(workers), len(unique)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(fetch_defillama_dataset, ds, **kwargs) for ds in unique]
        return [f.result() for f in futures]


def _coerce_timestamp(value: Any) -> pd.Timestamp | pd.NaT:
    if value in (None, ""):
        return pd.NaT
    try:
        # DefiLlama endpoints are not fully consistent:
        # - most charts use Unix seconds (1704067200)
        # - some exports/derived endpoints may expose Unix milliseconds
        # - a few stablecoin chart variants have historically exposed Unix days
        #   (~19723 for 2024-01-01). Treating those as seconds sends rows to
        #   1970 and makes Bronze empty after [start, end) filtering.
        if isinstance(value, str):
            stripped = value.strip()
            if stripped.isdigit():
                value = int(stripped)
            else:
                return pd.to_datetime(value, utc=True)
        if isinstance(value, (int, float)):
            v = float(value)
            if 10_000 <= v < 100_000:
                return pd.to_datetime(value, unit="D", origin="unix", utc=True)
            unit = "s" if v < 10_000_000_000 else "ms"
            return pd.to_datetime(value, unit=unit, utc=True)
        return pd.to_datetime(value, utc=True)
    except Exception:
        return pd.NaT


def _flatten_record(record: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in record.items():
        col = f"{prefix}{key}" if not prefix else f"{prefix}_{key}"
        if isinstance(value, dict):
            # Keep nested objects as JSON to avoid schema explosion, plus flatten shallow numerics/strings.
            out[col] = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
            for k2, v2 in value.items():
                if not isinstance(v2, (dict, list)):
                    out[f"{col}_{k2}"] = v2
        elif isinstance(value, list):
            out[col] = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
        else:
            out[col] = value
    return out



def _extract_number(value: Any) -> float | None:
    """Best-effort numeric extractor for DefiLlama nested metric cells.

    Stablecoin endpoints commonly expose rows like:
    {"date": 1704067200, "totalCirculatingUSD": {"peggedUSD": 129e9}}
    or list rows like [1704067200, {"totalCirculatingUSD": {"peggedUSD": ...}}].
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    if isinstance(value, dict):
        for key in ("peggedUSD", "usd", "USD", "value", "total", "marketCap", "circulating"):
            if key in value:
                out = _extract_number(value.get(key))
                if out is not None:
                    return out
        for nested in value.values():
            out = _extract_number(nested)
            if out is not None:
                return out
    return None


def _normalise_stablecoin_record(entry: Any) -> dict[str, Any] | None:
    """Normalise every known/free stablecoins chart row shape into one Bronze row.

    Supported shapes:
    - {"date": unix, "totalCirculatingUSD": {"peggedUSD": ...}, ...}
    - [unix, {"totalCirculatingUSD": {"peggedUSD": ...}, ...}]
    - [unix, value]
    """
    if isinstance(entry, dict):
        rec = dict(entry)
    elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
        rec = {"date": entry[0]}
        if isinstance(entry[1], dict):
            rec.update(entry[1])
        else:
            rec["stablecoin_total_supply_usd"] = entry[1]
    else:
        return None

    # Normalize raw date cells early so pandas/pyarrow do not infer mixed
    # int/string object columns for otherwise identical Unix-day timestamps.
    raw_date = rec.get("date")
    if isinstance(raw_date, str) and raw_date.strip().isdigit():
        rec["date"] = int(raw_date.strip())

    # Create stable, feature-friendly aliases while keeping the raw flattened fields.
    total_usd = (
        _extract_number(rec.get("stablecoin_total_supply_usd"))
        or _extract_number(rec.get("totalCirculatingUSD"))
        or _extract_number(rec.get("totalCirculating"))
        or _extract_number(rec.get("peggedUSD"))
    )
    if total_usd is not None:
        rec["stablecoin_total_supply_usd"] = total_usd
        rec["stablecoin_total_supply"] = total_usd
    bridged_usd = _extract_number(rec.get("totalBridgedToUSD"))
    if bridged_usd is not None:
        rec["stablecoin_total_bridged_usd"] = bridged_usd
    return rec

def _records_from_payload(dataset: str, payload: Any) -> list[dict[str, Any]]:
    if dataset == "stablecoins":
        # Dedicated robust path: the free stablecoin chart endpoint has changed
        # shape several times. Do not let list-of-list rows be silently dropped.
        base = []
        if isinstance(payload, list):
            for entry in payload:
                row = _normalise_stablecoin_record(entry)
                if row is not None:
                    row.setdefault("series_kind", "stablecoincharts_all")
                    base.append(row)
        elif isinstance(payload, dict):
            for key in ("peggedUSD", "totalCirculatingUSD", "totalCirculating", "totalDataChart", "data", "chart"):
                values = payload.get(key)
                if not isinstance(values, list):
                    continue
                for entry in values:
                    row = _normalise_stablecoin_record(entry)
                    if row is not None:
                        row.setdefault("series_kind", key)
                        base.append(row)
            if not base:
                # Fallback for /stablecoins current snapshot. This is not historical;
                # Bronze may keep it only when the requested window includes fetched_at.
                base = payload.get("peggedAssets", [])
        else:
            base = []
    elif isinstance(payload, list):
        base = payload
    elif isinstance(payload, dict):
        if dataset == "yields":
            base = payload.get("data") or payload.get("pools", [])
        elif dataset == "bridges":
            base = payload.get("bridges", [])
        elif dataset == "hacks":
            base = payload.get("hacks", []) if isinstance(payload.get("hacks"), list) else payload.get("data", [])
        elif dataset in {"dex_volumes", "perp_volumes", "fees_revenue"}:
            base = []
            for entry in payload.get("totalDataChart") or []:
                if isinstance(entry, list) and len(entry) >= 2:
                    base.append({"date": entry[0], "total_value": entry[1], "series_kind": "totalDataChart"})
                elif isinstance(entry, dict):
                    r = dict(entry); r.setdefault("series_kind", "totalDataChart"); base.append(r)
            for proto in payload.get("protocols") or []:
                if isinstance(proto, dict):
                    r = dict(proto); r.setdefault("series_kind", "protocol_snapshot"); base.append(r)
        else:
            for key in ("protocols", "chainTvls", "data"):
                if isinstance(payload.get(key), list):
                    base = payload[key]
                    break
            else:
                base = [payload]
    else:
        base = []
    return [_flatten_record(x) for x in base if isinstance(x, dict)]


def _add_pit_columns(df: pd.DataFrame, *, envelope: dict[str, Any], dataset: str) -> pd.DataFrame:
    fetched_at = pd.to_datetime(envelope.get("fetched_at"), utc=True)
    ts_candidates = ["date", "timestamp", "time", "lastUpdated", "listedAt", "defillamaId"]
    timestamps = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns, UTC]")
    for col in ts_candidates:
        if col in df.columns:
            parsed = df[col].map(_coerce_timestamp)
            timestamps = timestamps.fillna(parsed)
    if timestamps.isna().all():
        # Current snapshot datasets still need a causal availability timestamp.
        timestamps = pd.Series([fetched_at] * len(df), index=df.index, dtype="datetime64[ns, UTC]")
    df.insert(0, "timestamp", timestamps)
    df["observation_date"] = df["timestamp"].dt.date.astype("string")
    df["source_timestamp"] = df["timestamp"]
    df["fetched_at"] = fetched_at
    df["available_at"] = fetched_at
    df["effective_available_at"] = fetched_at
    df["_dataset"] = dataset
    df["_source"] = "defillama"
    df["_revision_policy"] = envelope.get("revision_policy", "snapshot_based_reconstructed_history")
    df["_availability_quality"] = envelope.get("availability_quality", "snapshot_api_not_true_vintage")
    df["_time_contract"] = envelope.get("time_contract", "[start, end)")
    return df


def write_defillama_bronze(
    raw_paths: Iterable[str | Path],
    *,
    bronze_root: str | Path = "data_bronze",
    date_token: str | None = None,
    overwrite: bool = False,
    start: str | date | None = None,
    end: str | date | None = None,
) -> DefiLlamaBronzeResult:
    started_perf = time.perf_counter()
    frames: list[pd.DataFrame] = []
    dataset: str | None = None
    envelopes: list[dict[str, Any]] = []
    for raw_path in raw_paths:
        with Path(raw_path).open("r", encoding="utf-8") as f:
            envelope = json.load(f)
        if envelope.get("source") != "defillama":
            raise DefiLlamaError(f"Raw non DefiLlama: {raw_path}")
        ds = str(envelope.get("dataset"))
        if dataset is None:
            dataset = ds
        elif dataset != ds:
            raise DefiLlamaError("write_defillama_bronze attend un seul dataset par appel.")
        records = _records_from_payload(ds, envelope.get("payload"))
        frame = pd.DataFrame(records)
        if frame.empty:
            frame = pd.DataFrame(columns=["timestamp"])
        frame = _add_pit_columns(frame, envelope=envelope, dataset=ds)
        frames.append(frame)
        envelopes.append(envelope)

    if dataset is None:
        raise DefiLlamaError("Aucun raw_path fourni.")
    df = pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()
    requested_start = start or envelopes[0].get("requested_start")
    requested_end = end or envelopes[0].get("requested_end")
    if requested_start and requested_end and not df.empty:
        s = pd.Timestamp(_parse_date(requested_start), tz="UTC")
        e = pd.Timestamp(_parse_date(requested_end), tz="UTC")
        df = df[(df["timestamp"] >= s) & (df["timestamp"] < e)].copy()
    token = date_token or _date_token(requested_start or date.today(), requested_end or date.today())
    out = Path(bronze_root) / "defillama" / dataset / token / f"defillama_{dataset}_{token}.parquet"
    manifest = out.with_suffix(".manifest.json")
    if out.exists() and manifest.exists() and not overwrite:
        existing = pd.read_parquet(out)
        return DefiLlamaBronzeResult(dataset, token, str(out), str(manifest), len(existing), len(existing.columns), None, None)
    if df.empty:
        raise DefiLlamaError(f"Bronze vide pour dataset={dataset} token={token}; vérifie start/end ou endpoint.")
    df = df.sort_values(["timestamp"]).reset_index(drop=True)
    _atomic_write_parquet(df, out)
    ts_min = df["timestamp"].min()
    ts_max = df["timestamp"].max()
    man = {
        "storage_layer": "bronze",
        "source": "defillama",
        "dataset": dataset,
        "date_token": token,
        "output_path": str(out),
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns": list(df.columns),
        "timestamp_min": None if pd.isna(ts_min) else ts_min.isoformat(),
        "timestamp_max": None if pd.isna(ts_max) else ts_max.isoformat(),
        "time_contract": "[start, end)",
        "requested_start": str(requested_start),
        "requested_end": str(requested_end),
        "pit_semantics": {
            "available_at": "raw fetched_at",
            "effective_available_at": "available_at",
            "merge_direction": "backward only when consumed by silver/features",
            "limitation": "DefiLlama free API is snapshot/reconstructed-history; not true vintaged PIT like ALFRED.",
        },
        "raw_inputs": [str(p) for p in raw_paths],
        "raw_content_sha256": [e.get("content_sha256") for e in envelopes],
        "write_state": "complete",
        "created_at": _utc_now_iso(),
    }
    _atomic_write_json(manifest, man)
    return DefiLlamaBronzeResult(dataset, token, str(out), str(manifest), int(len(df)), int(len(df.columns)), man["timestamp_min"], man["timestamp_max"])


def run_defillama_e2e(
    *,
    datasets: Iterable[str],
    start: str | date,
    end: str | date,
    raw_root: str | Path = "data_raw_defillama",
    bronze_root: str | Path = "data_bronze",
    timeout: float = 30.0,
    overwrite: bool = False,
    workers: int = 1,
    session: requests.Session | None = None,
    reuse_raw: bool = False,
    reuse_bronze: bool = False,
    skip_paid_api: bool = True,
) -> dict[str, Any]:
    started_total = time.perf_counter()
    requested = list(dict.fromkeys(str(ds) for ds in datasets))
    fetch_results = fetch_many_defillama_datasets(
        requested,
        start=start,
        end=end,
        raw_root=raw_root,
        timeout=timeout,
        overwrite=(bool(overwrite) and not bool(reuse_raw)),
        workers=workers,
        session=session,
        skip_paid_api=skip_paid_api,
    )
    bronze_results: list[dict[str, Any]] = []
    skipped = [r.to_dict() for r in fetch_results if not r.raw_path or str(r.status).startswith("skipped_requires_paid_api")]
    for r in fetch_results:
        if not r.raw_path or str(r.status).startswith("skipped_requires_paid_api"):
            continue
        bronze_results.append(write_defillama_bronze([r.raw_path], bronze_root=bronze_root, start=start, end=end, overwrite=(bool(overwrite) and not bool(reuse_bronze))).to_dict())
    total_duration = time.perf_counter() - started_total
    return {
        "status": "ok",
        "source": "defillama",
        "time_contract": "[start, end)",
        "datasets": requested,
        "active_datasets": [r.dataset for r in fetch_results if r.raw_path and not str(r.status).startswith("skipped_requires_paid_api")],
        "skipped_datasets": skipped,
        "defillama_workers": int(workers),
        "reuse": {"raw": bool(reuse_raw), "bronze": bool(reuse_bronze)},
        "fetch": [r.to_dict() for r in fetch_results],
        "bronze": bronze_results,
        "performance": {"stage": "defillama_e2e", "duration_sec": round(total_duration, 6)},
    }
