from __future__ import annotations

import hashlib
import json
import os
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from meta_data_factory.secrets import SecretError, get_secret

FRED_OBSERVATIONS_URL = "https://api.stlouisfed.org/fred/series/observations"
ALFRED_OUTPUT_TYPE_ALL_VINTAGES = "2"
ALFRED_OUTPUT_TYPE_REVISIONS_ONLY = "3"
ALFRED_OUTPUT_TYPE_INITIAL_RELEASE = "4"
DEFAULT_FRED_SERIES = [
    "FEDFUNDS",      # Effective Federal Funds Rate
    "DGS2",          # 2-Year Treasury Constant Maturity Rate
    "DGS10",         # 10-Year Treasury Constant Maturity Rate
    "T10Y2Y",        # 10-Year minus 2-Year Treasury Spread
    "CPIAUCSL",      # CPI All Urban Consumers
    "UNRATE",        # Unemployment Rate
    "DTWEXBGS",      # Broad Nominal Dollar Index
    "VIXCLS",        # CBOE Volatility Index
]

# Séries révisables / publiées avec calendrier officiel : elles doivent passer
# par ALFRED en backtest strict pour disposer des vintages historiques.
REVISION_SENSITIVE_SERIES = {"CPIAUCSL", "CPILFESL", "UNRATE", "FEDFUNDS", "PAYEMS", "INDPRO", "GDP", "GDPC1", "M2SL", "WM2NS"}

# Séries quotidiennes de marché généralement non révisées dans l'usage trading.
# Avec FRED, leur disponibilité reste une convention proxy: observation_date + lag.
FRED_DAILY_MARKET_SERIES = {"DGS2", "DGS10", "T10Y2Y", "DGS1", "DGS3MO", "DGS5", "DGS30", "DTWEXBGS", "VIXCLS", "SP500"}


class MacroFredError(Exception):
    pass


class MacroAlfredError(MacroFredError):
    pass


@dataclass(frozen=True)
class MacroFredFetchResult:
    series_id: str
    raw_path: str
    row_count: int
    status: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class MacroFredBronzeResult:
    output_path: str
    manifest_path: str
    row_count: int
    series_count: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _coerce_utc_date(values: Any) -> pd.Series:
    return pd.to_datetime(values, utc=True, errors="coerce").astype("datetime64[ns, UTC]")


def normalize_frequency(freq: str | None) -> str | None:
    if not freq:
        return None
    value = freq.lower().strip()
    allowed = {"d", "w", "bw", "m", "q", "sa", "a", "wef", "weth", "wew", "wetu", "wem", "wesu", "wesa", "bwew", "bwem"}
    if value not in allowed:
        raise MacroFredError(f"Fréquence FRED non supportée: {freq}")
    return value


def fetch_fred_series(
    series_id: str,
    *,
    start: str,
    end: str,
    raw_root: str | Path,
    api_key: str | None = None,
    realtime_start: str | None = None,
    realtime_end: str | None = None,
    frequency: str | None = None,
    units: str | None = None,
    timeout: float = 30.0,
    overwrite: bool = False,
    output_type: str | int | None = None,
    vintage_dates: str | None = None,
    source_name: str = "FRED",
) -> MacroFredFetchResult:
    try:
        api_key = get_secret("FRED_API_KEY", explicit_value=api_key, min_length=10)
    except SecretError as exc:
        raise MacroFredError(str(exc)) from exc

    sid = series_id.upper().strip()
    source_name = source_name.upper().strip()
    out_dir = Path(raw_root) / source_name / sid
    out_dir.mkdir(parents=True, exist_ok=True)
    token = f"{start}_{end}"
    suffix = f"_{source_name.lower()}_ot{output_type}" if output_type else ""
    raw_path = out_dir / f"{source_name}_{sid}_{token}{suffix}.json"
    if raw_path.exists() and not overwrite:
        payload = json.loads(raw_path.read_text(encoding="utf-8"))
        return MacroFredFetchResult(series_id=sid, raw_path=str(raw_path), row_count=len(payload.get("observations", [])), status="skipped_exists")

    params: dict[str, str] = {
        "series_id": sid,
        "api_key": api_key,
        "file_type": "json",
        "observation_start": start,
        "observation_end": end,
        "sort_order": "asc",
        "limit": "100000",
    }
    if realtime_start:
        params["realtime_start"] = realtime_start
    if realtime_end:
        params["realtime_end"] = realtime_end
    if frequency:
        params["frequency"] = normalize_frequency(frequency) or frequency
    if units:
        params["units"] = units
    if output_type is not None:
        params["output_type"] = str(output_type)
    if vintage_dates:
        params["vintage_dates"] = vintage_dates
    url = FRED_OBSERVATIONS_URL + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "meta-data-factory/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        raise MacroFredError(f"Erreur HTTP FRED/ALFRED {exc.code} pour la série {sid}; clé API non affichée") from exc
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        raise MacroFredError(f"Erreur réseau FRED/ALFRED pour la série {sid}: {reason}") from exc
    payload = json.loads(raw)
    if "error_code" in payload:
        raise MacroFredError(f"Erreur FRED {payload.get('error_code')}: {payload.get('error_message')}")
    payload["_request"] = {k: v for k, v in params.items() if k != "api_key"}
    payload["_source_name"] = source_name
    raw_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return MacroFredFetchResult(series_id=sid, raw_path=str(raw_path), row_count=len(payload.get("observations", [])), status="downloaded")


def fetch_many_fred_series(
    series_ids: Iterable[str],
    *,
    start: str,
    end: str,
    raw_root: str | Path,
    api_key: str | None = None,
    realtime_start: str | None = None,
    realtime_end: str | None = None,
    frequency: str | None = None,
    units: str | None = None,
    timeout: float = 30.0,
    overwrite: bool = False,
    output_type: str | int | None = None,
    vintage_dates: str | None = None,
    source_name: str = "FRED",
) -> list[MacroFredFetchResult]:
    results = []
    for sid in series_ids:
        results.append(fetch_fred_series(
            sid,
            start=start,
            end=end,
            raw_root=raw_root,
            api_key=api_key,
            realtime_start=realtime_start,
            realtime_end=realtime_end,
            frequency=frequency,
            units=units,
            timeout=timeout,
            overwrite=overwrite,
            output_type=output_type,
            vintage_dates=vintage_dates,
            source_name=source_name,
        ))
    return results


def raw_fred_json_to_frame(raw_path: str | Path) -> pd.DataFrame:
    path = Path(raw_path)
    payload = json.loads(path.read_text(encoding="utf-8"))
    request = payload.get("_request", {})
    series_id = str(request.get("series_id") or path.parent.name).upper()
    source_name = str(payload.get("_source_name") or "FRED").upper()
    rows = payload.get("observations", [])
    frame = pd.DataFrame(rows)
    if frame.empty:
        return pd.DataFrame(columns=["timestamp", "series_id", "value", "realtime_start", "realtime_end", "published_at", "source"])
    # FRED output_type=1 returns a tidy schema:
    #   date, realtime_start, realtime_end, value
    # ALFRED/FRED output_type=2 returns a WIDE vintage schema documented by FRED:
    #   date, <SERIES_ID>_YYYYMMDD, <SERIES_ID>_YYYYMMDD, ...
    # In sprint35 the parser silently created NaN value/realtime_start columns for
    # this wide schema. That was dangerous because the bronze file looked valid but
    # contained no usable macro values. We now explicitly melt wide vintage columns
    # into canonical PIT rows.
    import re

    vintage_cols = []
    for c in frame.columns:
        m = re.match(rf"^{re.escape(series_id)}_(\d{{8}})$", str(c), flags=re.IGNORECASE)
        if m:
            vintage_cols.append((c, m.group(1)))

    if "value" not in frame.columns and vintage_cols:
        if "date" not in frame.columns:
            raise MacroFredError(f"Raw macro wide vintage invalide pour {series_id}: colonne date manquante")
        melted_parts: list[pd.DataFrame] = []
        base_dates = frame["date"]
        for col, yyyymmdd in vintage_cols:
            part = pd.DataFrame({
                "date": base_dates,
                "value": frame[col],
                "realtime_start": pd.to_datetime(yyyymmdd, format="%Y%m%d", errors="coerce").strftime("%Y-%m-%d"),
            })
            melted_parts.append(part)
        frame = pd.concat(melted_parts, ignore_index=True, sort=False) if melted_parts else pd.DataFrame()
        frame["realtime_end"] = pd.NA

    for col in ["date", "realtime_start", "realtime_end", "value"]:
        if col not in frame.columns:
            frame[col] = pd.NA
    frame["timestamp"] = _coerce_utc_date(frame["date"])
    frame["realtime_start"] = _coerce_utc_date(frame["realtime_start"])
    frame["realtime_end"] = _coerce_utc_date(frame["realtime_end"])
    frame["value"] = pd.to_numeric(frame.get("value"), errors="coerce")
    frame["series_id"] = series_id
    frame["source"] = source_name
    # Publication / causal-availability convention:
    # - ALFRED vintages: realtime_start is the vintage/release date, therefore it is
    #   the PIT-safe base availability date. The silver layer may add an extra
    #   macro_publication_lag for intraday conservatism.
    # - Plain FRED current observations: realtime_start/realtime_end describe the
    #   API realtime window/current retrieval context, not the historical daily
    #   availability of market series such as DGS10/VIX/SP500. Using it would set
    #   published_at to the download date and make historical backtests unusable.
    #   For FRED we use the observation timestamp as the base and let the silver
    #   macro_publication_lag make it causal, e.g. timestamp + 1D by default.
    if source_name == "FRED":
        frame["published_at"] = frame["timestamp"]
        frame["realtime_start"] = frame["timestamp"]
        frame["realtime_end"] = pd.NaT
        frame["availability_policy"] = "FRED_OBSERVATION_DATE_PROXY"
        frame["availability_quality"] = "proxy_requires_lag"
        frame["revision_policy"] = "current_revised_snapshot"
    else:
        frame["published_at"] = frame["realtime_start"]
        frame["availability_policy"] = "ALFRED_VINTAGE_DATE"
        frame["availability_quality"] = "strict_vintage"
        frame["revision_policy"] = "historical_vintages"
    frame["vintage_date"] = frame["published_at"]
    frame["available_at"] = frame["published_at"]
    # ALFRED output_type=2 wide vintages include blank cells for observations that
    # were not yet known at a given vintage date. Keeping those rows is dangerous:
    # a later PIT merge can pick a non-null published_at but a null value, masking
    # the last actually-known macro observation. Only materialize usable PIT facts.
    frame = frame.loc[frame["timestamp"].notna() & frame["published_at"].notna() & frame["value"].notna()].copy()

    # Fail fast when the raw schema was recognized poorly. A bronze macro file with
    # all values or all publication dates missing is worse than an explicit error.
    if frame.empty:
        raise MacroFredError(f"Aucune observation macro exploitable dans {path}")
    if frame["value"].notna().sum() == 0:
        raise MacroFredError(f"Toutes les valeurs macro sont vides/non numériques dans {path}")
    if frame["published_at"].notna().sum() == 0:
        raise MacroFredError(f"Toutes les dates de publication/vintage sont vides dans {path}")

    frame = frame.sort_values(["series_id", "timestamp", "published_at"], kind="stable")
    frame = frame.drop_duplicates(subset=["series_id", "timestamp", "published_at"], keep="last")
    frame["revision_index"] = frame.groupby(["series_id", "timestamp"], sort=False).cumcount().astype("int64")
    frame["is_initial_release"] = (frame["revision_index"] == 0)
    frame["is_revision"] = frame["revision_index"] > 0
    keep = [
        "timestamp", "series_id", "value", "realtime_start", "realtime_end",
        "published_at", "available_at", "vintage_date", "source",
        "availability_policy", "availability_quality", "revision_policy",
        "revision_index", "is_initial_release", "is_revision",
    ]
    return frame.loc[:, keep].reset_index(drop=True)



def _sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp.parquet", dir=str(path.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        df.to_parquet(tmp_path, index=False)
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        raise


def write_fred_bronze(
    raw_paths: Iterable[str | Path],
    *,
    bronze_root: str | Path,
    date_token: str,
    overwrite: bool = False,
    dataset_name: str = "macroFRED",
) -> MacroFredBronzeResult:
    raw_paths = [Path(p) for p in raw_paths]
    raw_hashes = {str(p): _sha256_file(p) for p in raw_paths}
    frames = [raw_fred_json_to_frame(p) for p in raw_paths]
    frames = [f for f in frames if not f.empty]
    if not frames:
        raise MacroFredError("Aucune observation FRED exploitable dans les fichiers raw fournis")
    df = pd.concat(frames, ignore_index=True, sort=False)
    df = df.sort_values(["series_id", "timestamp", "published_at"], kind="stable")
    df = df.drop_duplicates(subset=["series_id", "timestamp", "published_at"], keep="last")

    year, month = _extract_year_month(date_token)
    dataset_name = dataset_name.strip()
    out_dir = Path(bronze_root) / dataset_name / "GLOBAL" / "na" / year / month
    out_dir.mkdir(parents=True, exist_ok=True)
    output_path = out_dir / f"{dataset_name}_GLOBAL_{date_token}.parquet"
    manifest_path = output_path.with_suffix(".manifest.json")
    if output_path.exists() and not overwrite:
        raise MacroFredError(f"Bronze macro existe déjà: {output_path}")
    if manifest_path.exists() and not overwrite:
        raise MacroFredError(f"Manifest bronze macro existe déjà: {manifest_path}")
    vintages_per_series = (
        df.groupby("series_id")["published_at"].nunique(dropna=True).astype(int).to_dict()
        if len(df) else {}
    )
    output_types = []
    sanitized_requests = []
    for p in raw_paths:
        try:
            payload = json.loads(Path(p).read_text(encoding="utf-8"))
            req = dict(payload.get("_request", {}))
            req.pop("api_key", None)
            if "output_type" in req:
                output_types.append(str(req.get("output_type")))
            sanitized_requests.append({"raw_path": str(p), "request": req})
        except Exception:
            sanitized_requests.append({"raw_path": str(p), "request": None})

    manifest = {
        "storage_layer": "bronze",
        "dataset": dataset_name,
        "symbol": "GLOBAL",
        "interval": None,
        "date_token": date_token,
        "output_path": str(output_path),
        "row_count": int(len(df)),
        "series_count": int(df["series_id"].nunique()),
        "series_ids": sorted(df["series_id"].dropna().unique().tolist()),
        "timestamp_min": df["timestamp"].min().isoformat() if len(df) else None,
        "timestamp_max": df["timestamp"].max().isoformat() if len(df) else None,
        "published_at_min": df["published_at"].min().isoformat() if len(df) else None,
        "published_at_max": df["published_at"].max().isoformat() if len(df) else None,
        "raw_input_count": len(raw_paths),
        "raw_sha256": raw_hashes,
        "vintage_count_by_series": {str(k): int(v) for k, v in vintages_per_series.items()},
        "alfred_output_types": sorted(set(output_types)),
        "sanitized_requests": sanitized_requests,
        "config_fingerprint": hashlib.sha256(json.dumps({"dataset": dataset_name, "date_token": date_token, "series_ids": sorted(df["series_id"].dropna().unique().tolist()), "raw_sha256": raw_hashes}, sort_keys=True).encode("utf-8")).hexdigest(),
        "pit_semantics": {
            "timestamp": "observation period date",
            "published_at": "base publication/vintage date. macroALFRED=realtime_start/vintage date; macroFRED=observation timestamp proxy.",
            "available_at": "base availability timestamp before optional silver macro_publication_lag",
            "availability_policy": "ALFRED_VINTAGE_DATE is strict; FRED_OBSERVATION_DATE_PROXY must be treated as approximate and lagged",
            "revision_index": "0=initial release for this observation; >0=revision/new vintage",
            "merge_direction": "backward only",
        },
        "columns": list(df.columns),
        "dtypes": {c: str(t) for c, t in df.dtypes.items()},
        "write_state": "complete",
        "atomic_write": True,
    }
    _atomic_write_parquet(df, output_path)
    _atomic_write_text(manifest_path, json.dumps(manifest, ensure_ascii=False, indent=2))
    return MacroFredBronzeResult(str(output_path), str(manifest_path), int(len(df)), int(df["series_id"].nunique()))



def fetch_many_alfred_series(
    series_ids: Iterable[str],
    *,
    start: str,
    end: str,
    raw_root: str | Path,
    api_key: str | None = None,
    realtime_start: str | None = None,
    realtime_end: str | None = None,
    frequency: str | None = None,
    units: str | None = None,
    timeout: float = 30.0,
    overwrite: bool = False,
    output_type: str | int = ALFRED_OUTPUT_TYPE_ALL_VINTAGES,
    vintage_dates: str | None = None,
) -> list[MacroFredFetchResult]:
    """Fetch ALFRED vintages via the official FRED observations endpoint.

    output_type=2 keeps all observations by vintage date. This is the safest
    default for PIT backtests because each row keeps the vintage date in
    realtime_start/realtime_end instead of silently collapsing to today's value.
    """
    ot = str(output_type)
    if ot not in {"2", "3", "4"}:
        raise MacroAlfredError(f"output_type ALFRED invalide: {output_type}. Utilise 2, 3 ou 4.")
    return fetch_many_fred_series(
        series_ids,
        start=start,
        end=end,
        raw_root=raw_root,
        api_key=api_key,
        realtime_start=realtime_start,
        realtime_end=realtime_end,
        frequency=frequency,
        units=units,
        timeout=timeout,
        overwrite=overwrite,
        output_type=ot,
        vintage_dates=vintage_dates,
        source_name="ALFRED",
    )


def write_alfred_bronze(
    raw_paths: Iterable[str | Path],
    *,
    bronze_root: str | Path,
    date_token: str,
    overwrite: bool = False,
) -> MacroFredBronzeResult:
    return write_fred_bronze(raw_paths, bronze_root=bronze_root, date_token=date_token, overwrite=overwrite, dataset_name="macroALFRED")

def _extract_year_month(date_token: str) -> tuple[str, str]:
    parts = date_token.split("-")
    if len(parts) < 2:
        raise MacroFredError(f"date_token invalide: {date_token}")
    return parts[0], parts[1]
