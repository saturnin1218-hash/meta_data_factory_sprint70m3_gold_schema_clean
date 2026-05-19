from __future__ import annotations

import calendar
import datetime as dt
import io
import json
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from html import unescape
from urllib.parse import parse_qs, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional

import pandas as pd
import requests

from meta_data_factory.sources.binance.fetcher import sha256_file, utc_now_iso

S3_LIST_URL = "https://data.binance.vision"
CM_BASE_PREFIX = "data/futures/cm"
SNAPSHOT_DATASETS = {"liquidationSnapshot", "PERPliquidationSnapshot"}
SNAPSHOT_FILENAME_ALIASES = {
    "liquidationSnapshot": "liquidationSnapshot",
    "PERPliquidationSnapshot": "liquidationSnapshot",
}
SNAPSHOT_FOLDER_ALIASES = {
    "liquidationSnapshot": "liquidationSnapshot",
    "PERPliquidationSnapshot": "liquidationSnapshot",
}
_XML_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}

_HEADER_ALIASES = {
    "symbol": "symbol",
    "s": "symbol",
    "pair": "pair",
    "ps": "pair",
    "side": "side",
    "S": "side",
    "order_type": "order_type",
    "o": "order_type",
    "time_in_force": "time_in_force",
    "f": "time_in_force",
    "orig_qty": "orig_qty",
    "quantity": "orig_qty",
    "original_quantity": "orig_qty",
    "q": "orig_qty",
    "price": "price",
    "p": "price",
    "avg_price": "avg_price",
    "average_price": "avg_price",
    "ap": "avg_price",
    "order_status": "order_status",
    "X": "order_status",
    "last_fill_qty": "last_fill_qty",
    "last_fill_quantity": "last_fill_qty",
    "l": "last_fill_qty",
    "filled_qty": "filled_qty",
    "accumulated_fill_quantity": "filled_qty",
    "z": "filled_qty",
    "trade_time": "trade_time",
    "T": "trade_time",
    "event_time": "event_time",
    "E": "event_time",
    "time": "event_time",
    "timestamp": "event_time",
}
SNAPSHOT_BAR_SCHEMA_VERSION = "v2"
SNAPSHOT_BAR_DEDUP_KEY_VERSION = "timestamp_side_event_price_effective_qty_contract_v1"
SNAPSHOT_BAR_COLUMNS = [
    "timestamp",
    "liq_event_count_total",
    "liq_event_count_perp",
    "liq_event_count_delivery",
    "liq_notional_total",
    "liq_notional_perp",
    "liq_notional_delivery",
    "liq_buy_count",
    "liq_sell_count",
    "liq_distinct_contracts",
    "liq_perp_notional_ratio",
    "liq_perp_event_ratio",
    "liq_snapshot_loaded",
    "liq_bar_has_events",
    "liq_zero_activity_flag",
    "liq_raw_event_count_before_dedup",
    "liq_raw_event_count_after_dedup",
    "liq_duplicate_rows_removed",
    "liq_dedup_ratio",
    "liq_quality_flag",
    "liq_snapshot_available",
    "liq_bar_open_time",
    "liq_bar_close_time",
    "liq_published_at",
]


def _normalize_pandas_bar_size(bar_size: str) -> str:
    """Normalize CLI/Binance interval tokens to pandas resample aliases.

    Binance-style intervals use ``m`` for minutes (e.g. ``15m``), but recent
    pandas versions interpret lowercase ``m`` as month-end during resample.
    Without this conversion, a 15m liquidation snapshot can collapse into a
    single monthly bar at month end (e.g. 2024-10-31).
    """
    token = str(bar_size or "").strip()
    m = re.fullmatch(r"(\d+)m", token, flags=re.IGNORECASE)
    if m:
        return f"{m.group(1)}min"
    # keep common pandas-safe aliases as-is; normalize uppercase minutes too
    return token


def _infer_snapshot_contract_symbol_from_path(path: Path, dataset: str) -> str:
    """Extract the CM contract symbol from Binance snapshot ZIP names robustly.

    Examples:
      ETHUSD_PERP_liquidationSnapshot_2024-10-01.zip -> ETHUSD_PERP
      ETHUSD_PERP-liquidationSnapshot-2024-10-01.zip -> ETHUSD_PERP
    """
    stem = path.stem.upper()
    token = _snapshot_filename_token(dataset).upper()
    for sep in ("_", "-"):
        marker = f"{sep}{token}"
        if marker in stem:
            return stem.split(marker, 1)[0]
    # Fallback: prefer canonical PERP/YYMMDD suffix if present in the stem.
    m = re.search(r"([A-Z0-9]+_(?:PERP|\d{6}))", stem)
    if m:
        return m.group(1)
    return stem.rsplit('_', 1)[0]



class MultiContractSnapshotError(Exception):
    pass


def _snapshot_filename_token(dataset: str) -> str:
    return SNAPSHOT_FILENAME_ALIASES.get(dataset, dataset)


def _snapshot_folder_token(dataset: str) -> str:
    return SNAPSHOT_FOLDER_ALIASES.get(dataset, dataset)


@dataclass(frozen=True)
class SnapshotContract:
    dataset: str
    granularity: str
    symbol: str
    asset_root: str
    is_perp: bool
    expiry_date: Optional[str]
    prefix: str


@dataclass(frozen=True)
class SnapshotDownloadItem:
    contract: SnapshotContract
    date_token: str

    @property
    def key(self) -> str:
        dataset_token = _snapshot_filename_token(self.contract.dataset)
        filename = f"{self.contract.symbol}-{dataset_token}-{self.date_token}.zip"
        return f"{self.contract.prefix}{filename}"

    @property
    def checksum_key(self) -> str:
        return f"{self.key}.CHECKSUM"

    @property
    def url(self) -> str:
        return f"{S3_LIST_URL}/{self.key}"


@dataclass(frozen=True)
class SnapshotDownloadResult:
    status: str
    symbol: str
    date_token: str
    path: Optional[str]
    url: str
    error: Optional[str] = None
    size_bytes: Optional[int] = None
    sha256: Optional[str] = None


@dataclass(frozen=True)
class MultiContractExecution:
    asset_root: str
    dataset: str
    granularity: str
    start: str
    end: str
    contract_count: int
    selected_contract_count: int
    downloaded_count: int
    skipped_count: int
    missing_remote_count: int
    failed_count: int
    raw_event_count: int
    aggregated_row_count: int
    contracts_path: str
    downloads_manifest_path: str
    events_output_path: Optional[str]
    aggregated_output_path: Optional[str]
    summary_path: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _normalize_s3_prefix(prefix: str) -> str:
    prefix = prefix.strip().lstrip('/')
    if prefix and not prefix.endswith('/'):
        prefix += '/'
    return prefix


def _extract_html_listing(prefix: str, html: str) -> tuple[list[str], list[str]]:
    prefix = _normalize_s3_prefix(prefix)
    hrefs = [unescape(m.group(1)) for m in re.finditer(r'href=["\']([^"\']+)["\']', html, flags=re.IGNORECASE)]
    common_prefixes: list[str] = []
    contents: list[str] = []
    seen_prefixes: set[str] = set()
    seen_contents: set[str] = set()
    for href in hrefs:
        parsed = urlparse(href)
        candidate: str | None = None
        if parsed.query:
            qs = parse_qs(parsed.query)
            vals = qs.get('prefix') or qs.get('Prefix')
            if vals:
                candidate = vals[0]
        elif href.startswith(prefix):
            candidate = href
        elif href.startswith('/') and href.lstrip('/').startswith(prefix):
            candidate = href.lstrip('/')
        elif not parsed.scheme and not href.startswith('?') and not href.startswith('#') and href not in {'../', './', '/'}:
            # Binance HTML listings often expose child links as relative hrefs like
            # `ETHUSD_PERP/` or `ETHUSD_240628/` at the current prefix level.
            candidate = f"{prefix}{href.lstrip('/')}"
        if not candidate:
            continue
        candidate = _normalize_s3_prefix(candidate) if candidate.endswith('/') else candidate.lstrip('/')
        if candidate == prefix:
            continue
        if not candidate.startswith(prefix):
            continue
        suffix = candidate[len(prefix):]
        if not suffix:
            continue
        if candidate.endswith('/'):
            first = suffix.split('/', 1)[0]
            child = f"{prefix}{first}/"
            if child != prefix and child not in seen_prefixes:
                seen_prefixes.add(child)
                common_prefixes.append(child)
        else:
            if candidate not in seen_contents:
                seen_contents.add(candidate)
                contents.append(candidate)
    return common_prefixes, contents


def _list_s3_prefix(prefix: str, *, session: Optional[requests.Session] = None, timeout: float = 30.0, max_keys: int = 1000) -> tuple[list[str], list[str]]:
    session = session or requests.Session()
    prefix = _normalize_s3_prefix(prefix)
    common_prefixes: list[str] = []
    contents: list[str] = []
    marker: Optional[str] = None
    while True:
        params = {"delimiter": "/", "prefix": prefix, "max-keys": str(max_keys)}
        if marker:
            params["marker"] = marker
        resp = session.get(S3_LIST_URL, params=params, timeout=timeout)
        resp.raise_for_status()
        try:
            root = ET.fromstring(resp.text)
            batch_prefixes = [e.text or "" for e in root.findall("s3:CommonPrefixes/s3:Prefix", _XML_NS)]
            batch_contents = [e.text or "" for e in root.findall("s3:Contents/s3:Key", _XML_NS)]
            common_prefixes.extend(batch_prefixes)
            contents.extend(batch_contents)
            is_truncated = (root.findtext("s3:IsTruncated", default="false", namespaces=_XML_NS) or "false").lower() == "true"
            if not is_truncated:
                break
            next_marker = root.findtext("s3:NextMarker", default="", namespaces=_XML_NS) or ""
            if not next_marker and batch_contents:
                next_marker = batch_contents[-1]
            if not next_marker:
                break
            marker = next_marker
        except ET.ParseError:
            html_prefixes, html_contents = _extract_html_listing(prefix, resp.text)
            common_prefixes.extend(html_prefixes)
            contents.extend(html_contents)
            break
    # dedupe while preserving order
    common_prefixes = list(dict.fromkeys([p for p in common_prefixes if p]))
    contents = list(dict.fromkeys([c for c in contents if c]))
    return common_prefixes, contents


def discover_cm_snapshot_contracts(
    *,
    asset_root: str,
    dataset: str,
    granularity: str = "daily",
    session: Optional[requests.Session] = None,
    timeout: float = 30.0,
    explicit_contracts: Optional[list[str]] = None,
) -> list[SnapshotContract]:
    if dataset not in SNAPSHOT_DATASETS:
        raise MultiContractSnapshotError(f"Dataset snapshot non supporté: {dataset}")
    if granularity not in {"daily", "monthly"}:
        raise MultiContractSnapshotError(f"Granularité non supportée: {granularity}")
    asset_root = asset_root.upper().strip()
    dataset_folder = _snapshot_folder_token(dataset)
    prefix = f"{CM_BASE_PREFIX}/{granularity}/{dataset_folder}/"
    if explicit_contracts:
        prefixes = [f"{prefix}{c.strip().upper()}/" for c in explicit_contracts if c and c.strip()]
    else:
        prefixes, _ = _list_s3_prefix(prefix, session=session, timeout=timeout)

    contracts: list[SnapshotContract] = []
    pat = re.compile(rf"^{re.escape(asset_root)}_(PERP|\d{{6}})$")
    for child in prefixes:
        symbol = child.rstrip('/').split('/')[-1].upper()
        m = pat.match(symbol)
        if not m:
            continue
        suffix = m.group(1)
        expiry_date = None if suffix == "PERP" else dt.datetime.strptime(suffix, "%y%m%d").date().isoformat()
        contracts.append(SnapshotContract(dataset=dataset, granularity=granularity, symbol=symbol, asset_root=asset_root, is_perp=suffix == "PERP", expiry_date=expiry_date, prefix=child))

    # Binance Vision listings for CM snapshot folders can occasionally omit child prefixes
    # from the S3 directory listing even though well-known perpetual contracts exist.
    # For the PERP-only dataset, fall back to the canonical <ASSET_ROOT>_PERP contract so
    # the downloader can still attempt direct object retrieval.
    if dataset == "PERPliquidationSnapshot" and not any(c.is_perp for c in contracts):
        perp_symbol = f"{asset_root}_PERP"
        contracts.append(
            SnapshotContract(
                dataset=dataset,
                granularity=granularity,
                symbol=perp_symbol,
                asset_root=asset_root,
                is_perp=True,
                expiry_date=None,
                prefix=f"{prefix}{perp_symbol}/",
            )
        )

    contracts.sort(key=lambda x: (not x.is_perp, x.expiry_date or "9999-12-31", x.symbol))
    return contracts


def _iter_daily_tokens(start: dt.date, end: dt.date) -> list[str]:
    out=[]
    cur=start
    while cur<=end:
        out.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return out


def _iter_monthly_tokens(start: dt.date, end: dt.date) -> list[str]:
    out=[]
    cur=dt.date(start.year,start.month,1)
    while cur<=end:
        out.append(f"{cur.year:04d}-{cur.month:02d}")
        if cur.month==12:
            cur=dt.date(cur.year+1,1,1)
        else:
            cur=dt.date(cur.year,cur.month+1,1)
    return out


def _parse_date(value: str) -> dt.date:
    return dt.datetime.strptime(value, "%Y-%m-%d").date()


def build_snapshot_items(contracts: list[SnapshotContract], *, start: str, end: str) -> list[SnapshotDownloadItem]:
    start_d = _parse_date(start)
    end_d = _parse_date(end)
    if end_d < start_d:
        raise MultiContractSnapshotError("end < start")
    if not contracts:
        return []
    granularity = contracts[0].granularity
    tokens = _iter_daily_tokens(start_d, end_d) if granularity == "daily" else _iter_monthly_tokens(start_d, end_d)
    return [SnapshotDownloadItem(contract=c, date_token=t) for c in contracts for t in tokens]


def _zip_has_single_csv(path: Path) -> tuple[bool, list[str]]:
    try:
        with zipfile.ZipFile(path, 'r') as zf:
            csv_members = [n for n in zf.namelist() if n.lower().endswith('.csv') and not n.endswith('/')]
            return len(csv_members) == 1, csv_members
    except Exception:
        return False, []


def download_snapshot_items(
    items: list[SnapshotDownloadItem],
    *,
    raw_root: str | Path,
    overwrite: bool = False,
    timeout: float = 30.0,
    max_retries: int = 3,
    retry_backoff_sec: float = 2.0,
    workers: int = 4,
) -> list[SnapshotDownloadResult]:
    raw_root = Path(raw_root)
    raw_root.mkdir(parents=True, exist_ok=True)

    def _target_path(item: SnapshotDownloadItem) -> Path:
        dataset_folder = _snapshot_folder_token(item.contract.dataset)
        return raw_root / 'binance' / 'futures' / 'cm' / dataset_folder / item.contract.symbol / item.contract.granularity / f"{item.contract.symbol}_{_snapshot_filename_token(item.contract.dataset)}_{item.date_token}.zip"

    def _one(item: SnapshotDownloadItem) -> SnapshotDownloadResult:
        path = _target_path(item)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and not overwrite:
            ok, _ = _zip_has_single_csv(path)
            if ok:
                return SnapshotDownloadResult(status='skipped_exists', symbol=item.contract.symbol, date_token=item.date_token, path=str(path), url=item.url, size_bytes=path.stat().st_size, sha256=sha256_file(path))
        attempt = 0
        last_error = None
        session = requests.Session()
        while attempt < max_retries:
            attempt += 1
            tmp_path = path.with_suffix('.tmp')
            try:
                resp = session.get(item.url, timeout=timeout, stream=True)
                if resp.status_code == 404:
                    return SnapshotDownloadResult(status='missing_remote', symbol=item.contract.symbol, date_token=item.date_token, path=None, url=item.url)
                resp.raise_for_status()
                with tmp_path.open('wb') as fh:
                    for chunk in resp.iter_content(chunk_size=1024*1024):
                        if chunk:
                            fh.write(chunk)
                ok, members = _zip_has_single_csv(tmp_path)
                if not ok:
                    raise MultiContractSnapshotError(f'ZIP invalide ou ambigu: members={members}')
                tmp_path.replace(path)
                return SnapshotDownloadResult(status='downloaded', symbol=item.contract.symbol, date_token=item.date_token, path=str(path), url=item.url, size_bytes=path.stat().st_size, sha256=sha256_file(path))
            except Exception as exc:
                last_error = str(exc)
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                except Exception:
                    pass
                if attempt < max_retries:
                    time.sleep(retry_backoff_sec * attempt)
        return SnapshotDownloadResult(status='failed', symbol=item.contract.symbol, date_token=item.date_token, path=None, url=item.url, error=last_error)

    if not items:
        return []
    max_workers = max(1, min(int(workers), len(items), 8))
    if max_workers == 1:
        return [_one(item) for item in items]
    out: list[Optional[SnapshotDownloadResult]] = [None] * len(items)
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix='cm_snapshot') as ex:
        futs = {ex.submit(_one, item): i for i, item in enumerate(items)}
        for fut in as_completed(futs):
            out[futs[fut]] = fut.result()
    return [x for x in out if x is not None]


def _read_single_csv_from_zip(zip_path: Path) -> pd.DataFrame:
    with zipfile.ZipFile(zip_path, 'r') as zf:
        csv_members = [n for n in zf.namelist() if n.lower().endswith('.csv') and not n.endswith('/')]
        if len(csv_members) != 1:
            raise MultiContractSnapshotError(f"ZIP ambigu: {zip_path} -> {csv_members}")
        with zf.open(csv_members[0], 'r') as fh:
            content = fh.read()
    preview = content[:4096].decode('utf-8', errors='ignore')
    headered = any(token in preview.lower() for token in ('symbol', 'side', 'trade_time', 'event_time', 'orig_qty'))
    buffer = io.BytesIO(content)
    if headered:
        df = pd.read_csv(buffer)
    else:
        df = pd.read_csv(buffer, header=None)
        expected = ['symbol', 'side', 'order_type', 'time_in_force', 'orig_qty', 'price', 'avg_price', 'order_status', 'last_fill_qty', 'filled_qty', 'trade_time']
        df.columns = expected[:len(df.columns)]
    return df


def _normalize_snapshot_columns(df: pd.DataFrame) -> pd.DataFrame:
    renamed = {}
    for col in df.columns:
        key = str(col).strip()
        renamed[col] = _HEADER_ALIASES.get(key, _HEADER_ALIASES.get(key.lower(), key))
    out = df.rename(columns=renamed).copy()
    for col in ['orig_qty', 'price', 'avg_price', 'last_fill_qty', 'filled_qty']:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors='coerce')
    ts_col = None
    for candidate in ['trade_time', 'event_time']:
        if candidate in out.columns:
            ts_col = candidate
            break
    if ts_col is None:
        raise MultiContractSnapshotError('Aucune colonne timestamp trouvée dans le snapshot')
    out['timestamp'] = pd.to_datetime(out[ts_col], utc=True, errors='coerce', unit='ms')
    if out['timestamp'].isna().all():
        out['timestamp'] = pd.to_datetime(out[ts_col], utc=True, errors='coerce')
    out = out.loc[out['timestamp'].notna()].copy()
    if 'symbol' not in out.columns:
        out['symbol'] = pd.NA
    if 'side' not in out.columns:
        out['side'] = pd.NA
    if 'pair' not in out.columns:
        out['pair'] = pd.NA
    return out


def parse_downloaded_snapshot_files(results: list[SnapshotDownloadResult], *, dataset: str, asset_root: str) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for result in results:
        if result.status not in {'downloaded', 'skipped_exists'} or not result.path:
            continue
        path = Path(result.path)
        df = _normalize_snapshot_columns(_read_single_csv_from_zip(path))
        contract_symbol = _infer_snapshot_contract_symbol_from_path(path, dataset)
        is_perp = contract_symbol.endswith('_PERP')
        expiry_date = None
        m = re.search(r'_(\d{6})$', contract_symbol)
        if m:
            expiry_date = dt.datetime.strptime(m.group(1), '%y%m%d').date().isoformat()
        df['_dataset'] = dataset
        df['_asset_root'] = asset_root
        df['_contract_symbol'] = contract_symbol
        df['_contract_is_perp'] = is_perp
        df['_contract_expiry_date'] = expiry_date

        avg_price = pd.to_numeric(df['avg_price'], errors='coerce') if 'avg_price' in df.columns else pd.Series(index=df.index, dtype='float64')
        price = pd.to_numeric(df['price'], errors='coerce') if 'price' in df.columns else pd.Series(index=df.index, dtype='float64')
        last_fill_qty = pd.to_numeric(df['last_fill_qty'], errors='coerce') if 'last_fill_qty' in df.columns else pd.Series(index=df.index, dtype='float64')
        filled_qty = pd.to_numeric(df['filled_qty'], errors='coerce') if 'filled_qty' in df.columns else pd.Series(index=df.index, dtype='float64')
        orig_qty = pd.to_numeric(df['orig_qty'], errors='coerce') if 'orig_qty' in df.columns else pd.Series(index=df.index, dtype='float64')
        df['event_price'] = avg_price.fillna(price).fillna(0.0)
        df['effective_qty'] = last_fill_qty.fillna(filled_qty).fillna(orig_qty).fillna(0.0)
        df['event_notional'] = (pd.to_numeric(df['event_price'], errors='coerce').fillna(0.0) * pd.to_numeric(df['effective_qty'], errors='coerce').fillna(0.0)).fillna(0.0)
        frames.append(df)
    if not frames:
        return pd.DataFrame(columns=['timestamp', 'symbol', 'side', '_contract_symbol', '_contract_is_perp', '_contract_expiry_date', 'event_price', 'effective_qty', 'event_notional'])
    out = pd.concat(frames, ignore_index=True)
    out = out.sort_values(['timestamp', '_contract_symbol'], kind='stable').reset_index(drop=True)
    return out


def deduplicate_snapshot_events(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, Any]]:
    if df.empty:
        stats = {
            'raw_event_count_before_dedup': 0,
            'raw_event_count_after_dedup': 0,
            'duplicate_rows_removed': 0,
            'dedup_ratio': 0.0,
            'dedup_key_version': SNAPSHOT_BAR_DEDUP_KEY_VERSION,
        }
        return df.copy(), stats
    work = df.copy()
    before = int(len(work))
    dedup_key = [c for c in ['timestamp', 'side', 'event_price', 'effective_qty', '_contract_symbol'] if c in work.columns]
    work = work.sort_values(dedup_key, kind='stable')
    work = work.drop_duplicates(subset=dedup_key, keep='first').reset_index(drop=True)
    after = int(len(work))
    removed = before - after
    ratio = float(removed / max(before, 1))
    stats = {
        'raw_event_count_before_dedup': before,
        'raw_event_count_after_dedup': after,
        'duplicate_rows_removed': removed,
        'dedup_ratio': ratio,
        'dedup_key_version': SNAPSHOT_BAR_DEDUP_KEY_VERSION,
    }
    return work, stats


def aggregate_multicontract_snapshot(df: pd.DataFrame, *, bar_size: str = '1h') -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=SNAPSHOT_BAR_COLUMNS)
    data = df.copy()
    data['side_upper'] = data.get('side', pd.Series(index=data.index, dtype='string')).astype('string').str.upper()
    data['liq_event_count_total'] = 1
    data['liq_event_count_perp'] = data['_contract_is_perp'].astype('int64')
    data['liq_event_count_delivery'] = (~data['_contract_is_perp']).astype('int64')
    data['liq_notional_total'] = pd.to_numeric(data.get('event_notional'), errors='coerce').fillna(0.0)
    data['liq_notional_perp'] = data['liq_notional_total'].where(data['_contract_is_perp'], 0.0)
    data['liq_notional_delivery'] = data['liq_notional_total'].where(~data['_contract_is_perp'], 0.0)
    data['liq_buy_count'] = (data['side_upper'] == 'BUY').astype('int64')
    data['liq_sell_count'] = (data['side_upper'] == 'SELL').astype('int64')
    data = data.set_index('timestamp')
    pandas_bar_size = _normalize_pandas_bar_size(bar_size)
    agg = data.resample(pandas_bar_size).agg({
        'liq_event_count_total': 'sum',
        'liq_event_count_perp': 'sum',
        'liq_event_count_delivery': 'sum',
        'liq_notional_total': 'sum',
        'liq_notional_perp': 'sum',
        'liq_notional_delivery': 'sum',
        'liq_buy_count': 'sum',
        'liq_sell_count': 'sum',
        '_contract_symbol': pd.Series.nunique,
    }).rename(columns={'_contract_symbol': 'liq_distinct_contracts'})
    agg['liq_perp_notional_ratio'] = agg['liq_notional_perp'] / agg['liq_notional_total'].where(agg['liq_notional_total'] != 0)
    agg['liq_perp_event_ratio'] = agg['liq_event_count_perp'] / agg['liq_event_count_total'].where(agg['liq_event_count_total'] != 0)
    agg['liq_snapshot_loaded'] = 1
    agg['liq_bar_has_events'] = (agg['liq_event_count_total'] > 0).astype('int64')
    agg['liq_zero_activity_flag'] = (agg['liq_event_count_total'] == 0).astype('int64')
    agg['liq_raw_event_count_before_dedup'] = agg['liq_event_count_total'].astype('int64')
    agg['liq_raw_event_count_after_dedup'] = agg['liq_event_count_total'].astype('int64')
    agg['liq_duplicate_rows_removed'] = 0
    agg['liq_dedup_ratio'] = 0.0
    agg['liq_quality_flag'] = 'ok'
    agg.loc[agg['liq_zero_activity_flag'] == 1, 'liq_quality_flag'] = 'empty'
    agg['liq_snapshot_available'] = agg['liq_snapshot_loaded']
    agg = agg.reset_index()
    # Timestamp convention for aggregated snapshot bars:
    # - timestamp / liq_bar_open_time = bar open.
    # - liq_bar_close_time = first instant at which the completed bar is knowable.
    # - liq_published_at = causal availability time used by Silver PIT joins.
    # This prevents events inside [bar_open, bar_close) from being exposed at bar_open.
    bar_delta = pd.Timedelta(pandas_bar_size)
    agg['liq_bar_open_time'] = pd.to_datetime(agg['timestamp'], utc=True, errors='coerce')
    agg['liq_bar_close_time'] = agg['liq_bar_open_time'] + bar_delta
    agg['liq_published_at'] = agg['liq_bar_close_time']
    return agg




def _coverage_summary(results: list[SnapshotDownloadResult], contracts: list[SnapshotContract]) -> dict[str, Any]:
    by_symbol: dict[str, dict[str, Any]] = {}
    for c in contracts:
        by_symbol[c.symbol] = {
            "symbol": c.symbol,
            "is_perp": c.is_perp,
            "expiry_date": c.expiry_date,
            "attempted": 0,
            "downloaded": 0,
            "skipped_exists": 0,
            "missing_remote": 0,
            "failed": 0,
            "coverage_ratio": 0.0,
        }
    for r in results:
        bucket = by_symbol.setdefault(r.symbol, {
            "symbol": r.symbol,
            "is_perp": r.symbol.endswith('_PERP'),
            "expiry_date": None,
            "attempted": 0,
            "downloaded": 0,
            "skipped_exists": 0,
            "missing_remote": 0,
            "failed": 0,
            "coverage_ratio": 0.0,
        })
        bucket["attempted"] += 1
        if r.status in bucket:
            bucket[r.status] += 1
    for bucket in by_symbol.values():
        attempted = bucket["attempted"]
        available = bucket["downloaded"] + bucket["skipped_exists"]
        bucket["coverage_ratio"] = round((available / attempted), 6) if attempted else 0.0
    return {
        "overall_attempted": len(results),
        "overall_available": sum(1 for r in results if r.status in {"downloaded", "skipped_exists"}),
        "overall_missing_remote": sum(1 for r in results if r.status == "missing_remote"),
        "overall_failed": sum(1 for r in results if r.status == "failed"),
        "by_contract": list(by_symbol.values()),
        "sample_missing_remote_urls": [r.url for r in results if r.status == "missing_remote"][:10],
    }



def _split_by_month_token(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    if df.empty:
        return {}
    work = df.copy()
    work["timestamp"] = pd.to_datetime(work["timestamp"], utc=True, errors="coerce")
    work = work.loc[work["timestamp"].notna()].copy()
    if work.empty:
        return {}
    work["date_token"] = work["timestamp"].dt.strftime("%Y-%m")
    out: dict[str, pd.DataFrame] = {}
    for token, part in work.groupby("date_token", sort=True):
        out[str(token)] = part.drop(columns=["date_token"], errors="ignore").reset_index(drop=True)
    return out


def _snapshot_bronze_dataset_name(dataset: str) -> str:
    return f"{dataset}Bars"


def _build_snapshot_bars_manifest(part: pd.DataFrame, *, dataset: str, asset_root: str, bar_size: str, output_path: Path, date_token: str, dedup_stats: dict[str, Any] | None = None) -> dict[str, Any]:
    dedup_stats = dedup_stats or {}
    row_count = int(len(part))
    empty_bar_count = int((pd.to_numeric(part.get('liq_zero_activity_flag', 0), errors='coerce').fillna(0) > 0).sum()) if row_count else 0
    return {
        'storage_layer': 'bronze',
        'dataset': _snapshot_bronze_dataset_name(dataset),
        'schema_version': SNAPSHOT_BAR_SCHEMA_VERSION,
        'aggregation_version': SNAPSHOT_BAR_SCHEMA_VERSION,
        'asset_root': asset_root,
        'interval': str(bar_size),
        'date_token': date_token,
        'output_path': str(output_path),
        'row_count': row_count,
        'column_count': int(len(part.columns)),
        'columns': list(part.columns),
        'timestamp_min': part['timestamp'].min().isoformat() if row_count else None,
        'timestamp_max': part['timestamp'].max().isoformat() if row_count else None,
        'empty_bar_count': empty_bar_count,
        'non_empty_bar_count': row_count - empty_bar_count,
        'raw_event_count_before_dedup_total': int(dedup_stats.get('raw_event_count_before_dedup', pd.to_numeric(part.get('liq_raw_event_count_before_dedup', 0), errors='coerce').fillna(0).sum())),
        'raw_event_count_after_dedup_total': int(dedup_stats.get('raw_event_count_after_dedup', pd.to_numeric(part.get('liq_raw_event_count_after_dedup', 0), errors='coerce').fillna(0).sum())),
        'duplicate_rows_removed_total': int(dedup_stats.get('duplicate_rows_removed', pd.to_numeric(part.get('liq_duplicate_rows_removed', 0), errors='coerce').fillna(0).sum())),
        'dedup_ratio_global': float(dedup_stats.get('dedup_ratio', 0.0)),
        'dedup_key_version': dedup_stats.get('dedup_key_version', SNAPSHOT_BAR_DEDUP_KEY_VERSION),
    }


def _materialize_snapshot_bars_to_bronze(df: pd.DataFrame, *, dataset: str, asset_root: str, bar_size: str, bronze_root: str | Path, dedup_stats: dict[str, Any] | None = None) -> list[str]:
    bronze_root = Path(bronze_root)
    bronze_root.mkdir(parents=True, exist_ok=True)
    dataset_name = _snapshot_bronze_dataset_name(dataset)
    interval_key = str(bar_size)
    written: list[str] = []
    for date_token, part in _split_by_month_token(df).items():
        year, month = date_token.split('-')
        filename = f"{dataset_name}_{asset_root}_{interval_key}_{date_token}.parquet"
        path = bronze_root / dataset_name / asset_root / interval_key / year / month / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        part.to_parquet(path, index=False)
        manifest = _build_snapshot_bars_manifest(part, dataset=dataset, asset_root=asset_root, bar_size=bar_size, output_path=path, date_token=date_token, dedup_stats=dedup_stats)
        path.with_suffix('.manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')
        written.append(str(path))
    return written

def run_cm_snapshot_multicontract(
    *,
    asset_root: str,
    dataset: str,
    start: str,
    end: str,
    out_dir: str | Path,
    granularity: str = 'daily',
    bar_size: str = '1h',
    contract_scope: str = 'all',
    explicit_contracts: Optional[list[str]] = None,
    raw_root: str | Path = 'data_raw_snapshots',
    overwrite: bool = False,
    timeout: float = 30.0,
    max_retries: int = 3,
    retry_backoff_sec: float = 2.0,
    workers: int = 4,
    bronze_root: str | Path | None = None,
) -> MultiContractExecution:
    asset_root = asset_root.upper().strip()
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    contracts = discover_cm_snapshot_contracts(
        asset_root=asset_root,
        dataset=dataset,
        granularity=granularity,
        timeout=timeout,
        explicit_contracts=explicit_contracts,
    )
    if dataset == 'PERPliquidationSnapshot':
        contracts = [c for c in contracts if c.is_perp]
    if contract_scope == 'perp_only':
        selected = [c for c in contracts if c.is_perp]
    elif contract_scope == 'delivery_only':
        selected = [c for c in contracts if not c.is_perp]
    else:
        selected = list(contracts)
    items = build_snapshot_items(selected, start=start, end=end)
    results = download_snapshot_items(items, raw_root=raw_root, overwrite=overwrite, timeout=timeout, max_retries=max_retries, retry_backoff_sec=retry_backoff_sec, workers=workers)
    raw_events = parse_downloaded_snapshot_files(results, dataset=dataset, asset_root=asset_root)
    events, dedup_stats = deduplicate_snapshot_events(raw_events)
    aggregated = aggregate_multicontract_snapshot(events, bar_size=bar_size)
    if not aggregated.empty:
        aggregated['liq_raw_event_count_before_dedup'] = dedup_stats['raw_event_count_before_dedup']
        aggregated['liq_raw_event_count_after_dedup'] = dedup_stats['raw_event_count_after_dedup']
        aggregated['liq_duplicate_rows_removed'] = dedup_stats['duplicate_rows_removed']
        aggregated['liq_dedup_ratio'] = dedup_stats['dedup_ratio']
        if dedup_stats['duplicate_rows_removed'] > 0:
            aggregated.loc[aggregated['liq_bar_has_events'] == 1, 'liq_quality_flag'] = 'dedup_heavy'

    contracts_path = out_dir / f'{asset_root}_{dataset}_{granularity}_contracts.json'
    downloads_manifest_path = out_dir / f'{asset_root}_{dataset}_{granularity}_downloads.json'
    events_output_path = out_dir / f'{asset_root}_{dataset}_{granularity}_events.parquet'
    aggregated_output_path = out_dir / f'{asset_root}_{dataset}_{granularity}_{bar_size}_bars.parquet'
    summary_path = out_dir / f'{asset_root}_{dataset}_{granularity}_summary.json'

    contracts_path.write_text(json.dumps([asdict(c) for c in contracts], indent=2), encoding='utf-8')
    downloads_manifest_path.write_text(json.dumps([asdict(r) for r in results], indent=2), encoding='utf-8')
    if not events.empty:
        events.to_parquet(events_output_path, index=False)
        events_path_out: Optional[str] = str(events_output_path)
    else:
        events_path_out = None
    bronze_paths: list[str] = []
    if not aggregated.empty:
        aggregated.to_parquet(aggregated_output_path, index=False)
        aggregated_path_out: Optional[str] = str(aggregated_output_path)
        if bronze_root is not None:
            bronze_paths = _materialize_snapshot_bars_to_bronze(aggregated, dataset=dataset, asset_root=asset_root, bar_size=bar_size, bronze_root=bronze_root, dedup_stats=dedup_stats)
    else:
        aggregated_path_out = None
    coverage = _coverage_summary(results, selected)
    summary = {
        'ts_utc': utc_now_iso(),
        'asset_root': asset_root,
        'dataset': dataset,
        'granularity': granularity,
        'start': start,
        'end': end,
        'contract_scope': contract_scope,
        'explicit_contracts': explicit_contracts or [],
        'contract_count': len(contracts),
        'selected_contract_count': len(selected),
        'downloaded_count': sum(1 for r in results if r.status == 'downloaded'),
        'skipped_count': sum(1 for r in results if r.status == 'skipped_exists'),
        'missing_remote_count': sum(1 for r in results if r.status == 'missing_remote'),
        'failed_count': sum(1 for r in results if r.status == 'failed'),
        'raw_event_count': int(len(events)),
        'aggregated_row_count': int(len(aggregated)),
        'bronze_dataset': _snapshot_bronze_dataset_name(dataset),
        'bronze_bar_size': bar_size,
        'bronze_paths_written': bronze_paths,
        'coverage': coverage,
    }
    summary_path.write_text(json.dumps(summary, indent=2), encoding='utf-8')
    return MultiContractExecution(
        asset_root=asset_root,
        dataset=dataset,
        granularity=granularity,
        start=start,
        end=end,
        contract_count=len(contracts),
        selected_contract_count=len(selected),
        downloaded_count=summary['downloaded_count'],
        skipped_count=summary['skipped_count'],
        missing_remote_count=summary['missing_remote_count'],
        failed_count=summary['failed_count'],
        raw_event_count=int(len(events)),
        aggregated_row_count=int(len(aggregated)),
        contracts_path=str(contracts_path),
        downloads_manifest_path=str(downloads_manifest_path),
        events_output_path=events_path_out,
        aggregated_output_path=aggregated_path_out,
        summary_path=str(summary_path),
    )
