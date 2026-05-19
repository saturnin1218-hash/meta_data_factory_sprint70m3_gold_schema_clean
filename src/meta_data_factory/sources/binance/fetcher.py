from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import os
import random
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import local
from typing import IO, Iterable, Optional

from meta_data_factory.utils.locking import locked_path

import requests
from requests.adapters import HTTPAdapter


DATASET_CONFIG = {
    "aggTrades": {"base_url": "https://data.binance.vision/data/futures/um", "path": "aggTrades", "storage_market": "futures_um", "interval_required": False},
    "metrics": {"base_url": "https://data.binance.vision/data/futures/um", "path": "metrics", "storage_market": "futures_um", "interval_required": False},
    "fundingRate": {"base_url": "https://data.binance.vision/data/futures/um", "path": "fundingRate", "storage_market": "futures_um", "interval_required": False},
    "klines": {"base_url": "https://data.binance.vision/data/futures/um", "path": "klines", "storage_market": "futures_um", "interval_required": True},
    "markPriceKlines": {"base_url": "https://data.binance.vision/data/futures/um", "path": "markPriceKlines", "storage_market": "futures_um", "interval_required": True},
    "indexPriceKlines": {"base_url": "https://data.binance.vision/data/futures/um", "path": "indexPriceKlines", "storage_market": "futures_um", "interval_required": True},
    "premiumIndexKlines": {"base_url": "https://data.binance.vision/data/futures/um", "path": "premiumIndexKlines", "storage_market": "futures_um", "interval_required": True},
    "bookTicker": {"base_url": "https://data.binance.vision/data/futures/um", "path": "bookTicker", "storage_market": "futures_um", "interval_required": False},
    "spotKlines": {"base_url": "https://data.binance.vision/data/spot", "path": "klines", "storage_market": "spot", "interval_required": True},
}

DATASET_PATHS = {name: cfg["path"] for name, cfg in DATASET_CONFIG.items()}
INTERVAL_REQUIRED = {name: bool(cfg["interval_required"]) for name, cfg in DATASET_CONFIG.items()}


@dataclasses.dataclass(frozen=True)
class DownloadItem:
    dataset: str
    symbol: str
    granularity: str  # daily | monthly
    date_token: str   # YYYY-MM-DD or YYYY-MM
    interval: Optional[str] = None

    def filename(self) -> str:
        if self.interval:
            return f"{self.symbol}-{self.interval}-{self.date_token}.zip"
        return f"{self.symbol}-{self.dataset}-{self.date_token}.zip"

    def relative_url_path(self) -> str:
        dataset_path = DATASET_PATHS[self.dataset]
        if self.interval:
            return f"{self.granularity}/{dataset_path}/{self.symbol}/{self.interval}/{self.filename()}"
        return f"{self.granularity}/{dataset_path}/{self.symbol}/{self.filename()}"

    def url(self) -> str:
        base_url = DATASET_CONFIG[self.dataset]["base_url"]
        return f"{base_url}/{self.relative_url_path()}"

    def relative_output_path(self) -> str:
        storage_market = DATASET_CONFIG[self.dataset]["storage_market"]
        parts = ["vision", storage_market, self.dataset, self.symbol]
        if self.interval:
            parts.append(self.interval)
        parts.append(self.granularity)

        if self.granularity == "daily":
            year, month, _day = self.date_token.split("-")
        else:
            year, month = self.date_token.split("-")

        parts.extend([year, month, self.filename()])
        return "/".join(parts)


class BinanceVisionDownloader:
    def __init__(
        self,
        raw_root: Path,
        timeout: float = 30.0,
        max_retries: int = 3,
        retry_backoff_sec: float = 2.0,
        user_agent: str = "meta-data-factory/0.1",
        manifest_path: Optional[Path] = None,
    ) -> None:
        self.raw_root = Path(raw_root)
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_backoff_sec = retry_backoff_sec
        self.user_agent = user_agent
        self._thread_local = local()
        self.retryable_http_statuses = {408, 425, 429, 500, 502, 503, 504}
        self.safe_windows_workers = int(os.getenv("MDF_SAFE_WINDOWS_FETCH_WORKERS", "2"))
        self.allow_unsafe_windows_workers = os.getenv("MDF_ALLOW_UNSAFE_FETCH_WORKERS", "0").strip().lower() in {"1", "true", "yes", "on"}
        self.manifest_path = Path(manifest_path) if manifest_path is not None else (self.raw_root / "binance_download_manifest.jsonl")
        self.manifest_path.parent.mkdir(parents=True, exist_ok=True)
        self.validation_cache_path = self.raw_root / ".raw_zip_validation_cache.json"

    def _load_validation_cache(self) -> dict:
        try:
            if self.validation_cache_path.exists():
                with self.validation_cache_path.open("r", encoding="utf-8") as f:
                    data = json.load(f)
                return data if isinstance(data, dict) else {}
        except Exception:
            return {}
        return {}

    def _write_validation_cache(self, cache: dict) -> None:
        try:
            tmp = self.validation_cache_path.with_suffix(self.validation_cache_path.suffix + ".tmp")
            with tmp.open("w", encoding="utf-8") as f:
                json.dump(cache, f, ensure_ascii=False, indent=2, sort_keys=True)
            os.replace(tmp, self.validation_cache_path)
        except Exception:
            pass

    def _get_cached_zip_validation(self, path: Path, stat: os.stat_result | None = None) -> dict | None:
        stat = path.stat() if stat is None else stat
        cache = self._load_validation_cache()
        entry = cache.get(str(path))
        if not isinstance(entry, dict):
            return None
        if int(entry.get("size_bytes", -1)) != int(stat.st_size):
            return None
        if int(entry.get("mtime_ns", -1)) != int(stat.st_mtime_ns):
            return None
        if not bool(entry.get("zip_valid")) or int(entry.get("csv_count", 0) or 0) != 1:
            return None
        return entry

    def _update_zip_validation_cache(self, path: Path, stat: os.stat_result, record: dict) -> None:
        if not bool(record.get("zip_valid")) or int(record.get("csv_count", 0) or 0) != 1:
            return
        cache = self._load_validation_cache()
        cache[str(path)] = {
            "path": str(path),
            "size_bytes": int(stat.st_size),
            "mtime_ns": int(stat.st_mtime_ns),
            "sha256": record.get("sha256"),
            "zip_valid": bool(record.get("zip_valid")),
            "csv_count": int(record.get("csv_count", 0) or 0),
            "csv_members": record.get("csv_members"),
            "validated_at_utc": utc_now_iso(),
        }
        self._write_validation_cache(cache)


    def _get_session(self) -> requests.Session:
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16, max_retries=0)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            session.headers.update({"User-Agent": self.user_agent, "Connection": "keep-alive"})
            self._thread_local.session = session
        return session

    def _effective_worker_count(self, requested_workers: int, item_count: int, platform_name: str | None = None) -> int:
        max_workers = min(max(1, int(requested_workers)), max(1, int(item_count)), 8)
        platform_name = sys.platform if platform_name is None else platform_name
        if platform_name.startswith("win") and max_workers > self.safe_windows_workers and not self.allow_unsafe_windows_workers:
            # Sprint 46: safe Windows default. Large parallel HTTP pools were observed to produce
            # phantom KeyboardInterrupt/lost stderr on long Binance Vision runs. Users can opt out
            # with MDF_ALLOW_UNSAFE_FETCH_WORKERS=1 after validating their machine.
            max_workers = max(1, min(max_workers, self.safe_windows_workers))
        return max_workers

    def _call_download_item_compat(self, item: DownloadItem, *, overwrite: bool, skip_existing_validation: bool) -> dict:
        try:
            return self.download_item(item, overwrite=overwrite, skip_existing_validation=skip_existing_validation)
        except TypeError as exc:
            # Keep tests and user monkeypatches compatible with the pre-Sprint49.2
            # download_item(item, overwrite=...) contract. Only fall back for the
            # expected keyword mismatch; real TypeErrors inside download_item still surface.
            if "skip_existing_validation" not in str(exc):
                raise
            return self.download_item(item, overwrite=overwrite)

    def download_items(self, items: Iterable[DownloadItem], *, overwrite: bool = False, workers: int = 1, skip_existing_validation: bool = False) -> list[dict]:
        items_list = list(items)
        if not items_list:
            return []

        max_workers = self._effective_worker_count(workers, len(items_list))
        if max_workers == 1:
            return [self._call_download_item_compat(item, overwrite=overwrite, skip_existing_validation=skip_existing_validation) for item in items_list]

        results: list[dict | None] = [None] * len(items_list)
        executor: ThreadPoolExecutor | None = None
        futures = {}
        try:
            executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="binance-fetch")
            futures = {
                executor.submit(self._download_item_worker, idx, item, overwrite, skip_existing_validation): idx
                for idx, item in enumerate(items_list)
            }
            for future in as_completed(futures):
                idx = futures[future]
                try:
                    results[idx] = future.result()
                except KeyboardInterrupt:
                    raise
                except BaseException as exc:
                    item = items_list[idx]
                    results[idx] = self._error_record(item, f"{type(exc).__name__}: {exc}", worker_index=idx)
        except KeyboardInterrupt:
            if executor is not None:
                for future in futures:
                    future.cancel()
                executor.shutdown(wait=False, cancel_futures=True)
            raise
        finally:
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)

        return [result for result in results if result is not None]

    def _error_record(self, item: DownloadItem, error: str, *, worker_index: int | None = None, attempt: int | None = None) -> dict:
        record = {
            "ts_utc": utc_now_iso(),
            "status": "error",
            "dataset": item.dataset,
            "symbol": item.symbol,
            "interval": item.interval,
            "granularity": item.granularity,
            "date_token": item.date_token,
            "url": item.url(),
            "path": str(self.raw_root / item.relative_output_path()),
            "error": error,
        }
        if worker_index is not None:
            record["worker_index"] = worker_index
        if attempt is not None:
            record["attempt"] = attempt
        return record

    def _download_item_worker(self, idx: int, item: DownloadItem, overwrite: bool, skip_existing_validation: bool = False) -> dict:
        try:
            return self._call_download_item_compat(item, overwrite=overwrite, skip_existing_validation=skip_existing_validation)
        except KeyboardInterrupt:
            raise
        except BaseException as exc:
            record = self._error_record(item, f"{type(exc).__name__}: {exc}", worker_index=idx)
            with contextlib.suppress(Exception):
                self._append_manifest(record)
            return record

    def download_item(self, item: DownloadItem, overwrite: bool = False, skip_existing_validation: bool = False) -> dict:
        target_path = self.raw_root / item.relative_output_path()
        target_path.parent.mkdir(parents=True, exist_ok=True)

        lock_timeout = max(self.timeout * max(self.max_retries, 1), 30.0)
        lock_stale_after_seconds = max(self.timeout * max(self.max_retries, 1) * 4, 60.0)
        with locked_path(target_path, timeout_seconds=lock_timeout, stale_after_seconds=lock_stale_after_seconds):
            if target_path.exists() and not overwrite:
                stat = target_path.stat()
                if skip_existing_validation:
                    # Fast reuse, secured by a persistent validation cache when available.
                    # If no cache entry matches path+size+mtime, keep the Sprint49.2 zero-I/O
                    # behavior but mark it explicitly as unverified. Users wanting strict
                    # validation should use --reuse-raw-mode verified.
                    cached = self._get_cached_zip_validation(target_path, stat)
                    record = {
                        "ts_utc": utc_now_iso(),
                        "status": "skipped_exists",
                        "dataset": item.dataset,
                        "symbol": item.symbol,
                        "interval": item.interval,
                        "granularity": item.granularity,
                        "date_token": item.date_token,
                        "url": item.url(),
                        "path": str(target_path),
                        "size_bytes": stat.st_size,
                        "sha256": cached.get("sha256") if cached else None,
                        "zip_valid": cached.get("zip_valid") if cached else None,
                        "csv_count": cached.get("csv_count") if cached else None,
                        "reuse_raw_fast_skip": True,
                        "reuse_raw_cache_hit": bool(cached),
                        "reuse_raw_validation_mode": "cache" if cached else "unverified_fast",
                    }
                    self._append_manifest(record)
                    return record

                validation = _validate_downloaded_zip(target_path)
                is_existing_valid = bool(validation.get("zip_valid")) and validation.get("csv_count") == 1
                status = "skipped_exists" if is_existing_valid else "error_existing_invalid"
                record = {
                    "ts_utc": utc_now_iso(),
                    "status": status,
                    "dataset": item.dataset,
                    "symbol": item.symbol,
                    "interval": item.interval,
                    "granularity": item.granularity,
                    "date_token": item.date_token,
                    "url": item.url(),
                    "path": str(target_path),
                    "size_bytes": stat.st_size,
                    "sha256": sha256_file(target_path),
                    **validation,
                }
                if is_existing_valid:
                    self._update_zip_validation_cache(target_path, stat, record)
                else:
                    record["error"] = validation.get("zip_error") or "ZIP existant invalide ou ambigu; relancer avec --overwrite."
                self._append_manifest(record)
                return record

            last_error: Optional[str] = None
            for attempt in range(1, self.max_retries + 1):
                tmp_path = target_path.with_name(f"{target_path.name}.part.{item.symbol}.{attempt}.{time.time_ns()}")
                try:
                    attempt_started = time.monotonic()
                    response = self._get_session().get(item.url(), timeout=self.timeout, stream=True)
                    http_status = response.status_code

                    if http_status == 404:
                        record = {
                            "ts_utc": utc_now_iso(),
                            "status": "missing",
                            "dataset": item.dataset,
                            "symbol": item.symbol,
                            "interval": item.interval,
                            "granularity": item.granularity,
                            "date_token": item.date_token,
                            "url": item.url(),
                            "path": str(target_path),
                            "http_status": 404,
                        }
                        self._append_manifest(record)
                        return record

                    if http_status in self.retryable_http_statuses:
                        raise requests.HTTPError(f"HTTP {http_status} retryable", response=response)
                    response.raise_for_status()
                    bytes_downloaded = 0
                    with tmp_path.open("wb") as f:
                        for chunk in response.iter_content(chunk_size=1024 * 1024):
                            if not chunk:
                                continue
                            f.write(chunk)
                            bytes_downloaded += len(chunk)

                    content_length_header = response.headers.get("Content-Length")
                    expected_size_bytes = int(content_length_header) if content_length_header and content_length_header.isdigit() else None
                    if bytes_downloaded <= 0:
                        raise RuntimeError("Téléchargement vide reçu depuis Binance Vision.")
                    if expected_size_bytes is not None and bytes_downloaded != expected_size_bytes:
                        raise RuntimeError(
                            f"Taille téléchargée incohérente: attendu={expected_size_bytes}, observé={bytes_downloaded}"
                        )

                    validation = _validate_downloaded_zip(tmp_path)
                    if not validation["zip_valid"]:
                        raise RuntimeError(validation.get("zip_error") or "ZIP téléchargé invalide.")
                    if validation["csv_count"] != 1:
                        raise RuntimeError(
                            f"ZIP téléchargé ambigu: csv_count={validation['csv_count']} members={validation.get('csv_members', [])}"
                        )

                    if target_path.exists() and not overwrite:
                        existing_validation = _validate_downloaded_zip(target_path)
                        is_existing_valid = bool(existing_validation.get("zip_valid")) and existing_validation.get("csv_count") == 1
                        if is_existing_valid:
                            _safe_unlink(tmp_path)
                            record = {
                                "ts_utc": utc_now_iso(),
                                "status": "skipped_exists",
                                "dataset": item.dataset,
                                "symbol": item.symbol,
                                "interval": item.interval,
                                "granularity": item.granularity,
                                "date_token": item.date_token,
                                "url": item.url(),
                                "path": str(target_path),
                                "size_bytes": target_path.stat().st_size,
                                "sha256": sha256_file(target_path),
                                **existing_validation,
                            }
                            self._update_zip_validation_cache(target_path, target_path.stat(), record)
                            self._append_manifest(record)
                            return record

                    tmp_path.replace(target_path)
                    record = {
                        "ts_utc": utc_now_iso(),
                        "status": "downloaded",
                        "dataset": item.dataset,
                        "symbol": item.symbol,
                        "interval": item.interval,
                        "granularity": item.granularity,
                        "date_token": item.date_token,
                        "url": item.url(),
                        "path": str(target_path),
                        "http_status": http_status,
                        "size_bytes": target_path.stat().st_size,
                        "expected_size_bytes": expected_size_bytes,
                        "bytes_downloaded": bytes_downloaded,
                        "duration_sec": round(time.monotonic() - attempt_started, 3),
                        "attempt": attempt,
                        "max_retries": self.max_retries,
                        "sha256": sha256_file(target_path),
                        **validation,
                    }
                    self._update_zip_validation_cache(target_path, target_path.stat(), record)
                    self._append_manifest(record)
                    return record
                except requests.RequestException as exc:
                    last_error = f"{type(exc).__name__}: {exc}"
                    _safe_unlink(tmp_path)
                    if attempt < self.max_retries:
                        _sleep_with_backoff(self.retry_backoff_sec, attempt)
                    continue
                except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
                    last_error = f"{type(exc).__name__}: {exc}"
                    _safe_unlink(tmp_path)
                    if attempt < self.max_retries:
                        _sleep_with_backoff(self.retry_backoff_sec, attempt)
                    continue

            record = {
                "ts_utc": utc_now_iso(),
                "status": "error",
                "dataset": item.dataset,
                "symbol": item.symbol,
                "interval": item.interval,
                "granularity": item.granularity,
                "date_token": item.date_token,
                "url": item.url(),
                "path": str(target_path),
                "error": last_error,
                "max_retries": self.max_retries,
            }
            self._append_manifest(record)
            return record

    def _append_manifest(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False) + "\n"
        last_exc: Exception | None = None
        for attempt in range(1, 6):
            try:
                with locked_path(self.manifest_path, timeout_seconds=60.0, stale_after_seconds=120.0):
                    with self.manifest_path.open("a", encoding="utf-8") as f:
                        f.write(line)
                        f.flush()
                    return
            except Exception as exc:  # pragma: no cover - defensive I/O hardening
                last_exc = exc
                if attempt >= 5:
                    break
                time.sleep(0.1 * attempt)
        if last_exc is not None:
            raise last_exc


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def _safe_unlink(path: Path) -> None:
    try:
        if path.exists():
            path.unlink()
    except OSError:
        pass


def _sleep_with_backoff(base_seconds: float, attempt: int) -> None:
    delay = max(0.0, float(base_seconds)) * max(1, int(attempt))
    if delay > 0:
        delay += random.uniform(0.0, min(1.0, delay * 0.1))
    time.sleep(delay)


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _validate_downloaded_zip(path: Path) -> dict:
    result = {
        "zip_valid": False,
        "csv_count": 0,
        "csv_members": [],
    }
    try:
        with zipfile.ZipFile(path, "r") as zf:
            bad_member = zf.testzip()
            members = zf.namelist()
            csv_members = _select_csv_members(members)
            result.update({
                "zip_valid": bad_member is None,
                "zip_bad_member": bad_member,
                "csv_count": len(csv_members),
                "csv_members": csv_members,
            })
            if bad_member is not None:
                result["zip_error"] = f"Archive corrompue: premier membre invalide={bad_member}"
            elif len(csv_members) == 0:
                result["zip_error"] = "Archive valide mais aucun CSV exploitable trouvé."
            elif len(csv_members) > 1:
                result["zip_error"] = f"Archive valide mais ambiguë: plusieurs CSV détectés ({csv_members})."
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        result["zip_error"] = f"{type(exc).__name__}: {exc}"
    return result


def _select_csv_members(names: list[str]) -> list[str]:
    selected: list[str] = []
    for name in names:
        lowered = name.lower()
        if not lowered.endswith(".csv"):
            continue
        parts = [part for part in name.split("/") if part]
        if any(part.startswith("__MACOSX") for part in parts):
            continue
        selected.append(name)
    return selected


@contextlib.contextmanager
def _locked_text_append(path: Path) -> Iterable[IO[str]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        _lock_file(f)
        try:
            yield f
        finally:
            _unlock_file(f)


def _lock_file(f: IO[str]) -> None:
    try:
        import msvcrt  # type: ignore

        msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
        return
    except (ImportError, OSError):
        pass
    try:
        import fcntl  # type: ignore

        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
    except (ImportError, OSError):
        return


def _unlock_file(f: IO[str]) -> None:
    try:
        import msvcrt  # type: ignore

        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        return
    except (ImportError, OSError):
        pass
    try:
        import fcntl  # type: ignore

        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
    except (ImportError, OSError):
        return


def date_range_daily(start: dt.date, end: dt.date) -> Iterable[str]:
    """Yield daily tokens in half-open interval [start, end)."""
    current = start
    while current < end:
        yield current.strftime("%Y-%m-%d")
        current += dt.timedelta(days=1)


def date_range_monthly(start: dt.date, end: dt.date) -> Iterable[str]:
    """Yield monthly tokens whose month intersects half-open interval [start, end)."""
    year = start.year
    month = start.month
    while dt.date(year, month, 1) < end:
        yield f"{year:04d}-{month:02d}"
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1


def parse_date(value: str) -> dt.date:
    return dt.datetime.strptime(value, "%Y-%m-%d").date()


def build_items(
    dataset: str,
    symbol: str,
    start: dt.date,
    end: dt.date,
    granularity: str,
    interval: Optional[str],
) -> list[DownloadItem]:
    if dataset not in DATASET_PATHS:
        raise ValueError(f"Dataset inconnu: {dataset}")

    need_interval = INTERVAL_REQUIRED[dataset]
    if need_interval and not interval:
        raise ValueError(f"Le dataset {dataset} exige --interval.")
    if not need_interval and interval:
        raise ValueError(f"Le dataset {dataset} ne doit pas recevoir --interval.")

    if granularity not in {"daily", "monthly"}:
        raise ValueError("--granularity doit être daily ou monthly.")
    if start >= end:
        raise ValueError("La période doit respecter [start, end): start doit être strictement inférieur à end.")

    tokens = date_range_daily(start, end) if granularity == "daily" else date_range_monthly(start, end)

    return [
        DownloadItem(
            dataset=dataset,
            symbol=symbol.upper(),
            granularity=granularity,
            date_token=token,
            interval=interval,
        )
        for token in tokens
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Téléchargeur Binance Vision brut")
    parser.add_argument("--dataset", required=True, choices=sorted(DATASET_PATHS.keys()))
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--granularity", default="daily", choices=["daily", "monthly"])
    parser.add_argument("--interval", default=None)
    parser.add_argument("--raw-root", default="data/raw/binance")
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--retry-backoff-sec", type=float, default=2.0)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()

    start = parse_date(args.start)
    end = parse_date(args.end)
    items = build_items(args.dataset, args.symbol, start, end, args.granularity, args.interval)

    downloader = BinanceVisionDownloader(
        raw_root=Path(args.raw_root),
        timeout=args.timeout,
        max_retries=args.max_retries,
        retry_backoff_sec=args.retry_backoff_sec,
    )

    downloaded = skipped = missing = errors = 0
    results = []
    for result in downloader.download_items(items, overwrite=args.overwrite, workers=args.workers):
        results.append(result)
        status = result["status"]
        if status == "downloaded":
            downloaded += 1
        elif status == "skipped_exists":
            skipped += 1
        elif status in {"missing", "error_existing_invalid"}:
            missing += 1 if status == "missing" else 0
            errors += 1 if status == "error_existing_invalid" else 0
        elif status == "error":
            errors += 1

    print(json.dumps({
        "downloaded": downloaded,
        "skipped_exists": skipped,
        "missing": missing,
        "errors": errors,
        "results": results,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
