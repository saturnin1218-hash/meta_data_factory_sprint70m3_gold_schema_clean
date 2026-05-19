from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import pandas as pd

try:
    import polars as pl
except Exception:
    pl = None

from meta_data_factory.utils.locking import locked_path


class BronzeStoreError(Exception):
    pass


@dataclass(frozen=True)
class BronzeWriteResult:
    dataset: str
    symbol: str
    interval: Optional[str]
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int


class BronzeStore:
    def __init__(
        self,
        bronze_root: str | Path = "data/bronze/binance",
        validation_mode: str = "strict",
        compute_file_hash: bool = True,
    ) -> None:
        if validation_mode not in {"strict", "fast"}:
            raise BronzeStoreError("validation_mode doit être strict ou fast")
        self.bronze_root = Path(bronze_root)
        self.validation_mode = validation_mode
        self.compute_file_hash = bool(compute_file_hash)
        self.bronze_root.mkdir(parents=True, exist_ok=True)

    def target_paths(self, dataset: str, symbol: str, date_token: str, interval: Optional[str] = None) -> tuple[Path, Path]:
        symbol = symbol.upper()
        interval_key = interval if interval else "na"
        year, month = self._extract_year_month(date_token)
        filename = self._build_filename(dataset, symbol, interval, date_token)
        output_dir = self.bronze_root / dataset / symbol / interval_key / year / month
        return output_dir / f"{filename}.parquet", output_dir / f"{filename}.manifest.json"

    def bundle_exists(self, dataset: str, symbol: str, date_token: str, interval: Optional[str] = None) -> bool:
        output_path, manifest_path = self.target_paths(dataset=dataset, symbol=symbol, date_token=date_token, interval=interval)
        return output_path.exists() and manifest_path.exists()

    def existing_bundle_result(self, dataset: str, symbol: str, date_token: str, interval: Optional[str] = None) -> BronzeWriteResult:
        output_path, manifest_path = self.target_paths(dataset=dataset, symbol=symbol, date_token=date_token, interval=interval)
        if not output_path.exists() or not manifest_path.exists():
            raise BronzeStoreError(f"Bundle bronze introuvable: {output_path}")
        with manifest_path.open("r", encoding="utf-8") as f:
            manifest = json.load(f)
        return BronzeWriteResult(
            dataset=dataset,
            symbol=symbol.upper(),
            interval=interval,
            output_path=str(output_path),
            manifest_path=str(manifest_path),
            row_count=int(manifest.get("row_count", 0)),
            column_count=int(manifest.get("column_count", 0)),
        )

    def write_dataframe(
        self,
        df,
        dataset: str,
        symbol: str,
        date_token: str,
        interval: Optional[str] = None,
        partition_granularity: str = "auto",
        qa_report: Optional[dict[str, Any]] = None,
        overwrite: bool = False,
    ) -> BronzeWriteResult:
        if df is None:
            raise BronzeStoreError("df is None")
        if not isinstance(df, pd.DataFrame) and not (pl is not None and isinstance(df, pl.DataFrame)):
            raise BronzeStoreError("df n'est pas un DataFrame pandas/polars")
        if not dataset:
            raise BronzeStoreError("dataset vide")
        if not symbol:
            raise BronzeStoreError("symbol vide")

        symbol = symbol.upper()
        interval_key = interval if interval else "na"

        granularity = self._infer_partition_granularity(date_token, partition_granularity)
        year, month = self._extract_year_month(date_token)
        filename = self._build_filename(dataset, symbol, interval, date_token)

        output_dir = self.bronze_root / dataset / symbol / interval_key / year / month
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / f"{filename}.parquet"
        manifest_path = output_dir / f"{filename}.manifest.json"

        with locked_path(output_path, timeout_seconds=60.0):
            self._validate_target_bundle_state(output_path=output_path, manifest_path=manifest_path, overwrite=overwrite)
            manifest = self._build_manifest(
                df=df,
                dataset=dataset,
                symbol=symbol,
                interval=interval,
                date_token=date_token,
                partition_granularity=granularity,
                output_path=output_path,
                qa_report=qa_report,
            )
            self._atomic_write_bundle(df=df, manifest=manifest, output_path=output_path, manifest_path=manifest_path)

        row_count = int(len(df)) if isinstance(df, pd.DataFrame) else int(df.height)
        column_count = int(len(df.columns)) if isinstance(df, pd.DataFrame) else int(df.width)
        return BronzeWriteResult(dataset, symbol, interval, str(output_path), str(manifest_path), row_count, column_count)

    def _infer_partition_granularity(self, date_token: str, partition_granularity: str) -> str:
        if partition_granularity not in {"auto", "daily", "monthly"}:
            raise BronzeStoreError("partition_granularity doit être auto, daily ou monthly")
        if partition_granularity != "auto":
            return partition_granularity
        if len(date_token) == 10:
            return "daily"
        if len(date_token) == 7:
            return "monthly"
        raise BronzeStoreError(f"date_token invalide: {date_token}")

    def _extract_year_month(self, date_token: str) -> tuple[str, str]:
        parts = date_token.split("-")
        if len(parts) == 3:
            year, month, _ = parts
            return year, month
        if len(parts) == 2:
            year, month = parts
            return year, month
        raise BronzeStoreError(f"date_token invalide: {date_token}")

    def _build_filename(self, dataset: str, symbol: str, interval: Optional[str], date_token: str) -> str:
        return f"{dataset}_{symbol}_{interval}_{date_token}" if interval else f"{dataset}_{symbol}_{date_token}"

    def _build_manifest(self, df, dataset: str, symbol: str, interval: Optional[str], date_token: str, partition_granularity: str, output_path: Path, qa_report: Optional[dict[str, Any]]) -> dict[str, Any]:
        row_count = int(len(df)) if isinstance(df, pd.DataFrame) else int(df.height)
        column_count = int(len(df.columns)) if isinstance(df, pd.DataFrame) else int(df.width)
        columns = list(df.columns)
        dtypes = {col: str(dtype) for col, dtype in (df.dtypes.items() if isinstance(df, pd.DataFrame) else zip(df.columns, df.dtypes))}
        ts_min = None
        ts_max = None
        if "timestamp" in columns and row_count:
            if isinstance(df, pd.DataFrame):
                ts_min = self._safe_iso(df["timestamp"].min())
                ts_max = self._safe_iso(df["timestamp"].max())
            else:
                ts_min = self._safe_iso(df.select(pl.col("timestamp").min()).item())
                ts_max = self._safe_iso(df.select(pl.col("timestamp").max()).item())
        return {
            "dataset": dataset,
            "symbol": symbol,
            "interval": interval,
            "date_token": date_token,
            "partition_granularity": partition_granularity,
            "output_path": str(output_path),
            "row_count": row_count,
            "column_count": column_count,
            "columns": columns,
            "dtypes": dtypes,
            "timestamp_min": ts_min,
            "timestamp_max": ts_max,
            "qa_report": qa_report,
            "schema_version": "v3",
            "storage_layer": "bronze",
            "write_state": "complete",
            "validation_mode": self.validation_mode,
            "writer_version": f"bronze_store_{self.validation_mode}_v1",
            "manifest_written_at_epoch": int(time.time()),
        }

    def _safe_iso(self, value) -> Optional[str]:
        if pd.isna(value):
            return None
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return str(value)

    def _safe_unlink(self, path: Path) -> None:
        try:
            if path.exists():
                path.unlink()
        except OSError:
            pass

    def _safe_rmtree(self, path: Path) -> None:
        try:
            if path.exists():
                shutil.rmtree(path)
        except OSError:
            pass

    def _validate_target_bundle_state(self, output_path: Path, manifest_path: Path, overwrite: bool) -> None:
        output_exists = output_path.exists()
        manifest_exists = manifest_path.exists()
        if output_exists != manifest_exists:
            raise BronzeStoreError(
                f"État de bundle incohérent détecté: parquet={output_exists}, manifest={manifest_exists}, output={output_path}, manifest={manifest_path}"
            )
        if output_exists and manifest_exists and not overwrite:
            raise BronzeStoreError(f"Le bundle existe déjà: {output_path}")

    def _atomic_write_bundle(self, df, manifest: dict[str, Any], output_path: Path, manifest_path: Path) -> None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        temp_dir = Path(tempfile.mkdtemp(prefix=".bronze_bundle_", dir=str(output_path.parent)))
        temp_output_path = temp_dir / output_path.name
        temp_manifest_path = temp_dir / manifest_path.name
        backup_output = output_path.with_suffix(output_path.suffix + ".bak")
        backup_manifest = manifest_path.with_suffix(manifest_path.suffix + ".bak")
        had_existing_bundle = output_path.exists() and manifest_path.exists()
        try:
            temp_manifest = dict(manifest)
            self._atomic_write_parquet(df=df, path=temp_output_path)
            temp_manifest["file_size_bytes"] = int(temp_output_path.stat().st_size)
            temp_manifest["file_sha256"] = self._sha256_file(temp_output_path) if self.compute_file_hash else None
            self._atomic_write_json(data=temp_manifest, path=temp_manifest_path)

            if had_existing_bundle:
                os.replace(output_path, backup_output)
                os.replace(manifest_path, backup_manifest)

            os.replace(temp_output_path, output_path)
            os.replace(temp_manifest_path, manifest_path)
            self._validate_written_bundle(output_path=output_path, manifest_path=manifest_path, expected_manifest=temp_manifest)
        except Exception as exc:
            if backup_output.exists():
                self._safe_unlink(output_path)
                os.replace(backup_output, output_path)
            if backup_manifest.exists():
                self._safe_unlink(manifest_path)
                os.replace(backup_manifest, manifest_path)
            if not had_existing_bundle:
                self._safe_unlink(output_path)
                self._safe_unlink(manifest_path)
            raise BronzeStoreError(f"Erreur écriture bundle bronze {output_path}: {exc}") from exc
        finally:
            self._safe_unlink(backup_output)
            self._safe_unlink(backup_manifest)
            self._safe_rmtree(temp_dir)

    def _validate_written_bundle(self, output_path: Path, manifest_path: Path, expected_manifest: dict[str, Any]) -> None:
        if not output_path.exists() or not manifest_path.exists():
            raise BronzeStoreError(
                f"Validation bundle bronze échouée: parquet/manifeste manquants output={output_path} manifest={manifest_path}"
            )
        with manifest_path.open("r", encoding="utf-8") as f:
            written_manifest = json.load(f)
        required_keys = {
            "dataset",
            "symbol",
            "date_token",
            "row_count",
            "column_count",
            "columns",
            "dtypes",
            "file_size_bytes",
            "file_sha256",
            "schema_version",
            "storage_layer",
            "write_state",
            "validation_mode",
        }
        missing_keys = sorted(required_keys.difference(written_manifest.keys()))
        if missing_keys:
            raise BronzeStoreError(f"Validation manifest bronze échouée: clés manquantes {missing_keys}")
        actual_size = int(output_path.stat().st_size)
        if int(written_manifest["file_size_bytes"]) != actual_size:
            raise BronzeStoreError(
                f"Validation manifest bronze échouée: file_size_bytes={written_manifest['file_size_bytes']} actual={actual_size}"
            )
        if self.compute_file_hash:
            actual_sha = self._sha256_file(output_path)
            if written_manifest["file_sha256"] != actual_sha:
                raise BronzeStoreError("Validation manifest bronze échouée: sha256 incohérent")
        elif written_manifest["file_sha256"] is not None:
            raise BronzeStoreError("Validation manifest bronze échouée: file_sha256 doit être null quand compute_file_hash=False")
        load_bearing_fields = [
            "dataset",
            "symbol",
            "interval",
            "date_token",
            "partition_granularity",
            "timestamp_min",
            "timestamp_max",
            "storage_layer",
            "write_state",
            "validation_mode",
        ]
        for field in load_bearing_fields:
            if written_manifest.get(field) != expected_manifest.get(field):
                raise BronzeStoreError(f"Validation manifest bronze échouée: champ {field} incohérent")

        if self.validation_mode == "fast":
            return

        reloaded = pd.read_parquet(output_path)
        if int(written_manifest["row_count"]) != int(len(reloaded)):
            raise BronzeStoreError("Validation manifest bronze échouée: row_count incohérent")
        if int(written_manifest["column_count"]) != int(len(reloaded.columns)):
            raise BronzeStoreError("Validation manifest bronze échouée: column_count incohérent")
        if list(written_manifest["columns"]) != list(reloaded.columns):
            raise BronzeStoreError("Validation manifest bronze échouée: columns incohérentes")
        actual_dtypes = {col: str(dtype) for col, dtype in reloaded.dtypes.items()}
        if dict(written_manifest["dtypes"]) != actual_dtypes:
            raise BronzeStoreError("Validation manifest bronze échouée: dtypes incohérents")

    def _sha256_file(self, path: Path) -> str:
        h = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    def _atomic_write_parquet(self, df, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="wb", suffix=".parquet.tmp", dir=str(path.parent), delete=False) as tmp:
            tmp_path = Path(tmp.name)
        try:
            if pl is not None and isinstance(df, pl.DataFrame):
                df.write_parquet(tmp_path, compression="zstd", statistics=True)
            else:
                df.to_parquet(tmp_path, index=False)
            os.replace(tmp_path, path)
        except (OSError, ValueError, ImportError, AttributeError) as exc:
            self._safe_unlink(tmp_path)
            raise BronzeStoreError(f"Erreur écriture parquet {path}: {exc}") from exc

    def _atomic_write_json(self, data: dict[str, Any], path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json.tmp", dir=str(path.parent), delete=False, encoding="utf-8") as tmp:
            tmp_path = Path(tmp.name)
        try:
            with tmp_path.open("w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, path)
        except (OSError, TypeError, ValueError) as exc:
            self._safe_unlink(tmp_path)
            raise BronzeStoreError(f"Erreur écriture manifest {path}: {exc}") from exc
