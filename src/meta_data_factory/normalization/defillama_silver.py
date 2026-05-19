from __future__ import annotations

import json
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd


class DefiLlamaSilverError(RuntimeError):
    pass


@dataclass(frozen=True)
class DefiLlamaSilverResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    datasets: list[str]
    negative_age_count: int
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


_META_COLS = {
    "timestamp", "source_timestamp", "fetched_at", "available_at", "effective_available_at",
    "observation_date", "_dataset", "_source", "_revision_policy", "_availability_quality",
    "_time_contract", "symbol", "chain", "name", "slug", "id", "gecko_id", "cmcId",
}

_DATASET_PRIMARY_HINTS = {
    "stablecoins": ["circulating", "mcap", "marketCap", "market_cap", "totalCirculating", "pegMechanism"],
    "chain_tvl": ["tvl", "totalLiquidityUSD", "total_value"],
    "protocol_tvl": ["tvl", "chainTvls_Ethereum_tvl", "total_value"],
    "dex_volumes": ["total_value", "dailyVolume", "volume24h", "total24h"],
    "perp_volumes": ["total_value", "dailyVolume", "volume24h", "total24h"],
    "fees_revenue": ["total_value", "dailyFees", "dailyRevenue", "total24h"],
    "yields": ["apy", "apyBase", "apyReward", "tvlUsd"],
    "bridges": ["volumePrevDay", "currentDayVolume", "tvl", "totalVolume"],
    "hacks": ["amount", "fundsLost", "loss", "defillamaId"],
}


def _utc_ts(value: Any) -> pd.Timestamp:
    ts = pd.to_datetime(value, utc=True)
    if pd.isna(ts):
        raise DefiLlamaSilverError(f"Timestamp invalide: {value!r}")
    return ts


def _date_token_bounds(date_token: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    try:
        start = pd.Timestamp(f"{date_token}-01", tz="UTC")
        end = start + pd.offsets.MonthBegin(1)
        return start, end
    except Exception as exc:
        raise DefiLlamaSilverError(f"date_token invalide {date_token!r}; attendu YYYY-MM") from exc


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


def _clean(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(value).strip().lower()).strip("_")


class DefiLlamaSilverIntegrator:
    """Causal/PIT-aware enrichment of an existing Binance Silver with DefiLlama Bronze.

    This module is intentionally isolated from the main Binance/Macro merge engine.
    It reads an already validated Binance Silver bundle and writes a separate enriched
    bundle, preserving the integrity of the existing pipeline outputs.
    """

    def __init__(
        self,
        *,
        binance_silver_root: str | Path = "data_silver",
        defillama_bronze_root: str | Path = "data_bronze",
        output_root: str | Path = "data_silver_defillama",
    ) -> None:
        self.binance_silver_root = Path(binance_silver_root)
        self.defillama_bronze_root = Path(defillama_bronze_root)
        self.output_root = Path(output_root)

    def _base_silver_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        return self.binance_silver_root / symbol.upper() / interval / year / month / f"silver_merged_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _output_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        return self.output_root / symbol.upper() / interval / year / month / f"silver_defillama_merged_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _load_base_silver(self, symbol: str, interval: str, date_token: str) -> pd.DataFrame:
        path = self._base_silver_path(symbol, interval, date_token)
        if not path.exists():
            raise DefiLlamaSilverError(f"Silver Binance introuvable: {path}")
        df = pd.read_parquet(path)
        if "timestamp" not in df.columns:
            raise DefiLlamaSilverError(f"Silver Binance sans colonne timestamp: {path}")
        df = df.copy()
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        return df.sort_values("timestamp", kind="stable").reset_index(drop=True)

    def _find_bronze_files(self, dataset: str) -> list[Path]:
        root = self.defillama_bronze_root / "defillama" / dataset
        if not root.exists():
            return []
        return sorted(root.glob("*/defillama_*.parquet"))

    def _primary_numeric_columns(self, dataset: str, df: pd.DataFrame) -> list[str]:
        numeric_cols = [c for c in df.columns if c not in _META_COLS and pd.api.types.is_numeric_dtype(df[c])]
        hints = _DATASET_PRIMARY_HINTS.get(dataset, [])
        preferred = [c for c in numeric_cols if c in hints]
        preferred += [c for c in numeric_cols if any(h.lower() in c.lower() for h in hints)]
        rest = [c for c in numeric_cols if c not in preferred]
        return list(dict.fromkeys(preferred + rest))

    def _load_defillama_dataset(
        self,
        dataset: str,
        *,
        request_start: pd.Timestamp,
        request_end: pd.Timestamp,
        availability_mode: str,
        publication_lag: str,
        pit_as_of: pd.Timestamp,
        feature_mode: str = "core",
    ) -> tuple[pd.DataFrame | None, dict[str, Any]]:
        paths = self._find_bronze_files(dataset)
        diagnostics: dict[str, Any] = {"dataset": dataset, "available": False, "files": [str(p) for p in paths]}
        if not paths:
            diagnostics["reason"] = "no bronze parquet found"
            return None, diagnostics
        frames = []
        for path in paths:
            try:
                part = pd.read_parquet(path)
            except Exception as exc:
                raise DefiLlamaSilverError(f"Lecture bronze DefiLlama impossible: {path}: {exc}") from exc
            if not part.empty:
                frames.append(part)
        if not frames:
            diagnostics["reason"] = "empty bronze files"
            return None, diagnostics
        raw = pd.concat(frames, ignore_index=True, sort=False)
        if "timestamp" not in raw.columns:
            diagnostics["reason"] = "missing timestamp"
            return None, diagnostics
        raw = raw.copy()
        raw["timestamp"] = pd.to_datetime(raw["timestamp"], utc=True, errors="coerce")
        raw = raw.loc[raw["timestamp"].notna()].copy()
        if raw.empty:
            diagnostics["reason"] = "all timestamps null"
            return None, diagnostics

        lag = pd.Timedelta(publication_lag or "0s")
        if lag < pd.Timedelta(0):
            raise DefiLlamaSilverError("defillama_publication_lag négatif interdit")
        if availability_mode == "reconstructed_daily":
            # Backtest-friendly mode: reconstructed historical rows are treated as daily
            # observations made available after a conservative lag. The manifest records
            # that this is not true-vintaged PIT.
            raw["dl_effective_available_at"] = raw["timestamp"] + lag
        elif availability_mode == "snapshot_strict":
            if "effective_available_at" in raw.columns:
                raw["dl_effective_available_at"] = pd.to_datetime(raw["effective_available_at"], utc=True, errors="coerce")
            elif "available_at" in raw.columns:
                raw["dl_effective_available_at"] = pd.to_datetime(raw["available_at"], utc=True, errors="coerce") + lag
            else:
                raw["dl_effective_available_at"] = pd.to_datetime(raw.get("fetched_at"), utc=True, errors="coerce") + lag
        else:
            raise DefiLlamaSilverError("availability_mode doit être 'reconstructed_daily' ou 'snapshot_strict'")
        raw = raw.loc[raw["dl_effective_available_at"].notna()].copy()
        raw = raw.loc[(raw["dl_effective_available_at"] <= pit_as_of) & (raw["timestamp"] < request_end)].copy()
        # Keep enough lookback for momentum/rolling features.
        raw = raw.loc[raw["timestamp"] >= request_start - pd.Timedelta(days=45)].copy()
        if raw.empty:
            diagnostics["reason"] = "no rows after time/pit filter"
            return None, diagnostics

        # Avoid double-counting DefiLlama overview endpoints: prefer daily chart rows over
        # protocol snapshots when both are present in the same payload.
        if "series_kind" in raw.columns and (raw["series_kind"] == "totalDataChart").any():
            raw = raw.loc[raw["series_kind"] == "totalDataChart"].copy()

        all_numeric_cols = self._primary_numeric_columns(dataset, raw)
        if not all_numeric_cols:
            # Event-only metadata still gets a count feature.
            raw["event_count"] = 1
            all_numeric_cols = ["event_count"]
        if feature_mode not in {"core", "full"}:
            raise DefiLlamaSilverError("feature_mode doit être 'core' ou 'full'")
        primary = all_numeric_cols[0]
        if feature_mode == "core":
            # Keep the Silver schema scalable by default. Very wide DefiLlama
            # payloads such as protocol_tvl can expose thousands of columns;
            # the default contract exports the primary value + engineered
            # features only. Use full mode for research/debug exploration.
            numeric_cols = [primary]
        else:
            numeric_cols = all_numeric_cols
        agg_map = {col: "sum" for col in numeric_cols}
        grouped = raw.groupby("dl_effective_available_at", as_index=False).agg(agg_map).sort_values("dl_effective_available_at", kind="stable")
        grouped[f"dl_{dataset}_primary_value"] = pd.to_numeric(grouped[primary], errors="coerce")
        grouped[f"dl_{dataset}_primary_momentum_7d"] = grouped[f"dl_{dataset}_primary_value"].pct_change(7)
        grouped[f"dl_{dataset}_primary_momentum_30d"] = grouped[f"dl_{dataset}_primary_value"].pct_change(30)
        if dataset == "hacks":
            grouped[f"dl_{dataset}_event_count"] = grouped.get("event_count", pd.Series([1] * len(grouped))).fillna(1)
            grouped[f"dl_{dataset}_stress_30d"] = grouped[f"dl_{dataset}_primary_value"].rolling(30, min_periods=1).sum()
        if dataset == "protocol_tvl" and primary.lower().endswith("tvl"):
            # Concentration cannot be exact after aggregation unless entity-level TVL exists.
            # Keep a conservative placeholder only when enough same-date entity records exist.
            pass
        rename = {col: f"dl_{dataset}_{_clean(col)}" for col in numeric_cols if col != primary}
        grouped = grouped.rename(columns=rename)
        grouped[f"dl_{dataset}_observation_timestamp"] = grouped["dl_effective_available_at"] - lag if availability_mode == "reconstructed_daily" else grouped["dl_effective_available_at"]
        diagnostics.update({
            "available": True,
            "row_count_raw": int(len(raw)),
            "row_count_grouped": int(len(grouped)),
            "primary_column": primary,
            "numeric_columns": numeric_cols,
            "numeric_columns_total": int(len(all_numeric_cols)),
            "feature_mode": feature_mode,
            "availability_mode": availability_mode,
            "publication_lag": publication_lag,
            "semantics": "backward merge on DefiLlama effective availability; reconstructed_daily is PIT-aware but not true vintage",
        })
        return grouped, diagnostics

    def merge_symbol_period(
        self,
        *,
        symbol: str,
        interval: str,
        date_token: str,
        datasets: Iterable[str],
        overwrite: bool = False,
        tolerance: str = "370D",
        publication_lag: str = "1D",
        availability_mode: str = "reconstructed_daily",
        pit_as_of_time: str | None = None,
        feature_mode: str = "core",
    ) -> DefiLlamaSilverResult:
        started_perf = time.perf_counter()
        symbol = symbol.upper()
        request_start, request_end = _date_token_bounds(date_token)
        pit_as_of = _utc_ts(pit_as_of_time) if pit_as_of_time else request_end
        out_path = self._output_path(symbol, interval, date_token)
        manifest_path = out_path.with_suffix(".manifest.json")
        if out_path.exists() and manifest_path.exists() and not overwrite:
            existing = pd.read_parquet(out_path)
            with manifest_path.open("r", encoding="utf-8") as f:
                manifest = json.load(f)
            return DefiLlamaSilverResult(symbol, interval, date_token, str(out_path), str(manifest_path), int(len(existing)), int(len(existing.columns)), list(manifest.get("defillama_datasets", [])), int(manifest.get("coverage_report", {}).get("negative_age_count", 0)), round(time.perf_counter() - started_perf, 6), True)

        merged = self._load_base_silver(symbol, interval, date_token)
        tolerance_delta = pd.Timedelta(tolerance) if tolerance else None
        diagnostics: dict[str, Any] = {}
        matched_total = 0
        negative_age_count = 0
        active_datasets: list[str] = []
        for dataset in datasets:
            dataset = str(dataset).strip()
            if not dataset:
                continue
            source, diag = self._load_defillama_dataset(
                dataset,
                request_start=request_start,
                request_end=request_end,
                availability_mode=availability_mode,
                publication_lag=publication_lag,
                pit_as_of=pit_as_of,
                feature_mode=feature_mode,
            )
            diagnostics[dataset] = diag
            if source is None or source.empty:
                continue
            right_cols = [c for c in source.columns if c != "dl_effective_available_at"]
            joined = pd.merge_asof(
                merged[["timestamp"]].sort_values("timestamp", kind="stable"),
                source[["dl_effective_available_at"] + right_cols].sort_values("dl_effective_available_at", kind="stable"),
                left_on="timestamp",
                right_on="dl_effective_available_at",
                direction="backward",
                tolerance=tolerance_delta,
            )
            prefix_cols = [c for c in joined.columns if c.startswith(f"dl_{dataset}_")]
            add_cols: dict[str, Any] = {col: joined[col].to_numpy() for col in prefix_cols}
            eff_col = f"dl_{dataset}_effective_available_at"
            add_cols[eff_col] = pd.to_datetime(joined["dl_effective_available_at"], utc=True, errors="coerce")
            add_df = pd.DataFrame(add_cols, index=merged.index)
            age_col = f"dl_{dataset}_availability_age_seconds"
            add_df[age_col] = (merged["timestamp"] - add_df[eff_col]).dt.total_seconds()
            merged = pd.concat([merged, add_df], axis=1).copy()
            neg = int((pd.to_numeric(merged[age_col], errors="coerce") < 0).fillna(False).sum())
            if neg:
                raise DefiLlamaSilverError(f"Merge DefiLlama non causal détecté dataset={dataset}: negative_age={neg}")
            matched = int(merged[eff_col].notna().sum())
            diagnostics[dataset]["matched_rows"] = matched
            diagnostics[dataset]["coverage"] = float(matched / max(len(merged), 1))
            matched_total += matched
            negative_age_count += neg
            active_datasets.append(dataset)

        # Cross-source convenience features when the corresponding source columns exist.
        feature_cols: dict[str, Any] = {}
        if "dl_stablecoins_primary_value" in merged.columns:
            feature_cols["feature_dl_stablecoin_liquidity_7d"] = merged["dl_stablecoins_primary_momentum_7d"]
            feature_cols["feature_dl_stablecoin_liquidity_30d"] = merged["dl_stablecoins_primary_momentum_30d"]
        if "dl_dex_volumes_primary_value" in merged.columns and "quote_asset_volume" in merged.columns:
            feature_cols["feature_dl_dex_to_binance_quote_volume"] = merged["dl_dex_volumes_primary_value"] / pd.to_numeric(merged["quote_asset_volume"], errors="coerce").replace(0, pd.NA)
        if "dl_perp_volumes_primary_value" in merged.columns and "dl_dex_volumes_primary_value" in merged.columns:
            feature_cols["feature_dl_perp_to_dex_volume"] = merged["dl_perp_volumes_primary_value"] / pd.to_numeric(merged["dl_dex_volumes_primary_value"], errors="coerce").replace(0, pd.NA)
        if "dl_fees_revenue_primary_value" in merged.columns and "dl_chain_tvl_primary_value" in merged.columns:
            feature_cols["feature_dl_revenue_to_chain_tvl"] = merged["dl_fees_revenue_primary_value"] / pd.to_numeric(merged["dl_chain_tvl_primary_value"], errors="coerce").replace(0, pd.NA)
        if "dl_yields_primary_value" in merged.columns:
            feature_cols["feature_dl_yield_risk_appetite"] = merged["dl_yields_primary_value"]
        if "dl_bridges_primary_value" in merged.columns:
            feature_cols["feature_dl_bridge_flow_proxy"] = merged["dl_bridges_primary_momentum_7d"]
        if "dl_hacks_stress_30d" in merged.columns:
            feature_cols["feature_dl_hack_stress_30d"] = merged["dl_hacks_stress_30d"]
        feature_cols["_defillama_pit_as_of"] = pit_as_of.isoformat()
        merged = pd.concat([merged, pd.DataFrame(feature_cols, index=merged.index)], axis=1).copy()
        manifest = {
            "storage_layer": "silver_enriched",
            "enrichment_source": "defillama",
            "symbol": symbol,
            "interval": interval,
            "date_token": date_token,
            "output_path": str(out_path),
            "row_count": int(len(merged)),
            "column_count": int(len(merged.columns)),
            "columns": list(merged.columns),
            "timestamp_min": merged["timestamp"].min().isoformat() if not merged.empty else None,
            "timestamp_max": merged["timestamp"].max().isoformat() if not merged.empty else None,
            "base_silver_path": str(self._base_silver_path(symbol, interval, date_token)),
            "defillama_datasets": active_datasets,
            "requested_defillama_datasets": list(datasets),
            "merge_config": {
                "direction": "backward",
                "tolerance": tolerance,
                "publication_lag": publication_lag,
                "availability_mode": availability_mode,
                "feature_mode": feature_mode,
                "pit_as_of": pit_as_of.isoformat(),
                "time_contract": "[start, end)",
            },
            "pit_semantics": {
                "causal_check": "negative availability age must be zero",
                "important_limitation": "DefiLlama free API history is reconstructed/snapshot based, not true vintaged PIT. Use availability_mode=snapshot_strict for strict live snapshot replay; reconstructed_daily is suitable for research with this limitation explicit.",
            },
            "source_diagnostics": diagnostics,
            "coverage_report": {
                "matched_rows_total": int(matched_total),
                "negative_age_count": int(negative_age_count),
            },
            "performance": {
                "stage": "defillama_silver_merge",
                "duration_sec": round(time.perf_counter() - started_perf, 6),
                "reused": False,
                "rows_per_sec": float(len(merged) / max(time.perf_counter() - started_perf, 1e-9)),
            },
            "write_state": "complete",
        }
        _atomic_write_parquet(merged, out_path)
        _atomic_write_json(manifest, manifest_path)
        return DefiLlamaSilverResult(symbol, interval, date_token, str(out_path), str(manifest_path), int(len(merged)), int(len(merged.columns)), active_datasets, int(negative_age_count), round(time.perf_counter() - started_perf, 6), False)
