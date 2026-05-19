from __future__ import annotations

import calendar
import json
import logging
import os
import shutil
import re
import tempfile
import gc
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional

import pandas as pd

try:
    import polars as pl
except ImportError:  # pragma: no cover - dépendance optionnelle
    pl = None

try:
    import psutil
except ImportError:  # pragma: no cover - dépendance optionnelle
    psutil = None


_DATASET_COLUMN_HINTS: dict[str, list[str]] = {
    "klines": [
        "timestamp", "symbol", "open", "high", "low", "close", "volume",
        "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume", "close_time",
    ],
    "markPriceKlines": [
        "timestamp", "symbol", "open", "high", "low", "close", "volume",
        "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume", "close_time",
    ],
    "indexPriceKlines": [
        "timestamp", "symbol", "open", "high", "low", "close", "volume",
        "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume", "close_time",
    ],
    "premiumIndexKlines": [
        "timestamp", "symbol", "open", "high", "low", "close", "volume",
        "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume", "close_time",
    ],
    "metrics": [
        "timestamp", "symbol", "open_interest", "open_interest_value",
        "toptrader_account_long_short_ratio", "toptrader_position_long_short_ratio",
        "global_account_long_short_ratio", "taker_long_short_vol_ratio",
    ],
    "fundingRate": ["timestamp", "symbol", "funding_rate", "mark_price"],
    "aggTrades": ["timestamp", "symbol", "price", "quantity", "notional", "aggressor_side"],
    "bookTicker": ["timestamp", "symbol", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty", "mid_price", "spread", "imbalance"],
    "spotKlines": ["timestamp", "symbol", "close_time", "open", "high", "low", "close", "volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"],
    "liquidationSnapshotBars": ["timestamp", "liq_event_count_total", "liq_event_count_perp", "liq_event_count_delivery", "liq_notional_total", "liq_notional_perp", "liq_notional_delivery", "liq_buy_count", "liq_sell_count", "liq_distinct_contracts", "liq_perp_notional_ratio", "liq_perp_event_ratio", "liq_snapshot_available"],
    "PERPliquidationSnapshotBars": ["timestamp", "liq_event_count_total", "liq_notional_total", "liq_buy_count", "liq_sell_count", "liq_snapshot_loaded", "liq_bar_has_events", "liq_snapshot_available", "liq_zero_activity_flag", "liq_quality_flag", "liq_dedup_ratio"],
    "macroFRED": ["timestamp", "series_id", "value", "published_at", "available_at", "vintage_date", "realtime_start", "realtime_end", "source", "availability_policy", "availability_quality", "revision_policy", "revision_index", "is_initial_release", "is_revision"],
    "macroALFRED": ["timestamp", "series_id", "value", "published_at", "available_at", "vintage_date", "realtime_start", "realtime_end", "source", "availability_policy", "availability_quality", "revision_policy", "revision_index", "is_initial_release", "is_revision"],
}

from meta_data_factory.normalization.bookticker_bars import BookTickerBarsConfig, build_bookticker_bars, _finalize_bookticker_bars
from meta_data_factory.pit import PITConfig, parse_optional_timestamp, prepare_pit_source
from meta_data_factory.qa_policy import build_policy, evaluate_policy
from meta_data_factory.utils.locking import locked_path
from meta_data_factory.validation.silver_qa import SilverQAReport, run_silver_qa

logger = logging.getLogger(__name__)


class SilverMergeError(Exception):
    pass


@dataclass(frozen=True)
class SilverMergeResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    qa_passed: bool
    qa_issue_count: int

    def to_dict(self) -> dict:
        return asdict(self)


class SilverMergeEngine:
    def __init__(
        self,
        bronze_root: str | Path = "data/bronze/binance",
        silver_root: str | Path = "data/silver/binance",
        *,
        parquet_engine: str = "auto",
        aggtrades_engine: str = "auto",
    ) -> None:
        self.bronze_root = Path(bronze_root)
        self.silver_root = Path(silver_root)
        self.silver_root.mkdir(parents=True, exist_ok=True)
        self.parquet_engine = parquet_engine
        self.aggtrades_engine = aggtrades_engine
        self.max_memory_percent = float(os.getenv("MDF_MAX_MEMORY_PERCENT", "88"))

    def _memory_snapshot(self) -> dict[str, Any]:
        if psutil is None:
            return {"available": False}
        try:
            proc = psutil.Process(os.getpid())
            mem = psutil.virtual_memory()
            return {
                "available": True,
                "process_rss_mb": round(proc.memory_info().rss / (1024 * 1024), 1),
                "system_used_percent": round(float(mem.percent), 1),
                "system_available_mb": round(float(mem.available) / (1024 * 1024), 1),
            }
        except Exception as exc:  # pragma: no cover - best effort diagnostics
            return {"available": False, "error": str(exc)}

    def _log_memory(self, label: str) -> None:
        snap = self._memory_snapshot()
        if snap.get("available"):
            logger.info(
                "MEMORY %s: process_rss_mb=%s system_used_percent=%s system_available_mb=%s",
                label,
                snap.get("process_rss_mb"),
                snap.get("system_used_percent"),
                snap.get("system_available_mb"),
            )

    def _validated_memory_threshold(self) -> float | None:
        """Return the active memory threshold, or None when the guard is disabled.

        Sprint 45 contract:
        - 0 or None disables the memory guard.
        - values in ]0, 100] are accepted.
        - negative values and values above 100 are configuration errors.
        """
        if self.max_memory_percent is None:
            return None
        try:
            threshold = float(self.max_memory_percent)
        except Exception as exc:
            raise SilverMergeError(
                f"max_memory_percent invalide: {self.max_memory_percent!r}. "
                "Utilise une valeur entre 0 et 100, avec 0 pour désactiver."
            ) from exc
        if threshold == 0:
            return None
        if threshold < 0 or threshold > 100:
            raise SilverMergeError(
                f"max_memory_percent invalide: {threshold}. "
                "Utilise une valeur entre 0 et 100, avec 0 pour désactiver."
            )
        return threshold

    def _memory_guard(self, label: str) -> None:
        threshold = self._validated_memory_threshold()
        if threshold is None:
            return
        snap = self._memory_snapshot()
        if not snap.get("available"):
            return
        used = float(snap.get("system_used_percent") or 0.0)
        if used >= threshold:
            raise SilverMergeError(
                f"Pression mémoire trop élevée avant {label}: system_used_percent={used:.1f}% >= "
                f"MDF_MAX_MEMORY_PERCENT={threshold:.1f}%. Run arrêté proprement pour éviter un crash machine."
            )



    def _normalize_requested_datasets(self, requested_datasets: list[str] | tuple[str, ...] | set[str] | None) -> set[str] | None:
        """Normalize explicit Silver dataset gating.

        None preserves historical behaviour for low-level/backward-compatible calls.
        A non-empty set is strict: residual Bronze partitions are invisible unless
        their dataset was explicitly requested by the caller. klines is always
        required as the base frame.
        """
        if requested_datasets is None:
            return None
        aliases = {
            "perpliquidationsnapshot": "PERPliquidationSnapshotBars",
            "perpliquidationsnapshotbars": "PERPliquidationSnapshotBars",
            "liquidationsnapshot": "liquidationSnapshotBars",
            "liquidationsnapshotbars": "liquidationSnapshotBars",
            "macrofred": "macroFRED",
            "macroalfred": "macroALFRED",
            "macro": "macro",
        }
        out: set[str] = {"klines"}
        for ds in requested_datasets:
            key = str(ds).strip()
            if not key:
                continue
            out.add(aliases.get(key.lower(), key))
        return out

    def _dataset_requested(self, dataset: str, requested_dataset_set: set[str] | None) -> bool:
        if requested_dataset_set is None:
            return True
        if dataset in requested_dataset_set:
            return True
        if dataset in {"macroFRED", "macroALFRED"} and "macro" in requested_dataset_set:
            return True
        return False

    def _infer_snapshot_asset_root(self, symbol: str) -> Optional[str]:
        symbol = str(symbol).upper()
        if symbol.endswith("USDT") and len(symbol) > 4:
            return f"{symbol[:-4]}USD"
        if symbol.endswith("BUSD") and len(symbol) > 4:
            return f"{symbol[:-4]}USD"
        return None

    def _rename_snapshot_bars(self, df: pd.DataFrame, *, prefix: str) -> pd.DataFrame:
        """Normalize liquidation snapshot bars to the Silver column namespace.

        The CM snapshot materializer normally produces generic bar columns
        (``liq_event_count_total``). Some intermediate builds can already
        contain prefixed columns (``liq_perp_event_count``). This normalizer
        accepts both forms.
        """
        work = df.copy()
        if "liq_bar_has_events" not in work.columns and "liq_snapshot_available" in work.columns:
            work["liq_bar_has_events"] = pd.to_numeric(work["liq_snapshot_available"], errors="coerce").fillna(0)
        if "liq_snapshot_loaded" not in work.columns:
            work["liq_snapshot_loaded"] = 1

        rename_map = {
            "liq_event_count_total": f"{prefix}_event_count",
            "liq_notional_total": f"{prefix}_notional",
            "liq_buy_count": f"{prefix}_buy_count",
            "liq_sell_count": f"{prefix}_sell_count",
            "liq_bar_has_events": f"{prefix}_available",
            "liq_snapshot_loaded": f"{prefix}_loaded",
            "liq_zero_activity_flag": f"{prefix}_zero_activity_flag",
            "liq_quality_flag": f"{prefix}_quality_flag",
            "liq_dedup_ratio": f"{prefix}_dedup_ratio",
            "liq_distinct_contracts": f"{prefix}_distinct_contracts",
            "liq_bar_open_time": f"{prefix}_bar_open_time",
            "liq_bar_close_time": f"{prefix}_bar_close_time",
            "liq_published_at": f"{prefix}_published_at",
            "liq_event_count_perp": f"{prefix}_event_count_perp_raw",
            "liq_event_count_delivery": f"{prefix}_event_count_delivery_raw",
            "liq_notional_perp": f"{prefix}_notional_perp_raw",
            "liq_notional_delivery": f"{prefix}_notional_delivery_raw",
            "liq_perp_notional_ratio": f"{prefix}_perp_notional_ratio_raw",
            "liq_perp_event_ratio": f"{prefix}_perp_event_ratio_raw",
        }

        normalized_cols = [
            f"{prefix}_event_count", f"{prefix}_notional", f"{prefix}_buy_count",
            f"{prefix}_sell_count", f"{prefix}_available", f"{prefix}_loaded",
            f"{prefix}_zero_activity_flag", f"{prefix}_quality_flag",
            f"{prefix}_dedup_ratio", f"{prefix}_distinct_contracts",
            f"{prefix}_bar_open_time", f"{prefix}_bar_close_time", f"{prefix}_published_at",
        ]
        for col in normalized_cols:
            if col in work.columns:
                rename_map[col] = col

        keep_cols = ["timestamp", "symbol"] + [c for c in rename_map if c in work.columns]
        out = work.loc[:, [c for c in keep_cols if c in work.columns]].rename(columns=rename_map).reset_index(drop=True)
        return out.loc[:, ~out.columns.duplicated()].copy()

    def _load_optional_snapshot_bars(self, dataset: str, asset_root: str, target_symbol: str, interval: str, date_token: str, request_start: pd.Timestamp, request_end: pd.Timestamp, *, prefix: str) -> Optional[pd.DataFrame]:
        df = self._load_partitioned_dataset(dataset, asset_root, interval, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        df = df.copy()
        df["symbol"] = target_symbol.upper()
        return self._rename_snapshot_bars(df, prefix=prefix)

    def _apply_liquidation_fusion_features(self, merged: pd.DataFrame) -> pd.DataFrame:
        out = merged.copy()
        if "liq_all_buy_count" in out.columns and "liq_all_sell_count" in out.columns:
            denom = (out["liq_all_buy_count"] + out["liq_all_sell_count"]).replace(0, pd.NA)
            out["liq_all_side_imbalance"] = (out["liq_all_buy_count"] - out["liq_all_sell_count"]) / denom
        if "liq_perp_buy_count" in out.columns and "liq_perp_sell_count" in out.columns:
            denom = (out["liq_perp_buy_count"] + out["liq_perp_sell_count"]).replace(0, pd.NA)
            out["liq_perp_side_imbalance"] = (out["liq_perp_buy_count"] - out["liq_perp_sell_count"]) / denom
        if "liq_all_event_count" in out.columns and "liq_perp_event_count" in out.columns:
            out["liq_delivery_event_count"] = out["liq_all_event_count"] - out["liq_perp_event_count"]
            out["liq_perp_share_of_all_events"] = out["liq_perp_event_count"] / out["liq_all_event_count"].replace(0, pd.NA)
            out["liq_delivery_share_of_all_events"] = out["liq_delivery_event_count"] / out["liq_all_event_count"].replace(0, pd.NA)
        elif "liq_all_event_count_perp_raw" in out.columns and "liq_all_event_count_delivery_raw" in out.columns:
            out["liq_perp_event_count"] = out["liq_all_event_count_perp_raw"]
            out["liq_delivery_event_count"] = out["liq_all_event_count_delivery_raw"]
            out["liq_perp_share_of_all_events"] = out["liq_perp_event_count"] / out["liq_all_event_count"].replace(0, pd.NA)
            out["liq_delivery_share_of_all_events"] = out["liq_delivery_event_count"] / out["liq_all_event_count"].replace(0, pd.NA)
        if "liq_all_notional" in out.columns and "liq_perp_notional" in out.columns:
            out["liq_delivery_notional"] = out["liq_all_notional"] - out["liq_perp_notional"]
            out["liq_perp_share_of_all_notional"] = out["liq_perp_notional"] / out["liq_all_notional"].replace(0, pd.NA)
            out["liq_delivery_share_of_all_notional"] = out["liq_delivery_notional"] / out["liq_all_notional"].replace(0, pd.NA)
        elif "liq_all_notional_perp_raw" in out.columns and "liq_all_notional_delivery_raw" in out.columns:
            out["liq_perp_notional"] = out["liq_all_notional_perp_raw"]
            out["liq_delivery_notional"] = out["liq_all_notional_delivery_raw"]
            out["liq_perp_share_of_all_notional"] = out["liq_perp_notional"] / out["liq_all_notional"].replace(0, pd.NA)
            out["liq_delivery_share_of_all_notional"] = out["liq_delivery_notional"] / out["liq_all_notional"].replace(0, pd.NA)
        if "liq_all_available" in out.columns or "liq_perp_available" in out.columns:
            all_loaded_raw = out["liq_all_loaded"] if "liq_all_loaded" in out.columns else (out["liq_all_available"] if "liq_all_available" in out.columns else pd.Series(0, index=out.index))
            perp_loaded_raw = out["liq_perp_loaded"] if "liq_perp_loaded" in out.columns else (out["liq_perp_available"] if "liq_perp_available" in out.columns else pd.Series(0, index=out.index))
            all_loaded = pd.to_numeric(all_loaded_raw, errors="coerce").fillna(0)
            perp_loaded = pd.to_numeric(perp_loaded_raw, errors="coerce").fillna(0)
            out["liq_snapshot_any_available"] = ((all_loaded > 0) | (perp_loaded > 0)).astype("Int64")
        if "liq_delivery_event_count" in out.columns:
            out["liq_delivery_activity_flag"] = (pd.to_numeric(out["liq_delivery_event_count"], errors="coerce").fillna(0) > 0).astype("Int64")
        return out

    def _wants_polars(self, engine: str) -> bool:
        if engine not in {"auto", "pandas", "polars"}:
            raise SilverMergeError(f"Engine invalide: {engine}")
        if engine in {"auto", "pandas"}:
            return False
        return pl is not None

    def merge_symbol_period(
        self,
        symbol: str,
        interval: str,
        date_token: str,
        overwrite: bool = False,
        metrics_tolerance: str = "6h",
        funding_tolerance: str = "12h",
        fail_on_qa_error: bool = True,
        qa_min_rows: int = 10,
        qa_base_null_threshold_error: float = 0.01,
        qa_derived_null_threshold_warning: float = 0.25,
        qa_metrics_coverage_warning: float = 0.50,
        qa_funding_coverage_warning: float = 0.20,
        qa_policy_name: str | None = None,
        pit_as_of_time: str | None = None,
        metrics_publication_lag: str = "0s",
        funding_publication_lag: str = "0s",
        snapshot_asset_root: str | None = None,
        macro_series: list[str] | None = None,
        macro_tolerance: str = "370D",
        macro_dataset: str = "auto",
        macro_publication_lag: str = "1D",
        strict_feature_availability: bool = False,
        bar_publication_lag: str = "0s",
        requested_datasets: list[str] | tuple[str, ...] | set[str] | None = None,
    ) -> SilverMergeResult:
        symbol = symbol.upper()
        requested_dataset_set = self._normalize_requested_datasets(requested_datasets)

        request_start, request_end = self._date_token_bounds(date_token)
        pit_config = PITConfig(enabled=True, as_of_time=pit_as_of_time, metrics_publication_lag=metrics_publication_lag, funding_publication_lag=funding_publication_lag)
        pit_as_of = parse_optional_timestamp(pit_as_of_time) or request_end
        bar_lag_delta = pd.Timedelta(bar_publication_lag or "0s")
        if bar_lag_delta < pd.Timedelta(0):
            raise SilverMergeError("bar_publication_lag négatif interdit en mode disponibilité stricte")


        base = self._load_required_klines("klines", symbol, interval, date_token, request_start, request_end)
        mark = self._load_optional_klines_like("markPriceKlines", symbol, interval, date_token, "mark", request_start, request_end) if self._dataset_requested("markPriceKlines", requested_dataset_set) else None
        index = self._load_optional_klines_like("indexPriceKlines", symbol, interval, date_token, "index", request_start, request_end) if self._dataset_requested("indexPriceKlines", requested_dataset_set) else None
        premium = self._load_optional_klines_like("premiumIndexKlines", symbol, interval, date_token, "premium", request_start, request_end) if self._dataset_requested("premiumIndexKlines", requested_dataset_set) else None
        spot = self._load_optional_klines_like("spotKlines", symbol, interval, date_token, "spot", request_start, request_end) if self._dataset_requested("spotKlines", requested_dataset_set) else None
        metrics = self._load_optional_metrics(symbol, date_token, request_start, request_end) if self._dataset_requested("metrics", requested_dataset_set) else None
        funding = self._load_optional_funding(symbol, date_token, request_start, request_end) if self._dataset_requested("fundingRate", requested_dataset_set) else None
        aggtrades = self._load_optional_aggtrades(symbol, date_token, interval, request_start, request_end) if self._dataset_requested("aggTrades", requested_dataset_set) else None
        bookticker = self._load_optional_bookticker(symbol, date_token, interval, request_start, request_end) if self._dataset_requested("bookTicker", requested_dataset_set) else None
        snapshot_root = snapshot_asset_root or self._infer_snapshot_asset_root(symbol)
        liq_all = self._load_optional_snapshot_bars(
            "liquidationSnapshotBars", snapshot_root, symbol, interval, date_token, request_start, request_end, prefix="liq_all"
        ) if snapshot_root and self._dataset_requested("liquidationSnapshotBars", requested_dataset_set) else None
        liq_perp = self._load_optional_snapshot_bars(
            "PERPliquidationSnapshotBars", snapshot_root, symbol, interval, date_token, request_start, request_end, prefix="liq_perp"
        ) if snapshot_root and self._dataset_requested("PERPliquidationSnapshotBars", requested_dataset_set) else None
        macro = self._load_optional_macro_vintages(date_token, request_start, request_end, macro_series, macro_dataset) if (macro_series or self._dataset_requested("macro", requested_dataset_set)) else None

        merged = self._build_base_frame(
            base,
            strict_feature_availability=strict_feature_availability,
            bar_publication_lag=bar_publication_lag,
        )
        if mark is not None and not mark.empty:
            merged, diagnostics_mark = self._merge_bar_source(merged, mark, source_name="mark", strict_feature_availability=strict_feature_availability, bar_publication_lag=bar_publication_lag)
        if index is not None and not index.empty:
            merged, diagnostics_index = self._merge_bar_source(merged, index, source_name="index", strict_feature_availability=strict_feature_availability, bar_publication_lag=bar_publication_lag)
        if premium is not None and not premium.empty:
            merged, diagnostics_premium = self._merge_bar_source(merged, premium, source_name="premium", strict_feature_availability=strict_feature_availability, bar_publication_lag=bar_publication_lag)
        if aggtrades is not None and not aggtrades.empty:
            merged, diagnostics_agg = self._merge_bar_source(merged, aggtrades, source_name="aggtrades", strict_feature_availability=strict_feature_availability, bar_publication_lag=bar_publication_lag)
            if int(diagnostics_agg.get("matched_rows", 0) or 0) == 0:
                rescue = self._merge_event_bar_source_by_order_rescue_unconditional(merged, aggtrades, source_name="aggtrades")
                if rescue is not None:
                    merged, diagnostics_agg = rescue
        if bookticker is not None and not bookticker.empty:
            merged, diagnostics_book = self._merge_bar_source(merged, bookticker, source_name="bookticker", strict_feature_availability=strict_feature_availability, bar_publication_lag=bar_publication_lag)
            if int(diagnostics_book.get("matched_rows", 0) or 0) == 0:
                rescue = self._merge_event_bar_source_by_order_rescue_unconditional(merged, bookticker, source_name="bookticker")
                if rescue is not None:
                    merged, diagnostics_book = rescue
        if liq_all is not None and not liq_all.empty:
            merged = self._merge_snapshot_bar_source(merged, liq_all, source_name="liq_all")
        if liq_perp is not None and not liq_perp.empty:
            merged = self._merge_snapshot_bar_source(merged, liq_perp, source_name="liq_perp")

        diagnostics: dict[str, Any] = {
            "feature_availability": {
                "strict_feature_availability": bool(strict_feature_availability),
                "bar_publication_lag": bar_publication_lag,
                "row_timestamp_semantics": "decision/feature_available_at" if strict_feature_availability else "bar_open_time",
            }
        }
        for _name, _value in {
            "mark": locals().get("diagnostics_mark"),
            "index": locals().get("diagnostics_index"),
            "premium": locals().get("diagnostics_premium"),
            "aggtrades": locals().get("diagnostics_agg"),
            "bookticker": locals().get("diagnostics_book"),
        }.items():
            if _value is not None:
                diagnostics[_name] = _value

        if (
            self._dataset_requested("aggTrades", requested_dataset_set)
            and aggtrades is not None
            and not aggtrades.empty
            and int(diagnostics.get("aggtrades", {}).get("matched_rows", 0) or 0) == 0
        ):
            raise SilverMergeError(
                "aggTrades Bronze chargé mais 0 ligne mergée dans Silver: "
                "probable désalignement timestamp/fenêtre/intervalle. "
                "Run arrêté pour éviter un silent drop avec agg_trade_count=0 partout."
            )
        if spot is not None and not spot.empty:
            merged, diagnostics["spot"] = self._merge_asof_causal(
                merged,
                spot,
                metrics_tolerance,
                source_name="spot",
                expected_symbol=symbol,
                publication_lag="0s",
                pit_as_of=pit_as_of,
            )
        else:
            diagnostics["spot"] = {
                "matched_rows": 0,
                "available": False,
                "reason": "spot dataset missing or empty",
            }

        if metrics is not None and not metrics.empty:
            merged, diagnostics["metrics"] = self._merge_asof_causal(
                merged,
                metrics,
                metrics_tolerance,
                source_name="metrics",
                expected_symbol=symbol,
                publication_lag=metrics_publication_lag,
                pit_as_of=pit_as_of,
            )
        if funding is not None and not funding.empty:
            merged, diagnostics["funding"] = self._merge_asof_causal(
                merged,
                funding,
                funding_tolerance,
                source_name="funding",
                expected_symbol=symbol,
                publication_lag=funding_publication_lag,
                pit_as_of=pit_as_of,
            )
        if macro is not None and not macro.empty:
            merged, diagnostics["macro"] = self._merge_macro_fred_causal(
                merged,
                macro,
                macro_tolerance,
                pit_as_of=pit_as_of,
                publication_lag=macro_publication_lag,
            )
        else:
            diagnostics["macro"] = {"matched_rows": 0, "available": False, "reason": "macro dataset missing or empty"}

        merged = self._finalize_merged_frame(merged, symbol, interval)
        merged = self._apply_liquidation_fusion_features(merged)
        # Sprint 44.4 hotfix2: enforce aggTrades additivity on the final
        # post-merge frame, just before strict silver QA. The optimized Polars
        # path can materialize nullable numeric columns differently after asof
        # joins; QA must remain strict, so we normalize the final frame rather
        # than relaxing the validator.
        merged = self._enforce_aggtrades_additivity(merged)
        logger.info("Silver merge assemblé pour %s %s %s: rows=%s cols=%s", symbol, interval, date_token, len(merged), len(merged.columns))
        merged["_pit_as_of"] = pit_as_of.isoformat()

        qa_report = run_silver_qa(
            df=merged,
            min_rows=qa_min_rows,
            base_null_threshold_error=qa_base_null_threshold_error,
            derived_null_threshold_warning=qa_derived_null_threshold_warning,
            metrics_coverage_warning=qa_metrics_coverage_warning,
            funding_coverage_warning=qa_funding_coverage_warning,
            metrics_max_age_warning_seconds=self._tolerance_to_seconds(metrics_tolerance),
            funding_max_age_warning_seconds=self._tolerance_to_seconds(funding_tolerance),
        )
        qa_policy = build_policy(name=qa_policy_name, fail_on_qa_error=fail_on_qa_error)
        qa_decision = evaluate_policy(qa_report.issues, qa_policy)
        if not qa_decision.passed:
            raise SilverMergeError(
                f"Silver QA échouée pour {symbol} {interval} {date_token}: policy={qa_policy.name} blocking={qa_decision.blocking_codes}"
            )

        output_path = self._output_path(symbol, interval, date_token)
        manifest_path = output_path.with_suffix(".manifest.json")
        with locked_path(output_path, timeout_seconds=60.0, stale_after_seconds=300.0):
            self._validate_target_bundle_state(output_path=output_path, manifest_path=manifest_path, overwrite=overwrite)
            source_presence = {
                "requested_datasets_gating": sorted(requested_dataset_set) if requested_dataset_set is not None else None,
                "strict_requested_datasets_gating": requested_dataset_set is not None,
                "klines": True,
                "markPriceKlines": mark is not None and not mark.empty,
                "indexPriceKlines": index is not None and not index.empty,
                "premiumIndexKlines": premium is not None and not premium.empty,
                "spotKlines": spot is not None and not spot.empty,
                "aggTrades": aggtrades is not None and not aggtrades.empty,
                "bookTicker_loaded": bookticker is not None and not bookticker.empty,
                "bookTicker_merged": bookticker is not None and not bookticker.empty,
                "liquidationSnapshotBars": liq_all is not None and not liq_all.empty,
                "PERPliquidationSnapshotBars": liq_perp is not None and not liq_perp.empty,
                "metrics": metrics is not None and not metrics.empty,
                "fundingRate": funding is not None and not funding.empty,
                "macroFRED": macro is not None and not macro.empty and "macroFRED" in set(macro.get("_macro_dataset", [])),
                "macroALFRED": macro is not None and not macro.empty and "macroALFRED" in set(macro.get("_macro_dataset", [])),
                "macro": macro is not None and not macro.empty,
            }
            manifest = self._build_manifest(
                df=merged,
                symbol=symbol,
                interval=interval,
                date_token=date_token,
                output_path=output_path,
                qa_report=qa_report,
                metrics_tolerance=metrics_tolerance,
                funding_tolerance=funding_tolerance,
                source_presence=source_presence,
                qa_policy=qa_policy.name,
                qa_decision=qa_decision.to_dict(),
                pit_config=pit_config.to_dict(),
                source_diagnostics=diagnostics,
                strict_feature_availability=strict_feature_availability,
                bar_publication_lag=bar_publication_lag,
            )
            self._atomic_write_bundle(merged, manifest, output_path, manifest_path)

        return SilverMergeResult(
            symbol=symbol,
            interval=interval,
            date_token=date_token,
            output_path=str(output_path),
            manifest_path=str(manifest_path),
            row_count=int(len(merged)),
            column_count=int(len(merged.columns)),
            qa_passed=qa_report.passed,
            qa_issue_count=len(qa_report.issues),
        )

    def _build_base_frame(self, base: pd.DataFrame, *, strict_feature_availability: bool = False, bar_publication_lag: str = "0s") -> pd.DataFrame:
        required = ["timestamp", "symbol", "open", "high", "low", "close"]
        missing = [c for c in required if c not in base.columns]
        if missing:
            raise SilverMergeError(f"Colonnes requises absentes dans la base klines: {missing}")

        out = self._normalize_timeseries_frame(base, source_name="Base klines", expected_symbol=None)
        symbols = sorted(out["symbol"].dropna().unique().tolist())
        if not symbols:
            raise SilverMergeError("Base klines: aucune valeur symbol exploitable")
        if len(symbols) != 1:
            raise SilverMergeError(f"Base klines: mono-symbol attendu, trouvé {symbols}")

        dup_mask = out.duplicated(subset=["symbol", "timestamp"], keep=False)
        dup_count = int(dup_mask.sum())
        if dup_count > 0:
            sample = out.loc[dup_mask, ["symbol", "timestamp"]].head(10).astype(str).to_dict(orient="records")
            raise SilverMergeError(f"Base klines: doublons temporels détectés avant merge (count={dup_count}, sample={sample})")

        out = self._attach_bar_availability_columns(
            out,
            source_name="base",
            close_time_col="close_time" if "close_time" in out.columns else None,
            publication_lag=bar_publication_lag,
        )
        out["decision_timestamp"] = out["feature_available_at"] if strict_feature_availability else out["bar_open_time"]
        out["_strict_feature_availability"] = bool(strict_feature_availability)
        if strict_feature_availability:
            out["timestamp"] = out["decision_timestamp"]
            out = out.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        return out

    def _load_required_klines(self, dataset: str, symbol: str, interval: str, date_token: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> pd.DataFrame:
        df = self._load_partitioned_dataset(dataset, symbol, interval, date_token, request_start, request_end, required=True)
        if df is None or df.empty:
            raise SilverMergeError(f"Base klines introuvable pour {dataset} {symbol} {interval} {date_token}")
        return df

    def _load_optional_klines_like(self, dataset: str, symbol: str, interval: str, date_token: str, prefix: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        df = self._load_partitioned_dataset(dataset, symbol, interval, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        rename_map = {}
        for col in ["open", "high", "low", "close", "volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume", "close_time"]:
            if col in df.columns:
                rename_map[col] = f"{prefix}_{col}"
        if "timestamp" in df.columns:
            rename_map["timestamp"] = "timestamp"
        if "symbol" in df.columns:
            rename_map["symbol"] = "symbol"
        df = df.rename(columns=rename_map)
        keep_cols = ["timestamp", "symbol"] + [v for _, v in rename_map.items() if v not in {"timestamp", "symbol"}]
        keep_cols = [c for c in keep_cols if c in df.columns]
        return df.loc[:, keep_cols].reset_index(drop=True)

    def _load_optional_metrics(self, symbol: str, date_token: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        df = self._load_partitioned_dataset("metrics", symbol, None, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        cols = ["timestamp", "symbol", "open_interest", "open_interest_value", "toptrader_account_long_short_ratio", "toptrader_position_long_short_ratio", "global_account_long_short_ratio", "taker_long_short_vol_ratio"]
        keep = [c for c in cols if c in df.columns]
        return df.loc[:, keep].reset_index(drop=True)

    def _load_optional_funding(self, symbol: str, date_token: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        df = self._load_partitioned_dataset("fundingRate", symbol, None, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        cols = ["timestamp", "symbol", "funding_rate", "mark_price"]
        keep = [c for c in cols if c in df.columns]
        return df.loc[:, keep].reset_index(drop=True)

    def _load_optional_macro_vintages(self, date_token: str, request_start: pd.Timestamp, request_end: pd.Timestamp, macro_series: list[str] | None, macro_dataset: str = "auto") -> Optional[pd.DataFrame]:
        wanted_raw = (macro_dataset or "auto").strip()
        dataset_aliases = {"auto": "auto", "macroalfred": "macroALFRED", "macrofred": "macroFRED"}
        wanted_dataset = dataset_aliases.get(wanted_raw.lower())
        if wanted_dataset is None:
            raise SilverMergeError(f"macro_dataset invalide: {macro_dataset}")
        candidates = ["macroALFRED", "macroFRED"] if wanted_dataset == "auto" else [wanted_dataset]
        frames_all: list[pd.DataFrame] = []
        for dataset_priority, candidate in enumerate(candidates):
            paths = self._candidate_partition_paths(candidate, "GLOBAL", None, date_token)
            if not paths:
                continue
            requested_columns = self._projected_columns_for_dataset(candidate)
            frames: list[pd.DataFrame] = []
            for partition_priority, path in paths:
                part = self._read_partition_with_projection(path, requested_columns)
                if part is None or part.empty:
                    continue
                part["_source_priority"] = partition_priority
                part["_macro_dataset"] = candidate
                # En mode multi-source/auto, ALFRED doit gagner en cas de chevauchement
                # exact de série/vintage/date, car il porte les vintages révisés.
                part["_dataset_priority"] = dataset_priority
                frames.append(part)
            if frames:
                frames_all.append(pd.concat(frames, ignore_index=True, sort=False))
                if wanted_dataset != "auto":
                    break
        if not frames_all:
            return None
        df = pd.concat(frames_all, ignore_index=True, sort=False)
        if df.empty:
            return None
        required = ["timestamp", "series_id", "value", "published_at"]
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise SilverMergeError(f"Colonnes macro vintages manquantes: {missing}")
        macro_cols = [
            "timestamp", "series_id", "value", "published_at", "available_at", "vintage_date",
            "realtime_start", "realtime_end", "source", "availability_policy", "availability_quality",
            "revision_policy", "revision_index", "is_initial_release", "is_revision",
            "_macro_dataset", "_source_priority", "_dataset_priority",
        ]
        out = df.loc[:, [c for c in macro_cols if c in df.columns]].copy()
        out["series_id"] = out["series_id"].astype("string").str.upper()
        if macro_series:
            wanted = {s.upper() for s in macro_series}
            out = out.loc[out["series_id"].isin(wanted)].copy()
        if out.empty:
            return None
        out["timestamp"] = self._coerce_timestamp_ns_utc(out["timestamp"])
        out["published_at"] = self._coerce_timestamp_ns_utc(out["published_at"])
        if "available_at" not in out.columns:
            out["available_at"] = out["published_at"]
        else:
            out["available_at"] = self._coerce_timestamp_ns_utc(out["available_at"])
            out["available_at"] = out["available_at"].fillna(out["published_at"])
        if "vintage_date" not in out.columns:
            out["vintage_date"] = out["published_at"]
        else:
            out["vintage_date"] = self._coerce_timestamp_ns_utc(out["vintage_date"]).fillna(out["published_at"])
        out["value"] = pd.to_numeric(out["value"], errors="coerce")
        # Never let an empty ALFRED/FRED observation override the previous known
        # value during merge_asof. Blank wide-vintage cells mean “not yet known”,
        # not a valid macro state.
        out = out.loc[out["timestamp"].notna() & out["published_at"].notna() & out["available_at"].notna() & out["value"].notna()].copy()
        # Macro observations are indexed by observation_date, but PIT availability is driven
        # by published_at/realtime_start. Do not drop old observations simply because their
        # observation date is outside the crypto month; an old GDP/CPI value can still be
        # the correct value known during the current trading period.
        out = out.loc[(out["available_at"] <= request_end) & (out["timestamp"] <= request_end)].copy()
        sort_cols = [c for c in ["series_id", "timestamp", "published_at", "_dataset_priority", "_source_priority"] if c in out.columns]
        if sort_cols:
            out = out.sort_values(sort_cols, kind="stable")
            # Keep the last partition among equal facts, but keep source datasets distinct
            # unless they collide on the exact same fact. ALFRED/FRED are normally routed
            # to disjoint series; this is just defensive.
            out = out.drop_duplicates(subset=["series_id", "timestamp", "published_at"], keep="first")
        out = out.drop(columns=["_source_priority", "_dataset_priority"], errors="ignore")
        return out.sort_values(["series_id", "available_at", "published_at", "timestamp"], kind="stable").reset_index(drop=True)

    def _merge_macro_fred_causal(self, left: pd.DataFrame, macro: pd.DataFrame, tolerance: Optional[str], *, pit_as_of: pd.Timestamp | None, publication_lag: str = "1D") -> tuple[pd.DataFrame, dict[str, Any]]:
        loaded_macro_dataset = "macro"
        if "_macro_dataset" in macro.columns and not macro.get("_macro_dataset").dropna().empty:
            datasets = sorted(set(str(x) for x in macro.get("_macro_dataset").dropna().unique().tolist()))
            loaded_macro_dataset = "+".join(datasets)
        left_sorted = self._normalize_timeseries_frame(left, source_name=f"Source left/{loaded_macro_dataset}", expected_symbol=None)
        right = macro.copy()
        right["published_at"] = self._coerce_timestamp_ns_utc(right["published_at"])
        if "available_at" not in right.columns:
            right["available_at"] = right["published_at"]
        else:
            right["available_at"] = self._coerce_timestamp_ns_utc(right["available_at"]).fillna(right["published_at"])
        right["timestamp"] = self._coerce_timestamp_ns_utc(right["timestamp"])
        right["value"] = pd.to_numeric(right["value"], errors="coerce")
        # Defensive PIT rule: null macro rows are not observations. They mostly
        # come from blank cells in ALFRED wide vintages and must never mask the
        # previous known value at the same vintage date.
        right = right.loc[right["timestamp"].notna() & right["published_at"].notna() & right["available_at"].notna() & right["value"].notna()].copy()
        lag_delta = pd.Timedelta(publication_lag or "0s")
        if lag_delta < pd.Timedelta(0):
            raise SilverMergeError(f"macro publication_lag négatif interdit: {publication_lag}")
        right["effective_available_at"] = right["available_at"] + lag_delta
        if pit_as_of is not None:
            right = right.loc[right["effective_available_at"] <= pit_as_of].copy()
        if right.empty:
            return left_sorted, {"source_name": loaded_macro_dataset, "dataset": loaded_macro_dataset, "matched_rows": 0, "coverage": 0.0, "available": False, "reason": "all macro vintages after pit_as_of"}
        wide_frames: list[pd.DataFrame] = []
        diagnostics: dict[str, Any] = {"source_name": loaded_macro_dataset, "dataset": loaded_macro_dataset, "series": {}, "tolerance": tolerance, "publication_lag": str(publication_lag), "pit_as_of": pit_as_of.isoformat() if pit_as_of is not None else None, "semantics": "backward merge on effective_available_at = available_at + macro_publication_lag; ALFRED uses true vintage date, FRED uses observation-date proxy only for allowed market/daily series"}
        tolerance_delta = pd.Timedelta(tolerance) if tolerance is not None else None
        out = left_sorted.copy()
        total_matched = 0
        for sid, sdf in right.groupby("series_id", sort=True):
            clean_sid = re.sub(r"[^A-Za-z0-9_]+", "_", str(sid).lower()).strip("_")
            r = sdf.sort_values("effective_available_at", kind="stable").drop_duplicates(subset=["effective_available_at"], keep="last").copy()
            r = r.rename(columns={
                "timestamp": f"macro_{clean_sid}_observation_date",
                "value": f"macro_{clean_sid}_value",
                "published_at": f"macro_{clean_sid}_published_at",
                "available_at": f"macro_{clean_sid}_available_at_raw",
                "effective_available_at": f"macro_{clean_sid}_effective_available_at",
                "vintage_date": f"macro_{clean_sid}_vintage_date",
                "realtime_start": f"macro_{clean_sid}_realtime_start",
                "realtime_end": f"macro_{clean_sid}_realtime_end",
                "availability_policy": f"macro_{clean_sid}_availability_policy",
                "availability_quality": f"macro_{clean_sid}_availability_quality",
                "revision_policy": f"macro_{clean_sid}_revision_policy",
                "revision_index": f"macro_{clean_sid}_revision_index",
                "is_revision": f"macro_{clean_sid}_is_revision",
                "is_initial_release": f"macro_{clean_sid}_is_initial_release",
            })
            keep = [c for c in [
                f"macro_{clean_sid}_effective_available_at", f"macro_{clean_sid}_published_at",
                f"macro_{clean_sid}_available_at_raw", f"macro_{clean_sid}_vintage_date",
                f"macro_{clean_sid}_observation_date", f"macro_{clean_sid}_value",
                f"macro_{clean_sid}_realtime_start", f"macro_{clean_sid}_realtime_end",
                f"macro_{clean_sid}_availability_policy", f"macro_{clean_sid}_availability_quality",
                f"macro_{clean_sid}_revision_policy", f"macro_{clean_sid}_revision_index",
                f"macro_{clean_sid}_is_revision", f"macro_{clean_sid}_is_initial_release",
            ] if c in r.columns]
            merged = pd.merge_asof(
                out[["timestamp"]].sort_values("timestamp", kind="stable"),
                r[keep].sort_values(f"macro_{clean_sid}_effective_available_at", kind="stable"),
                left_on="timestamp",
                right_on=f"macro_{clean_sid}_effective_available_at",
                direction="backward",
                tolerance=tolerance_delta,
            )
            value_col = f"macro_{clean_sid}_value"
            published_col = f"macro_{clean_sid}_published_at"
            effective_col = f"macro_{clean_sid}_effective_available_at"
            obs_col = f"macro_{clean_sid}_observation_date"
            out[value_col] = merged[value_col].to_numpy() if value_col in merged.columns else pd.NA
            if published_col in merged.columns:
                out[published_col] = self._coerce_timestamp_ns_utc(merged[published_col])
            if effective_col in merged.columns:
                out[effective_col] = self._coerce_timestamp_ns_utc(merged[effective_col])
                out[f"macro_{clean_sid}_publication_age_seconds"] = (out["timestamp"] - out[effective_col]).dt.total_seconds()
            if obs_col in merged.columns:
                out[obs_col] = self._coerce_timestamp_ns_utc(merged[obs_col])
                out[f"macro_{clean_sid}_observation_age_seconds"] = (out["timestamp"] - out[obs_col]).dt.total_seconds()
            for meta_col in [
                f"macro_{clean_sid}_available_at_raw", f"macro_{clean_sid}_vintage_date",
                f"macro_{clean_sid}_availability_policy", f"macro_{clean_sid}_availability_quality",
                f"macro_{clean_sid}_revision_policy", f"macro_{clean_sid}_revision_index",
                f"macro_{clean_sid}_is_revision", f"macro_{clean_sid}_is_initial_release",
            ]:
                if meta_col in merged.columns:
                    out[meta_col] = merged[meta_col].to_numpy()
            matched = int(pd.notna(out[value_col]).sum()) if value_col in out.columns else 0
            total_matched += matched
            neg_pub_age = int((pd.to_numeric(out.get(f"macro_{clean_sid}_publication_age_seconds"), errors="coerce") < 0).fillna(False).sum())
            if neg_pub_age:
                raise SilverMergeError(f"macro {sid}: merge non causal détecté (negative publication age={neg_pub_age})")
            diagnostics["series"][str(sid)] = {"matched_rows": matched, "coverage": float(matched / max(len(out), 1))}
        diagnostics["matched_rows"] = int(total_matched)
        diagnostics["coverage_avg_per_series"] = float(total_matched / max(len(out) * max(len(diagnostics["series"]), 1), 1))
        return out, diagnostics

    def _load_optional_bookticker(self, symbol: str, date_token: str, target_interval: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        # Sprint 44.4: bookTicker est le flux silver le plus dense.
        # En mode Polars disponible, on agrège directement depuis les Parquet bronze
        # sans matérialiser tous les events en Pandas ni dédupliquer par timestamp.
        fast = self._load_optional_bookticker_polars(symbol, date_token, target_interval, request_start, request_end)
        if fast is not None:
            return fast
        df = self._load_partitioned_dataset("bookTicker", symbol, None, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        cols = ["timestamp", "symbol", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty", "mid_price", "spread", "imbalance"]
        keep = [c for c in cols if c in df.columns]
        book = df.loc[:, keep].reset_index(drop=True)
        return self._aggregate_bookticker_to_bars(book, symbol, target_interval)

    def _load_optional_bookticker_polars(self, symbol: str, date_token: str, target_interval: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        """Memory-safe bookTicker silver aggregation.

        Sprint 45: never concatenate all raw bookTicker events for a month. Each
        bronze partition is scanned lazily, aggregated to bars, materialized to a
        tiny frame, then released before the next partition. This prevents the
        70+GB virtual-memory spike observed on multi-month bookTicker runs.
        """
        candidate_paths = self._candidate_partition_paths("bookTicker", symbol, None, date_token)
        if pl is None:
            return self._load_optional_bookticker_pandas_partitioned(symbol, date_token, target_interval, request_start, request_end, candidate_paths)
        if not candidate_paths:
            return None
        required = ["timestamp", "symbol", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"]
        start_us = int(pd.Timestamp(request_start).timestamp() * 1_000_000)
        end_us = int(pd.Timestamp(request_end).timestamp() * 1_000_000)
        every = self._binance_interval_to_polars_every(target_interval)
        frames: list[pd.DataFrame] = []
        self._log_memory(f"silver bookTicker start {symbol} {date_token} partitions={len(candidate_paths)}")
        for idx, (priority, path) in enumerate(candidate_paths, start=1):
            self._memory_guard(f"bookTicker partition {idx}/{len(candidate_paths)} {path.name}")
            try:
                scan = pl.scan_parquet(str(path))
                available = set(scan.collect_schema().names())
                preagg_required = {"timestamp", "symbol", "book_update_count", "book_last_bid_price", "book_last_ask_price"}
                if preagg_required.issubset(available):
                    preagg_cols = [c for c in scan.collect_schema().names() if c == "timestamp" or c == "symbol" or c.startswith("book_")]
                    out = scan.select(preagg_cols).with_columns([
                        pl.col("timestamp").cast(pl.Datetime(time_unit="us", time_zone="UTC"), strict=False),
                        pl.col("symbol").cast(pl.Utf8, strict=False).str.to_uppercase(),
                    ]).filter(
                        (pl.col("timestamp").is_not_null())
                        & (pl.col("timestamp").dt.epoch("us") >= start_us)
                        & (pl.col("timestamp").dt.epoch("us") < end_us)
                        & (pl.col("symbol") == symbol.upper())
                    ).collect(engine="streaming")
                    if not out.is_empty():
                        pdf = out.to_pandas().reset_index(drop=True)
                        pdf["_source_priority"] = priority
                        frames.append(pdf)
                    del scan, out
                    gc.collect()
                    continue
                missing = sorted(set(required) - available)
                if missing:
                    logger.warning("bookTicker Polars silver: colonnes manquantes dans %s: %s", path, missing)
                    return None
                lf = scan.select(required).with_columns([
                    pl.col("timestamp").cast(pl.Datetime(time_unit="us", time_zone="UTC"), strict=False),
                    pl.col("symbol").cast(pl.Utf8, strict=False).str.to_uppercase(),
                    pl.col("best_bid_price").cast(pl.Float64, strict=False),
                    pl.col("best_bid_qty").cast(pl.Float64, strict=False),
                    pl.col("best_ask_price").cast(pl.Float64, strict=False),
                    pl.col("best_ask_qty").cast(pl.Float64, strict=False),
                ]).filter(
                    (pl.col("timestamp").is_not_null())
                    & (pl.col("timestamp").dt.epoch("us") >= start_us)
                    & (pl.col("timestamp").dt.epoch("us") < end_us)
                    & (pl.col("symbol") == symbol.upper())
                    & (pl.col("best_bid_price") > 0)
                    & (pl.col("best_ask_price") > 0)
                    & (pl.col("best_bid_qty") >= 0)
                    & (pl.col("best_ask_qty") >= 0)
                    & (pl.col("best_ask_price") >= pl.col("best_bid_price"))
                ).with_columns([
                    ((pl.col("best_bid_price") + pl.col("best_ask_price")) / 2.0).alias("mid_price"),
                    (pl.col("best_ask_price") - pl.col("best_bid_price")).alias("spread_abs"),
                    pl.when((pl.col("best_bid_qty") + pl.col("best_ask_qty")) != 0)
                      .then(pl.col("best_bid_qty") / (pl.col("best_bid_qty") + pl.col("best_ask_qty")))
                      .otherwise(None).alias("imbalance"),
                    pl.when((pl.col("best_bid_qty") + pl.col("best_ask_qty")) != 0)
                      .then((pl.col("best_ask_price") * pl.col("best_bid_qty") + pl.col("best_bid_price") * pl.col("best_ask_qty")) / (pl.col("best_bid_qty") + pl.col("best_ask_qty")))
                      .otherwise(None).alias("microprice"),
                ]).with_columns(
                    pl.when(pl.col("mid_price") != 0).then(pl.col("spread_abs") / pl.col("mid_price")).otherwise(None).alias("spread_pct")
                ).set_sorted("timestamp")

                out = lf.group_by_dynamic("timestamp", every=every, closed="left", label="left", group_by="symbol").agg([
                    pl.col("best_bid_price").last().alias("book_last_bid_price"),
                    pl.col("best_bid_qty").last().alias("book_last_bid_qty"),
                    pl.col("best_ask_price").last().alias("book_last_ask_price"),
                    pl.col("best_ask_qty").last().alias("book_last_ask_qty"),
                    pl.col("mid_price").last().alias("book_last_mid_price"),
                    pl.col("spread_abs").last().alias("book_last_spread_abs"),
                    pl.col("spread_pct").last().alias("book_last_spread_pct"),
                    pl.col("imbalance").last().alias("book_imbalance_last"),
                    pl.col("microprice").last().alias("book_microprice_last"),
                    pl.col("spread_abs").first().alias("book_spread_open"),
                    pl.col("spread_abs").max().alias("book_spread_high"),
                    pl.col("spread_abs").min().alias("book_spread_low"),
                    pl.col("spread_abs").last().alias("book_spread_close"),
                    pl.col("spread_abs").mean().alias("book_spread_mean"),
                    pl.col("spread_abs").std(ddof=0).alias("book_spread_std"),
                    pl.col("spread_abs").median().alias("book_spread_median"),
                    pl.col("best_bid_price").mean().alias("book_bid_price_mean"),
                    pl.col("best_ask_price").mean().alias("book_ask_price_mean"),
                    pl.col("best_bid_qty").mean().alias("book_bid_qty_mean"),
                    pl.col("best_bid_qty").std(ddof=0).alias("book_bid_qty_std"),
                    pl.col("best_ask_qty").mean().alias("book_ask_qty_mean"),
                    pl.col("best_ask_qty").std(ddof=0).alias("book_ask_qty_std"),
                    pl.col("mid_price").mean().alias("book_mid_price_mean"),
                    pl.col("mid_price").std(ddof=0).alias("book_mid_price_std"),
                    pl.col("microprice").mean().alias("book_microprice_mean"),
                    pl.col("imbalance").mean().alias("book_imbalance_mean"),
                    pl.col("imbalance").std(ddof=0).alias("book_imbalance_std"),
                    pl.len().alias("book_update_count"),
                    (pl.col("mid_price").max() - pl.col("mid_price").min()).alias("book_mid_price_range"),
                    (pl.col("spread_abs").max() - pl.col("spread_abs").min()).alias("book_spread_range"),
                    (pl.col("mid_price").last() - pl.col("mid_price").first()).alias("book_mid_price_trend"),
                    pl.col("timestamp").min().alias("book_first_event_time"),
                    pl.col("timestamp").max().alias("book_last_event_time"),
                ]).sort(["symbol", "timestamp"]).collect(engine="streaming")
                if not out.is_empty():
                    pdf = out.to_pandas().reset_index(drop=True)
                    pdf["_source_priority"] = priority
                    frames.append(pdf)
                del scan, lf, out
                gc.collect()
            except Exception as exc:
                logger.warning("Fallback silver bookTicker Polars->Pandas partitionné activé: path=%s symbol=%s date_token=%s cause=%s", path, symbol, date_token, exc)
                return self._load_optional_bookticker_pandas_partitioned(symbol, date_token, target_interval, request_start, request_end, candidate_paths)
        if not frames:
            return None
        combined = pd.concat(frames, ignore_index=True, sort=False)
        combined["timestamp"] = self._align_bar_timestamp_to_interval(combined["timestamp"], target_interval)
        combined["symbol"] = combined["symbol"].astype("string").str.upper()
        combined = combined.sort_values(["symbol", "timestamp", "_source_priority"], kind="stable")
        combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last").drop(columns=["_source_priority"], errors="ignore")
        combined = _finalize_bookticker_bars(combined.reset_index(drop=True), BookTickerBarsConfig(interval=target_interval, require_symbol=True))
        self._log_memory(f"silver bookTicker end {symbol} {date_token} bars={len(combined)}")
        return combined

    def _aggregate_bookticker_to_bars(self, df: pd.DataFrame, symbol: str, interval: str) -> pd.DataFrame:
        data = df.copy()
        data["timestamp"] = self._coerce_timestamp_ns_utc(data["timestamp"])
        if "symbol" not in data.columns:
            data["symbol"] = symbol.upper()
        data["symbol"] = data["symbol"].astype("string").str.upper()
        return build_bookticker_bars(
            data,
            BookTickerBarsConfig(
                interval=interval,
                symbol_col="symbol",
                time_col="timestamp",
                bid_price_col="best_bid_price",
                bid_qty_col="best_bid_qty",
                ask_price_col="best_ask_price",
                ask_qty_col="best_ask_qty",
                require_symbol=True,
            ),
        )

    def _load_optional_aggtrades(self, symbol: str, date_token: str, target_interval: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        # Sprint 44.4: agrégation directe depuis Parquet Polars pour éviter de matérialiser
        # les trades évènementiels denses en Pandas avant group_by_dynamic.
        fast = self._load_optional_aggtrades_polars(symbol, date_token, target_interval, request_start, request_end)
        if fast is not None:
            return fast
        df = self._load_partitioned_dataset("aggTrades", symbol, None, date_token, request_start, request_end, required=False)
        if df is None or df.empty:
            return None
        required = ["timestamp", "price", "quantity", "notional", "aggressor_side"]
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise SilverMergeError(f"Colonnes aggTrades manquantes: {missing}")
        return self._aggregate_aggtrades_to_bars(df, symbol, target_interval)

    def _load_optional_aggtrades_polars(self, symbol: str, date_token: str, target_interval: str, request_start: pd.Timestamp, request_end: pd.Timestamp) -> Optional[pd.DataFrame]:
        """Memory-safe aggTrades silver aggregation.

        Sprint 45: aggregate each bronze partition independently, then combine the
        small bar-level frames. This avoids materializing all trades from a month
        in one Polars query before group_by_dynamic.
        """
        candidate_paths = self._candidate_partition_paths("aggTrades", symbol, None, date_token)
        if pl is None:
            return self._load_optional_aggtrades_pandas_partitioned(symbol, date_token, target_interval, request_start, request_end, candidate_paths)
        if not candidate_paths:
            return None
        required = ["timestamp", "symbol", "price", "quantity", "notional", "aggressor_side"]
        start_us = int(pd.Timestamp(request_start).timestamp() * 1_000_000)
        end_us = int(pd.Timestamp(request_end).timestamp() * 1_000_000)
        every = self._binance_interval_to_polars_every(target_interval)
        frames: list[pd.DataFrame] = []
        self._log_memory(f"silver aggTrades start {symbol} {date_token} partitions={len(candidate_paths)}")
        for idx, (priority, path) in enumerate(candidate_paths, start=1):
            self._memory_guard(f"aggTrades partition {idx}/{len(candidate_paths)} {path.name}")
            try:
                scan = pl.scan_parquet(str(path))
                available = set(scan.collect_schema().names())
                missing = sorted(set(required) - available)
                if missing:
                    logger.warning("aggTrades Polars silver: colonnes manquantes dans %s: %s", path, missing)
                    return None
                lf = scan.select(required).with_columns([
                    pl.col("timestamp").cast(pl.Datetime(time_unit="us", time_zone="UTC"), strict=False),
                    pl.col("symbol").cast(pl.Utf8, strict=False).str.to_uppercase(),
                    pl.col("quantity").cast(pl.Float64, strict=False),
                    pl.col("price").cast(pl.Float64, strict=False),
                    pl.col("notional").cast(pl.Float64, strict=False),
                    pl.col("aggressor_side").cast(pl.Utf8, strict=False).str.to_lowercase(),
                ]).filter(
                    (pl.col("timestamp").is_not_null())
                    & (pl.col("timestamp").dt.epoch("us") >= start_us)
                    & (pl.col("timestamp").dt.epoch("us") < end_us)
                    & (pl.col("symbol") == symbol.upper())
                    & pl.col("quantity").is_not_null()
                    & pl.col("price").is_not_null()
                    & pl.col("notional").is_not_null()
                ).with_columns([
                    pl.when(pl.col("aggressor_side") == "buy").then(1).otherwise(0).alias("is_buy_aggr"),
                    pl.when(pl.col("aggressor_side") == "buy").then(pl.col("quantity")).otherwise(0.0).alias("buy_quantity"),
                    pl.when(pl.col("aggressor_side") == "buy").then(pl.col("notional")).otherwise(0.0).alias("buy_notional"),
                ]).set_sorted("timestamp")
                out = lf.group_by_dynamic("timestamp", every=every, closed="left", label="left", group_by="symbol").agg([
                    pl.len().alias("agg_trade_count"),
                    pl.col("quantity").sum().alias("agg_volume"),
                    pl.col("notional").sum().alias("agg_notional"),
                    pl.col("is_buy_aggr").sum().alias("agg_buy_trade_count"),
                    pl.col("buy_quantity").sum().alias("agg_buy_volume"),
                    pl.col("buy_notional").sum().alias("agg_buy_notional"),
                ]).with_columns([
                    (pl.col("agg_trade_count") - pl.col("agg_buy_trade_count")).alias("agg_sell_trade_count"),
                    (pl.col("agg_volume") - pl.col("agg_buy_volume")).alias("agg_sell_volume"),
                    (pl.col("agg_notional") - pl.col("agg_buy_notional")).alias("agg_sell_notional"),
                ]).with_columns([
                    pl.when(pl.col("agg_volume") != 0).then(pl.col("agg_notional") / pl.col("agg_volume")).otherwise(None).alias("agg_vwap"),
                    pl.when(pl.col("agg_buy_volume") != 0).then(pl.col("agg_buy_notional") / pl.col("agg_buy_volume")).otherwise(None).alias("agg_buy_vwap"),
                    pl.when(pl.col("agg_sell_volume") != 0).then(pl.col("agg_sell_notional") / pl.col("agg_sell_volume")).otherwise(None).alias("agg_sell_vwap"),
                    pl.when(pl.col("agg_trade_count") != 0).then((pl.col("agg_buy_trade_count") - pl.col("agg_sell_trade_count")) / pl.col("agg_trade_count")).otherwise(None).alias("agg_trade_imbalance_count"),
                    pl.when(pl.col("agg_volume") != 0).then((pl.col("agg_buy_volume") - pl.col("agg_sell_volume")) / pl.col("agg_volume")).otherwise(None).alias("agg_volume_imbalance"),
                    pl.when(pl.col("agg_notional") != 0).then((pl.col("agg_buy_notional") - pl.col("agg_sell_notional")) / pl.col("agg_notional")).otherwise(None).alias("agg_notional_imbalance"),
                ]).sort(["symbol", "timestamp"]).collect(engine="streaming")
                if not out.is_empty():
                    pdf = out.to_pandas().reset_index(drop=True)
                    pdf["_source_priority"] = priority
                    frames.append(pdf)
                del scan, lf, out
                gc.collect()
            except Exception as exc:
                logger.warning("Fallback silver aggTrades Polars->Pandas partitionné activé: path=%s symbol=%s date_token=%s cause=%s", path, symbol, date_token, exc)
                return self._load_optional_aggtrades_pandas_partitioned(symbol, date_token, target_interval, request_start, request_end, candidate_paths)
        if not frames:
            return None
        combined = pd.concat(frames, ignore_index=True, sort=False)
        combined["timestamp"] = self._align_bar_timestamp_to_interval(combined["timestamp"], target_interval)
        combined["symbol"] = combined["symbol"].astype("string").str.upper()
        # Daily partitions should be disjoint. If monthly and daily bronze overlap,
        # keep the higher-priority daily bar instead of double-counting.
        combined = combined.sort_values(["symbol", "timestamp", "_source_priority"], kind="stable")
        combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last").drop(columns=["_source_priority"], errors="ignore")
        combined = combined.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        combined = self._enforce_aggtrades_additivity(combined)
        self._log_memory(f"silver aggTrades end {symbol} {date_token} bars={len(combined)}")
        return combined


    def _load_optional_aggtrades_pandas_partitioned(
        self,
        symbol: str,
        date_token: str,
        target_interval: str,
        request_start: pd.Timestamp,
        request_end: pd.Timestamp,
        candidate_paths: list[tuple[int, Path]] | None = None,
    ) -> Optional[pd.DataFrame]:
        """Partitioned pandas fallback for dense aggTrades.

        This is intentionally different from ``_load_partitioned_dataset``: it
        never concatenates all event rows. Each bronze parquet is projected,
        filtered, aggregated to target bars, released, and only the tiny
        bar-level frames are concatenated. This keeps the fallback safe when
        Polars is unavailable or rejects an older parquet/schema.
        """
        candidate_paths = candidate_paths or self._candidate_partition_paths("aggTrades", symbol, None, date_token)
        if not candidate_paths:
            return None
        frames: list[pd.DataFrame] = []
        cols = ["timestamp", "symbol", "price", "quantity", "notional", "aggressor_side"]
        self._log_memory(f"silver aggTrades pandas-partitioned start {symbol} {date_token} partitions={len(candidate_paths)}")
        for idx, (priority, path) in enumerate(candidate_paths, start=1):
            self._memory_guard(f"aggTrades pandas partition {idx}/{len(candidate_paths)} {path.name}")
            part = self._read_partition_with_projection(path, cols)
            missing = [c for c in cols if c not in part.columns]
            if missing:
                raise SilverMergeError(f"Colonnes aggTrades manquantes dans {path}: {missing}")
            part["timestamp"] = self._coerce_timestamp_ns_utc(part["timestamp"])
            part["symbol"] = part["symbol"].astype("string").str.upper()
            mask = (
                part["timestamp"].notna()
                & (part["timestamp"] >= request_start)
                & (part["timestamp"] < request_end)
                & part["symbol"].eq(symbol.upper())
            )
            part = part.loc[mask, cols]
            if not part.empty:
                bars = self._aggregate_aggtrades_to_bars_pandas(part, symbol, target_interval)
                if bars is not None and not bars.empty:
                    bars["_source_priority"] = priority
                    frames.append(bars)
            del part
            gc.collect()
        if not frames:
            return None
        combined = pd.concat(frames, ignore_index=True, sort=False)
        combined["timestamp"] = self._align_bar_timestamp_to_interval(combined["timestamp"], target_interval)
        combined["symbol"] = combined["symbol"].astype("string").str.upper()
        combined = combined.sort_values(["symbol", "timestamp", "_source_priority"], kind="stable")
        combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last").drop(columns=["_source_priority"], errors="ignore")
        combined = combined.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        combined = self._enforce_aggtrades_additivity(combined)
        self._log_memory(f"silver aggTrades pandas-partitioned end {symbol} {date_token} bars={len(combined)}")
        return combined

    def _load_optional_bookticker_pandas_partitioned(
        self,
        symbol: str,
        date_token: str,
        target_interval: str,
        request_start: pd.Timestamp,
        request_end: pd.Timestamp,
        candidate_paths: list[tuple[int, Path]] | None = None,
    ) -> Optional[pd.DataFrame]:
        """Partitioned pandas fallback for dense bookTicker.

        It avoids the old emergency path that materialized every bookTicker row
        for the whole month. Accuracy is preserved at the partition level; final
        dedupe only resolves daily/monthly bronze overlap by source priority.
        """
        candidate_paths = candidate_paths or self._candidate_partition_paths("bookTicker", symbol, None, date_token)
        if not candidate_paths:
            return None
        frames: list[pd.DataFrame] = []
        raw_cols = ["timestamp", "symbol", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty", "mid_price", "spread", "imbalance"]
        self._log_memory(f"silver bookTicker pandas-partitioned start {symbol} {date_token} partitions={len(candidate_paths)}")
        for idx, (priority, path) in enumerate(candidate_paths, start=1):
            self._memory_guard(f"bookTicker pandas partition {idx}/{len(candidate_paths)} {path.name}")
            part = self._read_partition_with_projection(path, raw_cols)
            if {"timestamp", "symbol", "book_update_count", "book_last_bid_price", "book_last_ask_price"}.issubset(part.columns):
                bars = part.copy()
            else:
                required = ["timestamp", "symbol", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"]
                missing = [c for c in required if c not in part.columns]
                if missing:
                    raise SilverMergeError(f"Colonnes bookTicker manquantes dans {path}: {missing}")
                keep = [c for c in raw_cols if c in part.columns]
                part = part.loc[:, keep]
                part["timestamp"] = self._coerce_timestamp_ns_utc(part["timestamp"])
                part["symbol"] = part["symbol"].astype("string").str.upper()
                mask = (
                    part["timestamp"].notna()
                    & (part["timestamp"] >= request_start)
                    & (part["timestamp"] < request_end)
                    & part["symbol"].eq(symbol.upper())
                )
                part = part.loc[mask]
                bars = self._aggregate_bookticker_to_bars(part, symbol, target_interval) if not part.empty else pd.DataFrame()
            if bars is not None and not bars.empty:
                bars["timestamp"] = self._coerce_timestamp_ns_utc(bars["timestamp"])
                if "symbol" not in bars.columns:
                    bars["symbol"] = symbol.upper()
                bars["symbol"] = bars["symbol"].astype("string").str.upper()
                mask = (
                    bars["timestamp"].notna()
                    & (bars["timestamp"] >= request_start)
                    & (bars["timestamp"] < request_end)
                    & bars["symbol"].eq(symbol.upper())
                )
                bars = bars.loc[mask].copy()
                if not bars.empty:
                    bars["_source_priority"] = priority
                    frames.append(bars)
            del part
            gc.collect()
        if not frames:
            return None
        combined = pd.concat(frames, ignore_index=True, sort=False)
        combined["timestamp"] = self._align_bar_timestamp_to_interval(combined["timestamp"], target_interval)
        combined["symbol"] = combined["symbol"].astype("string").str.upper()
        combined = combined.sort_values(["symbol", "timestamp", "_source_priority"], kind="stable")
        combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last").drop(columns=["_source_priority"], errors="ignore")
        combined = _finalize_bookticker_bars(combined.reset_index(drop=True), BookTickerBarsConfig(interval=target_interval, require_symbol=True))
        self._log_memory(f"silver bookTicker pandas-partitioned end {symbol} {date_token} bars={len(combined)}")
        return combined

    def _load_partitioned_dataset(
        self,
        dataset: str,
        symbol: str,
        interval: Optional[str],
        date_token: str,
        request_start: pd.Timestamp,
        request_end: pd.Timestamp,
        required: bool,
    ) -> Optional[pd.DataFrame]:
        candidate_paths = self._candidate_partition_paths(dataset, symbol, interval, date_token)
        if not candidate_paths:
            if required:
                expected = self._bronze_path(dataset, symbol, interval, date_token)
                raise SilverMergeError(f"Partition bronze introuvable: {expected}")
            return None

        requested_columns = self._projected_columns_for_dataset(dataset)
        frames: list[pd.DataFrame] = []
        for priority, path in candidate_paths:
            df = self._read_partition_with_projection(path, requested_columns)
            if df.empty:
                continue
            if "timestamp" not in df.columns:
                raise SilverMergeError(f"timestamp absent dans {path}")
            df["timestamp"] = self._coerce_timestamp_ns_utc(df["timestamp"])
            df = df.loc[df["timestamp"].notna()]
            if df.empty:
                continue
            time_mask = (df["timestamp"] >= request_start) & (df["timestamp"] < request_end)
            if not bool(time_mask.any()):
                continue
            df = df.loc[time_mask]
            if df.empty:
                continue
            df["_source_priority"] = priority
            frames.append(df)

        if not frames:
            if required:
                raise SilverMergeError(f"Aucune donnée exploitable trouvée pour {dataset} {symbol} {date_token}")
            return None

        combined = pd.concat(frames, ignore_index=True, sort=False)
        sort_cols = ["timestamp", "_source_priority"]
        if "symbol" in combined.columns:
            sort_cols = ["symbol"] + sort_cols
        combined = combined.sort_values(sort_cols, kind="stable")
        dedupe_cols = ["timestamp"] + (["symbol"] if "symbol" in combined.columns else [])
        combined = combined.drop_duplicates(subset=dedupe_cols, keep="last")
        return combined.drop(columns=["_source_priority"], errors="ignore").reset_index(drop=True)

    def _candidate_partition_paths(self, dataset: str, symbol: str, interval: Optional[str], date_token: str) -> list[tuple[int, Path]]:
        interval_key = interval if interval else "na"
        year, month = self._extract_year_month(date_token)
        directory = self.bronze_root / dataset / symbol / interval_key / year / month
        if not directory.exists():
            return []

        token_is_daily = self._is_daily_token(date_token)
        prefix = self._build_filename_prefix(dataset, symbol, interval)
        candidates: list[tuple[int, Path]] = []
        for path in sorted(directory.glob(f"{prefix}*.parquet")):
            file_token = self._extract_date_token_from_filename(path.stem, dataset, symbol, interval)
            if file_token is None:
                continue
            if not self._token_overlaps_request(file_token, date_token):
                continue
            file_is_daily = self._is_daily_token(file_token)
            priority = 1 if file_is_daily else 0
            if token_is_daily and file_token == date_token:
                priority = 2
            candidates.append((priority, path))
        return candidates

    def _build_filename_prefix(self, dataset: str, symbol: str, interval: Optional[str]) -> str:
        return f"{dataset}_{symbol}_{interval}_" if interval else f"{dataset}_{symbol}_"

    def _extract_date_token_from_filename(self, stem: str, dataset: str, symbol: str, interval: Optional[str]) -> Optional[str]:
        prefix = self._build_filename_prefix(dataset, symbol, interval)
        if not stem.startswith(prefix):
            return None
        token = stem[len(prefix):]
        if re.fullmatch(r"\d{4}-\d{2}(?:-\d{2})?", token):
            return token
        return None

    def _token_overlaps_request(self, file_token: str, request_token: str) -> bool:
        file_start, file_end = self._date_token_bounds(file_token)
        req_start, req_end = self._date_token_bounds(request_token)
        return file_start < req_end and file_end > req_start

    def _is_daily_token(self, date_token: str) -> bool:
        return len(date_token.split("-")) == 3

    def _date_token_bounds(self, date_token: str) -> tuple[pd.Timestamp, pd.Timestamp]:
        parts = date_token.split("-")
        if len(parts) == 3:
            start = pd.Timestamp(f"{parts[0]}-{parts[1]}-{parts[2]}", tz="UTC")
            end = start + pd.Timedelta(days=1)
            return start, end
        if len(parts) == 2:
            year = int(parts[0])
            month = int(parts[1])
            start = pd.Timestamp(year=year, month=month, day=1, tz="UTC")
            last_day = calendar.monthrange(year, month)[1]
            end = pd.Timestamp(year=year, month=month, day=last_day, tz="UTC") + pd.Timedelta(days=1)
            return start, end
        raise SilverMergeError(f"date_token invalide: {date_token}")

    def _projected_columns_for_dataset(self, dataset: str) -> list[str] | None:
        columns = _DATASET_COLUMN_HINTS.get(dataset)
        if columns is None:
            return None
        return list(dict.fromkeys(columns))

    def _read_partition_with_projection(self, path: Path, requested_columns: list[str] | None) -> pd.DataFrame:
        if self._wants_polars(self.parquet_engine) and pl is not None:
            polars_df = self._read_partition_with_projection_polars(path, requested_columns)
            if polars_df is not None:
                return polars_df
        try:
            if requested_columns:
                return pd.read_parquet(path, columns=requested_columns)
            return pd.read_parquet(path)
        except KeyError as exc:
            # Certaines partitions historiques peuvent manquer quelques colonnes optionnelles.
            # On retombe alors sur une lecture complète pour préserver la compatibilité.
            logger.warning("Fallback lecture parquet projection->full activé: path=%s requested_columns=%s cause=%s", path, requested_columns, exc)
            try:
                return pd.read_parquet(path)
            except (OSError, ValueError, ImportError) as exc:
                raise SilverMergeError(f"Impossible de lire {path}: {exc}") from exc
        except Exception as exc:
            # Avec pyarrow, une projection qui demande une colonne absente peut lever
            # ArrowInvalid au lieu de KeyError. Ce cas est attendu pour d'anciennes
            # partitions/test fixtures qui n'ont pas toutes les colonnes optionnelles.
            msg = str(exc)
            if requested_columns and ("No match for FieldRef.Name" in msg or "not found in schema" in msg):
                logger.warning("Fallback lecture parquet projection->full activé: path=%s requested_columns=%s cause=%s", path, requested_columns, exc)
                try:
                    return pd.read_parquet(path)
                except (OSError, ValueError, ImportError) as read_exc:
                    raise SilverMergeError(f"Impossible de lire {path}: {read_exc}") from read_exc
            if isinstance(exc, (OSError, ValueError, ImportError)):
                raise SilverMergeError(f"Impossible de lire {path}: {exc}") from exc
            raise

    def _read_partition_with_projection_polars(self, path: Path, requested_columns: list[str] | None) -> pd.DataFrame | None:
        if pl is None:
            return None
        try:
            scan = pl.scan_parquet(str(path))
            if requested_columns:
                available_cols = set(scan.collect_schema().names())
                selected = [c for c in requested_columns if c in available_cols]
                if selected:
                    scan = scan.select(selected)
            polars_df = scan.collect()
            pdf = polars_df.to_pandas()
            if "timestamp" in pdf.columns:
                # Polars renvoie fréquemment datetime64[us, UTC] ; on normalise en ns pour pandas.merge_asof.
                pdf["timestamp"] = self._coerce_timestamp_ns_utc(pdf["timestamp"])
            return pdf
        except Exception as exc:
            # Fallback pandas si le scan Polars échoue sur une partition historique ou un schéma inattendu.
            logger.warning("Fallback lecture parquet Polars->Pandas activé: path=%s requested_columns=%s cause=%s", path, requested_columns, exc)
            return None

    def _timestamps_monotonic_by_group(self, df: pd.DataFrame, group_col: str = "symbol") -> bool:
        if df.empty or group_col not in df.columns or "timestamp" not in df.columns:
            return True
        if len(df) <= 1:
            return True
        group_changed = df[group_col].ne(df[group_col].shift())
        backwards = df["timestamp"].lt(df["timestamp"].shift())
        return not bool((~group_changed & backwards).any())

    def _coerce_timestamp_ns_utc(self, values: pd.Series | pd.Index | list | Any) -> pd.Series:
        ts = pd.to_datetime(values, utc=True, errors="coerce")
        try:
            return ts.astype("datetime64[ns, UTC]")
        except Exception as exc:
            logger.debug("Fallback coercition timestamp ns UTC via pd.to_datetime: cause=%s", exc)
            return pd.to_datetime(ts, utc=True, errors="coerce").astype("datetime64[ns, UTC]")


    def _align_bar_timestamp_to_interval(self, values: pd.Series | pd.Index | list | Any, interval: str) -> pd.Series:
        """Coerce and align bar-open timestamps to the requested Binance interval.

        Event-driven sources (aggTrades/bookTicker) are aggregated independently
        from klines. A tiny dtype/unit drift or a Polars dynamic-window anchor drift
        must never turn into a silent 0-row exact merge. We therefore normalize
        all bar labels back to canonical bar-open timestamps before exact joins.
        """
        ts = self._coerce_timestamp_ns_utc(values)
        freq = self._binance_interval_to_pandas_freq(interval)
        try:
            return ts.dt.floor(freq)
        except Exception:
            return pd.Series(pd.DatetimeIndex(ts).floor(freq), index=getattr(ts, "index", None))

    def _normalize_timeseries_frame(self, df: pd.DataFrame, source_name: str, expected_symbol: str | None) -> pd.DataFrame:
        out = df.copy()
        out["timestamp"] = self._coerce_timestamp_ns_utc(out["timestamp"])
        null_ts = int(out["timestamp"].isna().sum())
        if null_ts > 0:
            raise SilverMergeError(f"{source_name}: timestamps invalides ou nuls détectés (count={null_ts})")
        out["symbol"] = out["symbol"].astype("string").str.upper()
        symbols = sorted(out["symbol"].dropna().unique().tolist())
        if not symbols:
            raise SilverMergeError(f"{source_name}: aucune valeur symbol exploitable")
        if expected_symbol is not None and (len(symbols) != 1 or symbols[0] != expected_symbol.upper()):
            raise SilverMergeError(f"{source_name}: mono-symbol attendu sur {expected_symbol}, trouvé {symbols}")
        out = out.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        if not self._timestamps_monotonic_by_group(out):
            raise SilverMergeError(f"{source_name}: timestamps non monotones après normalisation")
        return out

    def _aggregate_aggtrades_to_bars(self, df: pd.DataFrame, symbol: str, interval: str) -> pd.DataFrame:
        if self._wants_polars(self.aggtrades_engine):
            return self._aggregate_aggtrades_to_bars_polars(df, symbol, interval)
        return self._aggregate_aggtrades_to_bars_pandas(df, symbol, interval)

    def _aggregate_aggtrades_to_bars_pandas(self, df: pd.DataFrame, symbol: str, interval: str) -> pd.DataFrame:
        freq = self._binance_interval_to_pandas_freq(interval)
        data = df.copy()
        data["timestamp"] = self._coerce_timestamp_ns_utc(data["timestamp"])
        data["quantity"] = pd.to_numeric(data["quantity"], errors="coerce")
        data["price"] = pd.to_numeric(data["price"], errors="coerce")
        data["notional"] = pd.to_numeric(data["notional"], errors="coerce")
        valid_mask = data["timestamp"].notna() & data[["quantity", "price", "notional"]].notna().all(axis=1)
        data = data.loc[valid_mask].sort_values("timestamp", kind="stable").reset_index(drop=True)

        side = data.get("aggressor_side")
        if side is None:
            side = pd.Series(pd.NA, index=data.index, dtype="string")
        side = side.astype("string").str.lower()
        is_buy = side.eq("buy")
        data["is_buy_aggr"] = is_buy.astype("int64")
        data["buy_quantity"] = data["quantity"].where(is_buy, 0.0)
        data["buy_notional"] = data["notional"].where(is_buy, 0.0)

        out = data.groupby(pd.Grouper(key="timestamp", freq=freq), sort=True).agg(
            agg_trade_count=("price", "size"),
            agg_volume=("quantity", "sum"),
            agg_notional=("notional", "sum"),
            agg_buy_trade_count=("is_buy_aggr", "sum"),
            agg_buy_volume=("buy_quantity", "sum"),
            agg_buy_notional=("buy_notional", "sum"),
        ).reset_index()

        out["agg_trade_count"] = out["agg_trade_count"].fillna(0).astype("Int64")
        out["agg_buy_trade_count"] = out["agg_buy_trade_count"].fillna(0).astype("Int64")
        out["agg_sell_trade_count"] = (out["agg_trade_count"] - out["agg_buy_trade_count"]).astype("Int64")
        out["agg_sell_volume"] = out["agg_volume"] - out["agg_buy_volume"]
        out["agg_sell_notional"] = out["agg_notional"] - out["agg_buy_notional"]

        out["symbol"] = symbol.upper()
        out["agg_vwap"] = out["agg_notional"] / out["agg_volume"].replace(0, pd.NA)
        out["agg_buy_vwap"] = out["agg_buy_notional"] / out["agg_buy_volume"].replace(0, pd.NA)
        out["agg_sell_vwap"] = out["agg_sell_notional"] / out["agg_sell_volume"].replace(0, pd.NA)
        out["agg_trade_imbalance_count"] = (out["agg_buy_trade_count"] - out["agg_sell_trade_count"]) / out["agg_trade_count"].replace(0, pd.NA)
        out["agg_volume_imbalance"] = (out["agg_buy_volume"] - out["agg_sell_volume"]) / out["agg_volume"].replace(0, pd.NA)
        out["agg_notional_imbalance"] = (out["agg_buy_notional"] - out["agg_sell_notional"]) / out["agg_notional"].replace(0, pd.NA)
        if "timestamp" not in out.columns:
            raise SilverMergeError("Frame final silver sans colonne timestamp")
        if int(out["timestamp"].isna().sum()) > 0:
            raise SilverMergeError("Frame final silver contient des timestamps nuls ou invalides")
        out = out.sort_values("timestamp", kind="stable").reset_index(drop=True)
        if not bool(out["timestamp"].is_monotonic_increasing):
            raise SilverMergeError("Frame final silver non monotone sur timestamp")
        return out

    def _aggregate_aggtrades_to_bars_polars(self, df: pd.DataFrame, symbol: str, interval: str) -> pd.DataFrame:
        if pl is None:
            return self._aggregate_aggtrades_to_bars_pandas(df, symbol, interval)
        every = self._binance_interval_to_polars_every(interval)
        frame = pl.from_pandas(df, include_index=False)
        frame = frame.with_columns([
            pl.col("timestamp").cast(pl.Datetime(time_zone="UTC"), strict=False),
            pl.col("quantity").cast(pl.Float64, strict=False),
            pl.col("price").cast(pl.Float64, strict=False),
            pl.col("notional").cast(pl.Float64, strict=False),
            pl.col("aggressor_side").cast(pl.Utf8, strict=False).str.to_lowercase(),
        ])
        frame = frame.filter(
            pl.col("timestamp").is_not_null()
            & pl.col("quantity").is_not_null()
            & pl.col("price").is_not_null()
            & pl.col("notional").is_not_null()
        ).sort("timestamp")
        if frame.is_empty():
            return pd.DataFrame(columns=["timestamp", "symbol"])

        frame = frame.with_columns([
            pl.when(pl.col("aggressor_side") == "buy").then(1).otherwise(0).alias("is_buy_aggr"),
            pl.when(pl.col("aggressor_side") == "buy").then(pl.col("quantity")).otherwise(0.0).alias("buy_quantity"),
            pl.when(pl.col("aggressor_side") == "buy").then(pl.col("notional")).otherwise(0.0).alias("buy_notional"),
        ])

        out = frame.group_by_dynamic("timestamp", every=every, closed="left", label="left").agg([
            pl.len().alias("agg_trade_count"),
            pl.col("quantity").sum().alias("agg_volume"),
            pl.col("notional").sum().alias("agg_notional"),
            pl.col("is_buy_aggr").sum().alias("agg_buy_trade_count"),
            pl.col("buy_quantity").sum().alias("agg_buy_volume"),
            pl.col("buy_notional").sum().alias("agg_buy_notional"),
        ]).sort("timestamp")

        out = out.with_columns([
            pl.lit(symbol.upper()).alias("symbol"),
            (pl.col("agg_trade_count") - pl.col("agg_buy_trade_count")).alias("agg_sell_trade_count"),
            (pl.col("agg_volume") - pl.col("agg_buy_volume")).alias("agg_sell_volume"),
            (pl.col("agg_notional") - pl.col("agg_buy_notional")).alias("agg_sell_notional"),
        ])
        out = out.with_columns([
            pl.when(pl.col("agg_volume") != 0).then(pl.col("agg_notional") / pl.col("agg_volume")).otherwise(None).alias("agg_vwap"),
            pl.when(pl.col("agg_buy_volume") != 0).then(pl.col("agg_buy_notional") / pl.col("agg_buy_volume")).otherwise(None).alias("agg_buy_vwap"),
            pl.when(pl.col("agg_sell_volume") != 0).then(pl.col("agg_sell_notional") / pl.col("agg_sell_volume")).otherwise(None).alias("agg_sell_vwap"),
            pl.when(pl.col("agg_trade_count") != 0).then((pl.col("agg_buy_trade_count") - pl.col("agg_sell_trade_count")) / pl.col("agg_trade_count")).otherwise(None).alias("agg_trade_imbalance_count"),
            pl.when(pl.col("agg_volume") != 0).then((pl.col("agg_buy_volume") - pl.col("agg_sell_volume")) / pl.col("agg_volume")).otherwise(None).alias("agg_volume_imbalance"),
            pl.when(pl.col("agg_notional") != 0).then((pl.col("agg_buy_notional") - pl.col("agg_sell_notional")) / pl.col("agg_notional")).otherwise(None).alias("agg_notional_imbalance"),
        ])

        pdf = out.to_pandas().reset_index(drop=True)
        if "timestamp" in pdf.columns:
            pdf["timestamp"] = self._coerce_timestamp_ns_utc(pdf["timestamp"])
        return self._enforce_aggtrades_additivity(pdf)

    def _enforce_aggtrades_additivity(self, df: pd.DataFrame) -> pd.DataFrame:
        """Normalize aggTrades additive columns after fast Polars paths.

        The silver QA intentionally blocks if total != buy + sell. Polars and
        pandas can differ in nullable integer/float materialization after dynamic
        grouping and joins. Rather than relaxing QA, we make the invariant explicit
        at the source boundary: sell is the residual of total minus buy, then total
        is recomposed from buy+sell with stable dtypes.
        """
        out = df.copy()
        count_cols = ["agg_trade_count", "agg_buy_trade_count"]
        if all(c in out.columns for c in count_cols):
            # Important PIT/QA contract: an unmatched aggTrades bar must stay <NA>,
            # not be silently converted to 0. The previous implementation used
            # fillna(0) before recomputing additivity, which masked failed joins as
            # "0 trades everywhere" and could hide Bronze->Silver alignment bugs.
            total_raw = pd.to_numeric(out["agg_trade_count"], errors="coerce")
            buy_raw = pd.to_numeric(out["agg_buy_trade_count"], errors="coerce")
            matched_mask = total_raw.notna() | buy_raw.notna()
            total = total_raw.where(matched_mask)
            buy = buy_raw.where(matched_mask)
            sell = (total.fillna(0).round().astype("int64") - buy.fillna(0).round().astype("int64")).clip(lower=0)
            out["agg_buy_trade_count"] = pd.Series(pd.NA, index=out.index, dtype="Int64")
            out["agg_sell_trade_count"] = pd.Series(pd.NA, index=out.index, dtype="Int64")
            out["agg_trade_count"] = pd.Series(pd.NA, index=out.index, dtype="Int64")
            out.loc[matched_mask, "agg_buy_trade_count"] = buy.loc[matched_mask].fillna(0).round().astype("int64")
            out.loc[matched_mask, "agg_sell_trade_count"] = sell.loc[matched_mask].astype("int64")
            out.loc[matched_mask, "agg_trade_count"] = (
                out.loc[matched_mask, "agg_buy_trade_count"].astype("int64")
                + out.loc[matched_mask, "agg_sell_trade_count"].astype("int64")
            ).astype("int64")
        for total_col, buy_col, sell_col in [
            ("agg_volume", "agg_buy_volume", "agg_sell_volume"),
            ("agg_notional", "agg_buy_notional", "agg_sell_notional"),
        ]:
            if total_col in out.columns and buy_col in out.columns:
                total = pd.to_numeric(out[total_col], errors="coerce").astype("float64")
                buy = pd.to_numeric(out[buy_col], errors="coerce").astype("float64")
                sell = (total - buy).clip(lower=0.0)
                out[buy_col] = buy
                out[sell_col] = sell
                out[total_col] = buy + sell
        # Recompute ratios from normalized additive components.
        if all(c in out.columns for c in ["agg_notional", "agg_volume"]):
            out["agg_vwap"] = out["agg_notional"] / out["agg_volume"].replace(0, pd.NA)
        if all(c in out.columns for c in ["agg_buy_notional", "agg_buy_volume"]):
            out["agg_buy_vwap"] = out["agg_buy_notional"] / out["agg_buy_volume"].replace(0, pd.NA)
        if all(c in out.columns for c in ["agg_sell_notional", "agg_sell_volume"]):
            out["agg_sell_vwap"] = out["agg_sell_notional"] / out["agg_sell_volume"].replace(0, pd.NA)
        if all(c in out.columns for c in ["agg_buy_trade_count", "agg_sell_trade_count", "agg_trade_count"]):
            out["agg_trade_imbalance_count"] = (out["agg_buy_trade_count"] - out["agg_sell_trade_count"]) / pd.to_numeric(out["agg_trade_count"], errors="coerce").replace(0, pd.NA)
        if all(c in out.columns for c in ["agg_buy_volume", "agg_sell_volume", "agg_volume"]):
            out["agg_volume_imbalance"] = (out["agg_buy_volume"] - out["agg_sell_volume"]) / pd.to_numeric(out["agg_volume"], errors="coerce").replace(0, pd.NA)
        if all(c in out.columns for c in ["agg_buy_notional", "agg_sell_notional", "agg_notional"]):
            out["agg_notional_imbalance"] = (out["agg_buy_notional"] - out["agg_sell_notional"]) / pd.to_numeric(out["agg_notional"], errors="coerce").replace(0, pd.NA)
        return out

    def _binance_interval_to_polars_every(self, interval: str) -> str:
        match = re.fullmatch(r"(\d+)([mhdw])", interval)
        if not match:
            raise SilverMergeError(f"Intervalle Binance non supporté pour agrégation Polars: {interval}")
        return f"{int(match.group(1))}{match.group(2)}"

    def _binance_interval_to_pandas_freq(self, interval: str) -> str:
        match = re.fullmatch(r"(\d+)([mhdwM])", interval)
        if not match:
            raise SilverMergeError(f"Intervalle Binance non supporté pour aggTrades: {interval}")
        value = int(match.group(1))
        unit = match.group(2)
        if value <= 0:
            raise SilverMergeError(f"Intervalle Binance invalide pour aggTrades: {interval}")
        if unit == "m":
            return f"{value}min"
        if unit == "h":
            return f"{value}h"
        if unit == "d":
            return f"{value}D"
        if unit == "w":
            return f"{value}W-MON"
        raise SilverMergeError(
            f"Agrégation aggTrades non supportée pour interval={interval}. Les intervalles mensuels (M) nécessitent un calendrier spécifique."
        )


    def _infer_bar_delta(self, df: pd.DataFrame) -> Optional[pd.Timedelta]:
        if df.empty or "timestamp" not in df.columns:
            return None
        work = df.copy()
        work["timestamp"] = self._coerce_timestamp_ns_utc(work["timestamp"])
        work = work.loc[work["timestamp"].notna()].sort_values([c for c in ["symbol", "timestamp"] if c in work.columns], kind="stable")
        if len(work) < 2:
            return None
        if "symbol" in work.columns:
            diffs = work.groupby("symbol", sort=False)["timestamp"].diff()
        else:
            diffs = work["timestamp"].diff()
        diffs = diffs.dropna()
        diffs = diffs[diffs > pd.Timedelta(0)]
        if diffs.empty:
            return None
        try:
            return pd.Timedelta(diffs.median())
        except Exception as exc:
            logger.debug("Fallback inférence fréquence snapshot indisponible: cause=%s", exc)
            return None


    def _find_bar_close_time_column(self, df: pd.DataFrame, source_name: str) -> str | None:
        candidates = [
            "close_time",
            f"{source_name}_close_time",
            "mark_close_time",
            "index_close_time",
            "premium_close_time",
            "spot_close_time",
        ]
        for col in candidates:
            if col in df.columns:
                return col
        return None

    def _attach_bar_availability_columns(
        self,
        df: pd.DataFrame,
        *,
        source_name: str,
        close_time_col: str | None = None,
        publication_lag: str = "0s",
    ) -> pd.DataFrame:
        if "timestamp" not in df.columns:
            raise SilverMergeError(f"Source {source_name}: timestamp manquant pour disponibilité bar")
        out = df.copy()
        out["timestamp"] = self._coerce_timestamp_ns_utc(out["timestamp"])
        out["bar_open_time"] = out["timestamp"]
        lag = pd.Timedelta(publication_lag or "0s")
        if lag < pd.Timedelta(0):
            raise SilverMergeError(f"Source {source_name}: publication_lag bar négatif interdit")
        if close_time_col and close_time_col in out.columns:
            close_ts = self._coerce_timestamp_ns_utc(out[close_time_col])
        else:
            delta = self._infer_bar_delta(out) or pd.Timedelta("1h")
            close_ts = out["timestamp"] + delta
            # Event-driven hourly aggregates (aggTrades/bookTicker) are stored
            # with `timestamp` as bar open, while the Binance Silver decision row
            # is labelled at bar close (open + interval - 1 ms). Without this
            # 1 ms adjustment, strict zero-tolerance PIT merges can miss the row
            # and later rescue values without proper availability audit columns.
            if source_name.lower() in {"aggtrades", "bookticker"}:
                close_ts = close_ts - pd.Timedelta(milliseconds=1)
        out["bar_close_time"] = close_ts
        invalid_close = int(out["bar_close_time"].isna().sum())
        if invalid_close:
            raise SilverMergeError(f"Source {source_name}: bar_close_time invalide (count={invalid_close})")
        before_open = int((out["bar_close_time"] < out["bar_open_time"]).fillna(False).sum())
        if before_open:
            raise SilverMergeError(f"Source {source_name}: bar_close_time antérieur au bar_open_time (count={before_open})")
        out["feature_available_at"] = out["bar_close_time"] + lag
        leak_at_open = int((out["feature_available_at"] < out["bar_close_time"]).fillna(False).sum())
        if leak_at_open:
            raise SilverMergeError(f"Source {source_name}: feature_available_at antérieur au bar_close_time (count={leak_at_open})")
        return out

    def _merge_snapshot_bar_source(self, left: pd.DataFrame, right: pd.DataFrame, *, source_name: str) -> pd.DataFrame:
        """Causally merge liquidation snapshot bars into the Silver base frame.

        Contract and timestamp semantics are deliberately strict:
        - snapshot bar ``timestamp`` is treated as *bar open*;
        - the bar is considered knowable only at ``liq_published_at`` when
          present, otherwise at ``timestamp + inferred_bar_delta``;
        - joins are backward-only on publication time;
        - no exact-open merge and no nearest rescue are allowed.

        This means a 10:00-10:15 liquidation bar can first be used by the
        10:15 base row, never by the 10:00 row.
        """
        left_norm = self._normalize_timeseries_frame(left, source_name=f"Snapshot left/{source_name}", expected_symbol=None)
        if "timestamp" not in right.columns:
            raise SilverMergeError(f"Snapshot {source_name}: colonne timestamp manquante")

        right_norm = right.copy()
        right_norm["timestamp"] = self._coerce_timestamp_ns_utc(right_norm["timestamp"])
        right_norm = right_norm.loc[right_norm["timestamp"].notna()].copy()
        if right_norm.empty:
            return left_norm
        if "symbol" in right_norm.columns:
            right_norm[f"_{source_name}_source_symbol"] = right_norm["symbol"].astype("string").str.upper()
        right_norm = right_norm.drop(columns=["symbol"], errors="ignore")
        right_norm = right_norm.sort_values("timestamp", kind="stable").drop_duplicates(subset=["timestamp"], keep="last").reset_index(drop=True)

        left_sorted = left_norm.sort_values("timestamp", kind="stable").reset_index(drop=True)
        left_delta = self._infer_bar_delta(left_sorted)
        right_delta = self._infer_bar_delta(right_norm)
        bar_delta = right_delta or left_delta or pd.Timedelta("1h")
        tolerance = max(bar_delta, left_delta or bar_delta)
        published_col = f"_{source_name}_published_at"
        source_ts_col = f"_{source_name}_source_timestamp"

        right_published = right_norm.copy()
        right_published[source_ts_col] = right_published["timestamp"]

        explicit_published_col = f"{source_name}_published_at"
        generic_published_col = "liq_published_at"
        if explicit_published_col in right_published.columns:
            right_published[published_col] = self._coerce_timestamp_ns_utc(right_published[explicit_published_col])
        elif generic_published_col in right_published.columns:
            right_published[published_col] = self._coerce_timestamp_ns_utc(right_published[generic_published_col])
        else:
            right_published[published_col] = right_published["timestamp"] + bar_delta

        invalid_pub = int(right_published[published_col].isna().sum())
        if invalid_pub:
            raise SilverMergeError(f"Snapshot {source_name}: published_at invalide (count={invalid_pub})")
        lookahead_pub = int((right_published[published_col] < right_published["timestamp"]).sum())
        if lookahead_pub:
            raise SilverMergeError(f"Snapshot {source_name}: published_at antérieur au bar open (count={lookahead_pub})")

        merged = pd.merge_asof(
            left_sorted.sort_values("timestamp", kind="stable"),
            right_published.sort_values(published_col, kind="stable"),
            left_on="timestamp",
            right_on=published_col,
            direction="backward",
            tolerance=tolerance,
        )

        if "timestamp_y" in merged.columns and "timestamp_x" in merged.columns:
            merged = merged.drop(columns=["timestamp_y"]).rename(columns={"timestamp_x": "timestamp"})
        matched = int(merged[source_ts_col].notna().sum()) if source_ts_col in merged.columns else 0
        coverage = float(matched / max(len(merged), 1))
        negative_age = int(((merged["timestamp"] - merged[published_col]).dt.total_seconds() < 0).sum()) if published_col in merged.columns else 0
        if negative_age:
            raise SilverMergeError(f"Snapshot {source_name}: merge PIT non causal détecté (negative_age={negative_age})")
        logger.info(
            "Merge liquidation causal-published-only %s: matched=%s coverage=%.4f left_delta=%s right_delta=%s tolerance=%s",
            source_name,
            matched,
            coverage,
            left_delta,
            right_delta,
            tolerance,
        )
        return merged.drop(columns=[published_col, source_ts_col], errors="ignore")

    def _event_bar_bucket(self, ts: pd.Series, delta: pd.Timedelta, shift: pd.Timedelta | None = None) -> pd.Series:
        """Return a stable integer bucket for bar joins.

        The bucket is based on UTC epoch nanoseconds and the target bar delta.
        ``shift`` is used only as a defensive retry for event-driven bars that
        are labelled at bar close instead of bar open.
        """
        values = self._coerce_timestamp_ns_utc(ts)
        if shift is not None and shift != pd.Timedelta(0):
            values = values + shift
        ns = values.astype("int64")
        delta_ns = int(delta.value)
        if delta_ns <= 0:
            raise SilverMergeError("Delta de bar invalide pour merge event-driven")
        return pd.Series(ns // delta_ns, index=getattr(ts, "index", None), dtype="Int64")


    def _merge_event_bar_source_by_position_if_safe(
        self,
        left_norm: pd.DataFrame,
        right_norm: pd.DataFrame,
        *,
        right_value_cols: list[str],
        source_name: str,
        bar_delta: pd.Timedelta,
    ) -> tuple[pd.DataFrame, int, str] | None:
        """Attach event bars by ordinal position only when calendar safety is provable.

        This is intentionally conservative: it is used only after exact/bucket
        joins matched zero rows, both sides have the same row count, the same
        mono-symbol universe, strictly monotonic timestamps, and a constant bar
        spacing compatible with the requested interval.  It protects production
        runs from a complete event-source silent drop while avoiding unsafe
        partial positional merges.
        """
        if left_norm.empty or right_norm.empty or len(left_norm) != len(right_norm):
            return None
        if "symbol" not in left_norm.columns or "symbol" not in right_norm.columns:
            return None
        left_symbols = sorted(left_norm["symbol"].dropna().astype(str).unique().tolist())
        right_symbols = sorted(right_norm["symbol"].dropna().astype(str).unique().tolist())
        if len(left_symbols) != 1 or left_symbols != right_symbols:
            return None

        left_sorted = left_norm.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        right_sorted = right_norm.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
        if not left_sorted["timestamp"].is_monotonic_increasing or not right_sorted["timestamp"].is_monotonic_increasing:
            return None

        def _constant_step_ok(frame: pd.DataFrame) -> bool:
            if len(frame) <= 1:
                return True
            diffs = frame["timestamp"].diff().dropna()
            if diffs.empty:
                return True
            # The dominant event/bar spacing must be exactly the target interval.
            return bool((diffs == bar_delta).all())

        if not _constant_step_ok(left_sorted) or not _constant_step_ok(right_sorted):
            return None

        value_cols = [c for c in right_value_cols if c in right_sorted.columns and c not in {"timestamp", "symbol"}]
        if not value_cols:
            return None
        merged = left_sorted.copy()
        for col in value_cols:
            if col in merged.columns:
                # Avoid overwriting base/source columns if a future dataset shares
                # a name; event-driven columns are currently source-prefixed or
                # unique, but keep this defensive.
                continue
            merged[col] = right_sorted[col].to_numpy(copy=False)
        matched = int(merged[value_cols].notna().any(axis=1).sum())
        if matched <= 0:
            return None
        logger.warning(
            "Merge event-driven positional rescue %s: matched=%s coverage=%.4f left_min=%s right_min=%s left_max=%s right_max=%s",
            source_name,
            matched,
            float(matched / max(len(merged), 1)),
            left_sorted["timestamp"].min(),
            right_sorted["timestamp"].min(),
            left_sorted["timestamp"].max(),
            right_sorted["timestamp"].max(),
        )
        return merged, matched, "ordinal_position_same_symbol_same_length_same_bar_delta"

    def _merge_event_bar_source_by_bucket(
        self,
        left_norm: pd.DataFrame,
        right_norm: pd.DataFrame,
        *,
        right_value_cols: list[str],
        source_name: str,
    ) -> tuple[pd.DataFrame, int, str]:
        """Fallback robust for event-driven bar sources.

        Exact timestamp equality is intentionally tried first in _merge_bar_source.
        This fallback joins by canonical interval bucket and then retries with
        right timestamps shifted one bar backward. The second pass protects
        against accidental close-labelled event bars while keeping the output
        timestamp from the left/base klines frame.
        """
        left_delta = self._infer_bar_delta(left_norm) or pd.Timedelta("1h")
        right_delta = self._infer_bar_delta(right_norm) or left_delta
        bar_delta = left_delta if left_delta >= right_delta else right_delta

        def _count(frame: pd.DataFrame) -> int:
            present_cols = [c for c in right_value_cols if c in frame.columns]
            if not present_cols:
                return 0
            return int(frame[present_cols].notna().any(axis=1).sum())

        left_key = left_norm.copy()
        left_key["_event_bar_bucket"] = self._event_bar_bucket(left_key["timestamp"], bar_delta)

        # Do not floor arbitrary intrabar timestamps into a base bar: that would
        # incorrectly merge a 00:30-labelled source into the 00:00 bar. The only
        # safe fallback after exact-open matching is close-label rescue: source
        # timestamps already aligned to the interval boundary and shifted back
        # by exactly one bar.
        right_remainder = (self._coerce_timestamp_ns_utc(right_norm["timestamp"]).astype("int64") % int(bar_delta.value))
        if bool((right_remainder != 0).any()):
            return left_norm.copy(), 0, "no_bucket_fallback_unaligned_source_timestamps"

        attempts: list[tuple[str, pd.Timedelta]] = [
            ("bucket_on_epoch_interval_no_shift", pd.Timedelta(0)),
            ("bucket_on_epoch_interval_right_shifted_minus_one_bar", -bar_delta),
        ]
        best_merged: pd.DataFrame | None = None
        best_matched = 0
        best_semantics = "bucket_on_epoch_interval"

        for semantics, shift in attempts:
            right_key = right_norm.copy()
            right_key["_event_bar_bucket"] = self._event_bar_bucket(right_key["timestamp"], bar_delta, shift=shift)
            right_key = right_key.sort_values(["symbol", "_event_bar_bucket", "timestamp"], kind="stable")
            right_key = right_key.drop_duplicates(subset=["symbol", "_event_bar_bucket"], keep="last")
            right_key = right_key.drop(columns=["timestamp"], errors="ignore")
            candidate = left_key.merge(right_key, on=["symbol", "_event_bar_bucket"], how="left", validate="one_to_one")
            candidate = candidate.drop(columns=["_event_bar_bucket"], errors="ignore")
            matched = _count(candidate)
            if matched > best_matched:
                best_merged = candidate
                best_matched = matched
                best_semantics = semantics

        # Last-resort but still deterministic rescue for dense event bars.
        # Some historical Binance event aggregations can come back with bar labels
        # that are internally monotonic but not directly comparable to the base
        # klines labels after parquet/polars timezone roundtrips.  If both frames
        # are mono-symbol, strictly monotonic, same length, and the inferred bar
        # step is identical, row-order corresponds to the same requested calendar
        # grid.  In that very narrow case we attach the event columns by ordinal
        # position instead of silently dropping all event data.
        if best_matched == 0:
            positional = self._merge_event_bar_source_by_position_if_safe(
                left_norm,
                right_norm,
                right_value_cols=right_value_cols,
                source_name=source_name,
                bar_delta=bar_delta,
            )
            if positional is not None:
                best_merged, best_matched, best_semantics = positional

        if best_merged is None:
            best_merged = left_norm.copy()
        if best_matched > 0:
            logger.info(
                "Merge event-driven fallback %s: semantics=%s matched=%s coverage=%.4f",
                source_name,
                best_semantics,
                best_matched,
                float(best_matched / max(len(best_merged), 1)),
            )
        return best_merged, best_matched, best_semantics


    def _merge_event_bar_source_by_order_rescue_unconditional(
        self,
        left: pd.DataFrame,
        right: pd.DataFrame,
        *,
        source_name: str,
    ) -> tuple[pd.DataFrame, dict[str, Any]] | None:
        """Final deterministic rescue for dense event bars.

        This runs *before* the anti-silent-drop guard.  It is deliberately
        narrow: same row count, same single-symbol universe, monotonic timestamps
        on both sides.  It does not infer alpha; it only attaches already
        aggregated event bars to the same requested bar grid when timestamp
        equality/bucket joins failed because of timezone/unit/label drift.
        """
        if left is None or right is None or left.empty or right.empty:
            return None
        left_norm = self._normalize_timeseries_frame(left, source_name=f"Source left/{source_name}/order_rescue", expected_symbol=None)
        right_norm = self._normalize_timeseries_frame(right, source_name=f"Source {source_name}/order_rescue", expected_symbol=None)
        if len(left_norm) != len(right_norm):
            return None
        left_symbols = sorted(left_norm["symbol"].dropna().astype(str).unique().tolist())
        right_symbols = sorted(right_norm["symbol"].dropna().astype(str).unique().tolist())
        if len(left_symbols) != 1 or left_symbols != right_symbols:
            return None
        if not left_norm["timestamp"].is_monotonic_increasing or not right_norm["timestamp"].is_monotonic_increasing:
            return None
        value_cols = [c for c in right_norm.columns if c not in {"timestamp", "symbol"}]
        if not value_cols:
            return None
        out = left_norm.copy()
        for col in value_cols:
            if col in out.columns:
                # At this stage the failed merge created all-null event columns.
                # Overwrite them only for the positional rescue path.
                out[col] = right_norm[col].to_numpy(copy=False)
            else:
                out[col] = right_norm[col].to_numpy(copy=False)
        matched = int(out[value_cols].notna().any(axis=1).sum())
        if matched <= 0:
            return None
        diagnostics = {
            "source_name": source_name,
            "strict_feature_availability": False,
            "merge_semantics": "order_rescue_same_symbol_same_row_count_after_failed_exact_bucket",
            "matched_rows": matched,
            "coverage": float(matched / max(len(out), 1)),
            "left_timestamp_min": str(left_norm["timestamp"].min()),
            "left_timestamp_max": str(left_norm["timestamp"].max()),
            "right_timestamp_min": str(right_norm["timestamp"].min()),
            "right_timestamp_max": str(right_norm["timestamp"].max()),
        }
        logger.warning(
            "Merge event-driven final order rescue %s: matched=%s coverage=%.4f left_min=%s right_min=%s",
            source_name, matched, diagnostics["coverage"], diagnostics["left_timestamp_min"], diagnostics["right_timestamp_min"]
        )
        return out, diagnostics

    def _merge_bar_source(
        self,
        left: pd.DataFrame,
        right: pd.DataFrame,
        *,
        source_name: str,
        strict_feature_availability: bool = False,
        bar_publication_lag: str = "0s",
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        if not strict_feature_availability:
            # First try the strict exact bar-open join. If an event-driven source
            # (aggTrades/bookTicker) still matches 0 rows while it clearly has
            # bars, retry with an interval bucket key. This avoids silent drops
            # caused by tiny dtype/unit drift or by bars labelled at the close
            # rather than the open by an upstream aggregation engine.
            left_norm = self._normalize_timeseries_frame(left, source_name=f"Source left/{source_name}", expected_symbol=None)
            right_norm = self._normalize_timeseries_frame(right, source_name=f"Source {source_name}", expected_symbol=None)
            right_value_cols = [c for c in right_norm.columns if c not in {"timestamp", "symbol"}]

            def _count_matches(frame: pd.DataFrame) -> int:
                if not right_value_cols:
                    return 0
                present_cols = [c for c in right_value_cols if c in frame.columns]
                if not present_cols:
                    return 0
                return int(frame[present_cols].notna().any(axis=1).sum())

            merged = left_norm.merge(right_norm, on=["timestamp", "symbol"], how="left", validate="one_to_one")
            matched_rows = _count_matches(merged)
            merge_semantics = "exact_on_normalized_bar_open_timestamp"

            if not right_norm.empty and source_name in {"aggtrades", "bookticker"}:
                fallback_merged, fallback_matched, fallback_semantics = self._merge_event_bar_source_by_bucket(
                    left_norm,
                    right_norm,
                    right_value_cols=right_value_cols,
                    source_name=source_name,
                )
                if fallback_matched > matched_rows:
                    merged = fallback_merged
                    matched_rows = fallback_matched
                    merge_semantics = fallback_semantics

            diagnostics = {
                "source_name": source_name,
                "strict_feature_availability": False,
                "merge_semantics": merge_semantics,
                "matched_rows": matched_rows,
                "coverage": float(matched_rows / max(len(merged), 1)),
            }
            if matched_rows == 0 and not right_norm.empty:
                diagnostics["left_timestamp_min"] = str(left_norm["timestamp"].min())
                diagnostics["left_timestamp_max"] = str(left_norm["timestamp"].max())
                diagnostics["right_timestamp_min"] = str(right_norm["timestamp"].min())
                diagnostics["right_timestamp_max"] = str(right_norm["timestamp"].max())
                diagnostics["left_symbol_sample"] = sorted(left_norm["symbol"].dropna().astype(str).unique().tolist())[:5]
                diagnostics["right_symbol_sample"] = sorted(right_norm["symbol"].dropna().astype(str).unique().tolist())[:5]
            return merged, diagnostics

        left_sorted = self._normalize_timeseries_frame(left, source_name=f"Source left/{source_name}", expected_symbol=None)
        right_sorted = self._normalize_timeseries_frame(right, source_name=f"Source {source_name}", expected_symbol=None)
        right_prepared = self._attach_bar_availability_columns(
            right_sorted,
            source_name=source_name,
            close_time_col=self._find_bar_close_time_column(right_sorted, source_name),
            publication_lag=bar_publication_lag,
        )
        source_ts_col = f"_{source_name}_bar_open_time"
        source_close_col = f"_{source_name}_bar_close_time"
        source_available_col = f"_{source_name}_feature_available_at"
        # ``timestamp`` and ``bar_open_time`` carry the same source-open
        # semantics after _attach_bar_availability_columns(). Keep only one
        # source-prefixed open-time column to avoid duplicate names.
        right_merge = right_prepared.drop(columns=["bar_open_time"], errors="ignore").rename(columns={
            "timestamp": source_ts_col,
            "bar_close_time": source_close_col,
            "feature_available_at": source_available_col,
        })
        # Keep source temporal metadata source-prefixed so pandas never creates
        # bar_open_time_x/bar_open_time_y suffixes during strict asof joins.
        right_merge[source_available_col] = self._coerce_timestamp_ns_utc(right_merge[source_available_col])
        right_merge[source_ts_col] = self._coerce_timestamp_ns_utc(right_merge[source_ts_col])
        if source_close_col in right_merge.columns:
            right_merge[source_close_col] = self._coerce_timestamp_ns_utc(right_merge[source_close_col])
        right_dup = int(right_merge.duplicated(subset=["symbol", source_available_col], keep=False).sum())
        if right_dup:
            raise SilverMergeError(f"Source {source_name}: doublons feature_available_at avant merge strict (count={right_dup})")
        merged = pd.merge_asof(
            left_sorted.sort_values("timestamp", kind="stable"),
            right_merge.sort_values(source_available_col, kind="stable"),
            left_on="timestamp",
            right_on=source_available_col,
            by="symbol",
            direction="backward",
            tolerance=pd.Timedelta(0),
        )
        negative = int(((merged["timestamp"] - merged[source_available_col]).dt.total_seconds() < 0).fillna(False).sum()) if source_available_col in merged.columns else 0
        if negative:
            raise SilverMergeError(f"Source {source_name}: fuite temporelle détectée en merge bar strict (negative_availability_age={negative})")
        matched = int(merged[source_available_col].notna().sum()) if source_available_col in merged.columns else 0
        diagnostics = {
            "source_name": source_name,
            "strict_feature_availability": True,
            "merge_semantics": "asof_on_feature_available_at_direction_backward_tolerance_0",
            "matched_rows": matched,
            "coverage": float(matched / max(len(merged), 1)),
            "negative_availability_age_count": negative,
            "bar_publication_lag": bar_publication_lag,
        }
        return merged, diagnostics

    def _merge_asof_causal(self, left: pd.DataFrame, right: pd.DataFrame, tolerance: Optional[str], source_name: str, expected_symbol: str, publication_lag: str = "0s", pit_as_of: pd.Timestamp | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
        if "timestamp" not in left.columns or "timestamp" not in right.columns:
            raise SilverMergeError("timestamp manquant pour merge_asof")
        if "symbol" not in left.columns or "symbol" not in right.columns:
            raise SilverMergeError("symbol manquant pour merge_asof")

        left_sorted = self._normalize_timeseries_frame(left, source_name=f"Source left/{source_name}", expected_symbol=expected_symbol)
        left_dup_count = int(left_sorted.duplicated(subset=["symbol", "timestamp"], keep=False).sum())
        if left_dup_count > 0:
            raise SilverMergeError(f"Source left/{source_name}: doublons temporels détectés avant merge_asof (count={left_dup_count})")
        right_sorted = self._prepare_asof_right(right, source_name=source_name, expected_symbol=expected_symbol)
        right_sorted = prepare_pit_source(right_sorted, source_name=source_name, publication_lag=publication_lag, pit_as_of=pit_as_of)
        if f"_{source_name}_published_at" not in right_sorted.columns:
            raise SilverMergeError(f"Source {source_name}: colonne de publication PIT absente")
        right_sorted[f"_{source_name}_published_at"] = self._coerce_timestamp_ns_utc(right_sorted[f"_{source_name}_published_at"])
        if int(right_sorted[f"_{source_name}_published_at"].isna().sum()) > 0:
            raise SilverMergeError(f"Source {source_name}: published_at invalide après PIT")

        source_ts_col = f"_{source_name}_source_timestamp"
        published_col = f"_{source_name}_published_at"
        age_col = f"_{source_name}_age_seconds"
        right_merge = right_sorted.rename(columns={"timestamp": source_ts_col})
        right_merge[source_ts_col] = self._coerce_timestamp_ns_utc(right_merge[source_ts_col])
        right_merge[published_col] = self._coerce_timestamp_ns_utc(right_merge[published_col])

        tolerance_delta = pd.Timedelta(tolerance) if tolerance is not None else None
        merged = pd.merge_asof(
            left_sorted,
            right_merge,
            left_on="timestamp",
            right_on=published_col,
            by="symbol",
            direction="backward",
            tolerance=tolerance_delta,
        )
        merged[age_col] = (merged["timestamp"] - merged[source_ts_col]).dt.total_seconds()
        diagnostics = self._build_staleness_stats(merged, source_name=source_name, tolerance=tolerance)
        logger.info("merge_asof causal %s: coverage=%.4f matched=%s negative_age=%s", source_name, diagnostics.get("coverage", 0.0), diagnostics.get("matched_rows", 0), diagnostics.get("negative_age_count", 0))
        diagnostics["pit_as_of"] = pit_as_of.isoformat() if pit_as_of is not None else None
        diagnostics["publication_lag"] = publication_lag
        return merged, diagnostics

    def _prepare_asof_right(self, right: pd.DataFrame, source_name: str, expected_symbol: str) -> pd.DataFrame:
        out = self._normalize_timeseries_frame(right, source_name=f"Source {source_name}", expected_symbol=expected_symbol)
        dup_mask = out.duplicated(subset=["symbol", "timestamp"], keep=False)
        dup_count = int(dup_mask.sum())
        if dup_count > 0:
            sample = out.loc[dup_mask, ["symbol", "timestamp"]].head(10).astype(str).to_dict(orient="records")
            raise SilverMergeError(f"Source {source_name}: doublons temporels détectés avant merge_asof (count={dup_count}, sample={sample})")
        return out

    def _build_staleness_stats(self, df: pd.DataFrame, source_name: str, tolerance: Optional[str]) -> dict[str, Any]:
        age_col = f"_{source_name}_age_seconds"
        source_ts_col = f"_{source_name}_source_timestamp"
        out: dict[str, Any] = {
            "source_name": source_name,
            "matched_rows": 0,
            "coverage": 0.0,
            "negative_age_count": 0,
            "tolerance": tolerance,
            "tolerance_seconds": self._tolerance_to_seconds(tolerance),
        }
        if age_col not in df.columns or source_ts_col not in df.columns or len(df) == 0:
            return out
        age = pd.to_numeric(df[age_col], errors="coerce")
        matched = age.dropna()
        out["matched_rows"] = int(len(matched))
        out["coverage"] = float(len(matched) / len(df)) if len(df) else 0.0
        out["negative_age_count"] = int((age < 0).fillna(False).sum())
        if not matched.empty:
            out["age_seconds_p50"] = float(matched.quantile(0.50))
            out["age_seconds_p95"] = float(matched.quantile(0.95))
            out["age_seconds_p99"] = float(matched.quantile(0.99))
            out["age_seconds_max"] = float(matched.max())
            out["source_timestamp_min"] = self._safe_iso(df[source_ts_col].dropna().min())
            out["source_timestamp_max"] = self._safe_iso(df[source_ts_col].dropna().max())
        return out

    def _tolerance_to_seconds(self, tolerance: Optional[str]) -> Optional[float]:
        if tolerance is None:
            return None
        return float(pd.Timedelta(tolerance).total_seconds())

    def _finalize_merged_frame(self, df: pd.DataFrame, symbol: str, interval: str) -> pd.DataFrame:
        out = df.copy()
        if "symbol" not in out.columns:
            out["symbol"] = symbol
        out["symbol"] = out["symbol"].astype("string").str.upper()
        out["interval"] = interval
        out["_storage_layer"] = "silver"
        out["_merge_version"] = "v3"
        if "timestamp" not in out.columns:
            raise SilverMergeError("Frame final silver sans colonne timestamp")
        out["timestamp"] = self._coerce_timestamp_ns_utc(out["timestamp"])
        if int(out["timestamp"].isna().sum()) > 0:
            raise SilverMergeError("Frame final silver contient des timestamps nuls ou invalides")
        out = out.sort_values("timestamp", kind="stable").reset_index(drop=True)
        if not bool(out["timestamp"].is_monotonic_increasing):
            raise SilverMergeError("Frame final silver non monotone sur timestamp")
        return out

    def _build_manifest(
        self,
        df: pd.DataFrame,
        symbol: str,
        interval: str,
        date_token: str,
        output_path: Path,
        qa_report: SilverQAReport,
        metrics_tolerance: str,
        funding_tolerance: str,
        source_presence: dict[str, bool],
        qa_policy: str,
        qa_decision: dict[str, Any],
        pit_config: dict[str, Any],
        source_diagnostics: dict[str, Any],
        strict_feature_availability: bool = False,
        bar_publication_lag: str = "0s",
    ) -> dict[str, Any]:
        negative_availability_age_count = self._manifest_negative_availability_age_count(df, source_diagnostics)
        research_safe = bool(strict_feature_availability) and int(negative_availability_age_count) == 0
        causality_verdict = {
            "sprint": "67_production_causal_hardening",
            "causality_status": "PASS" if research_safe else "WARN",
            "lookahead_risk": "LOW" if research_safe else "MEDIUM",
            "research_safe": bool(research_safe),
            "pit_safe": int(negative_availability_age_count) == 0,
            "strict_feature_availability": bool(strict_feature_availability),
            "bar_publication_lag": bar_publication_lag,
            "negative_age_count": int(negative_availability_age_count),
            "forward_debug_used": False,
            "required_for_ml_backtest": [
                "strict_feature_availability=True",
                "negative_age_count=0",
                "forward_debug_used=False",
            ],
        }
        return {
            "storage_layer": "silver",
            "schema_version": "v5",
            "merge_version": "v5",
            "symbol": symbol,
            "interval": interval,
            "date_token": date_token,
            "output_path": str(output_path),
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "columns": list(df.columns),
            "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
            "timestamp_min": self._safe_iso(df["timestamp"].min()) if "timestamp" in df.columns and len(df) else None,
            "timestamp_max": self._safe_iso(df["timestamp"].max()) if "timestamp" in df.columns and len(df) else None,
            "bar_open_time_min": self._safe_iso(df["bar_open_time"].min()) if "bar_open_time" in df.columns and len(df) else None,
            "bar_open_time_max": self._safe_iso(df["bar_open_time"].max()) if "bar_open_time" in df.columns and len(df) else None,
            "bar_close_time_min": self._safe_iso(df["bar_close_time"].min()) if "bar_close_time" in df.columns and len(df) else None,
            "bar_close_time_max": self._safe_iso(df["bar_close_time"].max()) if "bar_close_time" in df.columns and len(df) else None,
            "feature_available_at_min": self._safe_iso(df["feature_available_at"].min()) if "feature_available_at" in df.columns and len(df) else None,
            "feature_available_at_max": self._safe_iso(df["feature_available_at"].max()) if "feature_available_at" in df.columns and len(df) else None,
            "max_feature_available_at": self._safe_iso(df["feature_available_at"].max()) if "feature_available_at" in df.columns and len(df) else None,
            "decision_timestamp_min": self._safe_iso(df["decision_timestamp"].min()) if "decision_timestamp" in df.columns and len(df) else None,
            "decision_timestamp_max": self._safe_iso(df["decision_timestamp"].max()) if "decision_timestamp" in df.columns and len(df) else None,
            "strict_feature_availability": bool(strict_feature_availability),
            "bar_publication_lag": bar_publication_lag,
            "negative_availability_age_count": int(negative_availability_age_count),
            "causality_verdict": causality_verdict,
            "merge_config": {
                "base_dataset": "klines",
                "metrics_tolerance": metrics_tolerance,
                "funding_tolerance": funding_tolerance,
                "macro_tolerance": source_diagnostics.get("macro", {}).get("tolerance"),
                "macro_semantics": source_diagnostics.get("macro", {}).get("semantics"),
                "causal_merge": True,
                "direction": "backward",
                "strict_feature_availability": bool(strict_feature_availability),
                "bar_publication_lag": bar_publication_lag,
                "row_timestamp_semantics": "decision/feature_available_at" if strict_feature_availability else "bar_open_time",
                "aggtrades_aggregation": interval,
                "parquet_engine": self.parquet_engine,
                "aggtrades_engine": self.aggtrades_engine,
            },
            "source_presence": source_presence,
            "coverage_report": {
                "base_rows": int(len(df)),
                "metrics": self._build_staleness_stats(df, source_name="metrics", tolerance=metrics_tolerance),
                "funding": self._build_staleness_stats(df, source_name="funding", tolerance=funding_tolerance),
                "macro": source_diagnostics.get("macro", {}),
                "macro_dataset": source_diagnostics.get("macro", {}).get("dataset"),
            },
            "pit_config": pit_config,
            "source_diagnostics": source_diagnostics,
            "qa_report": {**qa_report.to_dict(), "qa_policy": qa_policy, "qa_decision": qa_decision},
            "write_state": "complete",
        }

    def _manifest_negative_availability_age_count(self, df: pd.DataFrame, source_diagnostics: dict[str, Any]) -> int:
        count = 0
        if {"timestamp", "feature_available_at"}.issubset(df.columns):
            try:
                count += int(((df["timestamp"] - df["feature_available_at"]).dt.total_seconds() < 0).fillna(False).sum())
            except Exception:
                pass
        for diag in source_diagnostics.values():
            if isinstance(diag, dict):
                count += int(diag.get("negative_availability_age_count", diag.get("negative_age_count", 0)) or 0)
        return int(count)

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
            raise SilverMergeError(
                f"État de bundle silver incohérent détecté: parquet={output_exists}, manifest={manifest_exists}, output={output_path}, manifest={manifest_path}"
            )
        if output_exists and manifest_exists and not overwrite:
            raise SilverMergeError(f"Le bundle existe déjà: {output_path}")

    def _atomic_write_bundle(self, df: pd.DataFrame, manifest: dict[str, Any], output_path: Path, manifest_path: Path) -> None:
        logger.info("Écriture atomique silver démarrée: %s", output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        temp_dir = Path(tempfile.mkdtemp(prefix=".silver_bundle_", dir=str(output_path.parent)))
        temp_output_path = temp_dir / output_path.name
        temp_manifest_path = temp_dir / manifest_path.name
        backup_output = output_path.with_suffix(output_path.suffix + ".bak")
        backup_manifest = manifest_path.with_suffix(manifest_path.suffix + ".bak")
        had_existing_bundle = output_path.exists() and manifest_path.exists()
        try:
            temp_manifest = dict(manifest)
            self._atomic_write_parquet(df, temp_output_path)
            temp_manifest["file_size_bytes"] = int(temp_output_path.stat().st_size)
            self._atomic_write_json(temp_manifest, temp_manifest_path)

            if had_existing_bundle:
                os.replace(output_path, backup_output)
                os.replace(manifest_path, backup_manifest)

            os.replace(temp_output_path, output_path)
            os.replace(temp_manifest_path, manifest_path)
            logger.info("Écriture atomique silver terminée: %s", output_path)
        except Exception as exc:
            recovery_errors: list[str] = []
            if backup_output.exists():
                try:
                    self._safe_unlink(output_path)
                    try:
                        os.replace(backup_output, output_path)
                    except OSError:
                        shutil.copy2(backup_output, output_path)
                        self._safe_unlink(backup_output)
                except Exception as restore_exc:
                    recovery_errors.append(f"restore_output={restore_exc}")
            if backup_manifest.exists():
                try:
                    self._safe_unlink(manifest_path)
                    try:
                        os.replace(backup_manifest, manifest_path)
                    except OSError:
                        shutil.copy2(backup_manifest, manifest_path)
                        self._safe_unlink(backup_manifest)
                except Exception as restore_exc:
                    recovery_errors.append(f"restore_manifest={restore_exc}")
            if not had_existing_bundle:
                self._safe_unlink(output_path)
                self._safe_unlink(manifest_path)
            recovery_suffix = f" | recovery_errors={'; '.join(recovery_errors)}" if recovery_errors else ""
            raise SilverMergeError(f"Erreur écriture bundle silver {output_path}: {exc}{recovery_suffix}") from exc
        finally:
            self._safe_unlink(backup_output)
            self._safe_unlink(backup_manifest)
            self._safe_rmtree(temp_dir)


    def _safe_iso(self, value) -> Optional[str]:
        if pd.isna(value):
            return None
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return str(value)

    def _bronze_path(self, dataset: str, symbol: str, interval: Optional[str], date_token: str) -> Path:
        interval_key = interval if interval else "na"
        year, month = self._extract_year_month(date_token)
        filename = self._build_filename(dataset, symbol, interval, date_token)
        return self.bronze_root / dataset / symbol / interval_key / year / month / f"{filename}.parquet"

    def _output_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = self._extract_year_month(date_token)
        filename = f"silver_merged_{symbol}_{interval}_{date_token}.parquet"
        output_dir = self.silver_root / symbol / interval / year / month
        output_dir.mkdir(parents=True, exist_ok=True)
        return output_dir / filename

    def _build_filename(self, dataset: str, symbol: str, interval: Optional[str], date_token: str) -> str:
        return f"{dataset}_{symbol}_{interval}_{date_token}" if interval else f"{dataset}_{symbol}_{date_token}"

    def _extract_year_month(self, date_token: str) -> tuple[str, str]:
        parts = date_token.split("-")
        if len(parts) == 3:
            return parts[0], parts[1]
        if len(parts) == 2:
            return parts[0], parts[1]
        raise SilverMergeError(f"date_token invalide: {date_token}")

    def _atomic_write_parquet(self, df: pd.DataFrame, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="wb", suffix=".parquet.tmp", dir=str(path.parent), delete=False) as tmp:
            tmp_path = Path(tmp.name)
        try:
            df.to_parquet(tmp_path, index=False)
            os.replace(tmp_path, path)
        except (OSError, ValueError, ImportError) as exc:
            self._safe_unlink(tmp_path)
            raise SilverMergeError(f"Erreur écriture parquet {path}: {exc}") from exc


    def _json_safe(self, value):
        if isinstance(value, dict):
            return {str(k): self._json_safe(v) for k, v in value.items()}
        if isinstance(value, (list, tuple, set)):
            return [self._json_safe(v) for v in value]
        if pd.isna(value):
            return None
        if hasattr(value, "item") and callable(getattr(value, "item")):
            try:
                return self._json_safe(value.item())
            except (TypeError, ValueError, AttributeError):
                return str(value)
        if hasattr(value, "isoformat"):
            try:
                return value.isoformat()
            except (TypeError, ValueError, AttributeError):
                return str(value)
        return value

    def _atomic_write_json(self, data: dict, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json.tmp", dir=str(path.parent), delete=False, encoding="utf-8") as tmp:
            tmp_path = Path(tmp.name)
        try:
            with tmp_path.open("w", encoding="utf-8") as f:
                json.dump(self._json_safe(data), f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, path)
        except (OSError, TypeError, ValueError) as exc:
            self._safe_unlink(tmp_path)
            raise SilverMergeError(f"Erreur écriture manifest {path}: {exc}") from exc
