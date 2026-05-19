from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)

try:
    import polars as pl
except Exception as exc:  # pragma: no cover
    logger.info("Polars indisponible pour bookTickerBars; fallback pandas activé. cause=%s", exc)
    pl = None


class BookTickerBarsError(Exception):
    pass


@dataclass(frozen=True)
class BookTickerBarsConfig:
    interval: str = "1h"
    symbol_col: str = "symbol"
    time_col: str = "timestamp"
    bid_price_col: str = "best_bid_price"
    bid_qty_col: str = "best_bid_qty"
    ask_price_col: str = "best_ask_price"
    ask_qty_col: str = "best_ask_qty"
    require_symbol: bool = True


def build_bookticker_bars(df: pd.DataFrame, cfg: Optional[BookTickerBarsConfig] = None) -> pd.DataFrame:
    cfg = cfg or BookTickerBarsConfig()
    if df is None or df.empty:
        cols = ["timestamp", "symbol", "book_has_data"] if cfg.require_symbol else ["timestamp", "book_has_data"]
        return pd.DataFrame(columns=cols)
    normalized = _normalize_bookticker_df(df, cfg)
    if normalized.empty:
        cols = ["timestamp", "symbol", "book_has_data"] if cfg.require_symbol else ["timestamp", "book_has_data"]
        return pd.DataFrame(columns=cols)
    if pl is not None:
        try:
            return _build_bookticker_bars_polars(normalized, cfg)
        except Exception as exc:
            logger.warning("Fallback bookTickerBars Polars->Pandas activé: interval=%s rows=%s cause=%s", cfg.interval, len(normalized), exc)
            return _build_bookticker_bars_pandas(normalized, cfg)
    return _build_bookticker_bars_pandas(normalized, cfg)


def _normalize_bookticker_df(df: pd.DataFrame, cfg: BookTickerBarsConfig) -> pd.DataFrame:
    required = {cfg.time_col, cfg.bid_price_col, cfg.bid_qty_col, cfg.ask_price_col, cfg.ask_qty_col}
    if cfg.require_symbol:
        required.add(cfg.symbol_col)
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise BookTickerBarsError(f"Colonnes manquantes pour bookTickerBars: {missing}")

    out = df.copy()
    out[cfg.time_col] = pd.to_datetime(out[cfg.time_col], utc=True, errors="coerce")
    for col in [cfg.bid_price_col, cfg.bid_qty_col, cfg.ask_price_col, cfg.ask_qty_col]:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    if cfg.require_symbol:
        out[cfg.symbol_col] = out[cfg.symbol_col].astype("string").str.upper()

    out = out.loc[
        out[cfg.time_col].notna()
        & out[cfg.bid_price_col].notna()
        & out[cfg.ask_price_col].notna()
        & out[cfg.bid_qty_col].notna()
        & out[cfg.ask_qty_col].notna()
        & (out[cfg.bid_price_col] > 0)
        & (out[cfg.ask_price_col] > 0)
        & (out[cfg.bid_qty_col] >= 0)
        & (out[cfg.ask_qty_col] >= 0)
        & (out[cfg.ask_price_col] >= out[cfg.bid_price_col])
    ].copy()
    if out.empty:
        return out

    out["mid_price"] = (out[cfg.bid_price_col] + out[cfg.ask_price_col]) / 2.0
    out["spread_abs"] = out[cfg.ask_price_col] - out[cfg.bid_price_col]
    out["spread_pct"] = out["spread_abs"] / out["mid_price"].where(out["mid_price"] != 0)
    denom = out[cfg.bid_qty_col] + out[cfg.ask_qty_col]
    out["imbalance"] = out[cfg.bid_qty_col] / denom.where(denom != 0)
    out["microprice"] = (
        out[cfg.ask_price_col] * out[cfg.bid_qty_col] + out[cfg.bid_price_col] * out[cfg.ask_qty_col]
    ) / denom.where(denom != 0)
    sort_cols = [cfg.symbol_col, cfg.time_col] if cfg.require_symbol else [cfg.time_col]
    return out.sort_values(sort_cols, kind="stable").reset_index(drop=True)


def _build_bookticker_bars_pandas(df: pd.DataFrame, cfg: BookTickerBarsConfig) -> pd.DataFrame:
    freq = _interval_to_pandas_freq(cfg.interval)
    data = df.copy()
    grouped = data.groupby(
        ([cfg.symbol_col, pd.Grouper(key=cfg.time_col, freq=freq, label="left", closed="left")] if cfg.require_symbol else [pd.Grouper(key=cfg.time_col, freq=freq, label="left", closed="left")]),
        sort=True,
    )
    out = grouped.agg(
        book_last_bid_price=(cfg.bid_price_col, "last"),
        book_last_bid_qty=(cfg.bid_qty_col, "last"),
        book_last_ask_price=(cfg.ask_price_col, "last"),
        book_last_ask_qty=(cfg.ask_qty_col, "last"),
        book_last_mid_price=("mid_price", "last"),
        book_last_spread_abs=("spread_abs", "last"),
        book_last_spread_pct=("spread_pct", "last"),
        book_imbalance_last=("imbalance", "last"),
        book_microprice_last=("microprice", "last"),
        book_spread_open=("spread_abs", "first"),
        book_spread_high=("spread_abs", "max"),
        book_spread_low=("spread_abs", "min"),
        book_spread_close=("spread_abs", "last"),
        book_spread_mean=("spread_abs", "mean"),
        book_spread_std=("spread_abs", lambda s: s.std(ddof=0)),
        book_spread_median=("spread_abs", "median"),
        book_bid_price_mean=(cfg.bid_price_col, "mean"),
        book_ask_price_mean=(cfg.ask_price_col, "mean"),
        book_bid_qty_mean=(cfg.bid_qty_col, "mean"),
        book_bid_qty_std=(cfg.bid_qty_col, lambda s: s.std(ddof=0)),
        book_ask_qty_mean=(cfg.ask_qty_col, "mean"),
        book_ask_qty_std=(cfg.ask_qty_col, lambda s: s.std(ddof=0)),
        book_mid_price_mean=("mid_price", "mean"),
        book_mid_price_std=("mid_price", lambda s: s.std(ddof=0)),
        book_microprice_mean=("microprice", "mean"),
        book_imbalance_mean=("imbalance", "mean"),
        book_imbalance_std=("imbalance", lambda s: s.std(ddof=0)),
        book_update_count=(cfg.time_col, "size"),
        book_mid_price_range=("mid_price", lambda s: s.max() - s.min()),
        book_spread_range=("spread_abs", lambda s: s.max() - s.min()),
        book_mid_price_trend=("mid_price", lambda s: s.iloc[-1] - s.iloc[0]),
        book_first_event_time=(cfg.time_col, "min"),
        book_last_event_time=(cfg.time_col, "max"),
    ).reset_index()
    out = out.rename(columns={cfg.time_col: "timestamp"})
    return _finalize_bookticker_bars(out, cfg)


def _build_bookticker_bars_polars(df: pd.DataFrame, cfg: BookTickerBarsConfig) -> pd.DataFrame:
    frame = pl.from_pandas(df, include_index=False)
    every = _interval_to_polars_every(cfg.interval)
    frame = frame.with_columns(pl.col(cfg.time_col).cast(pl.Datetime(time_unit="us", time_zone="UTC"), strict=False))
    # Preserve the true event timestamp before truncating to the bar timestamp.
    # Sprint49 hotfix: previously the Polars path overwrote cfg.time_col with
    # the hourly bucket before computing book_first_event_time/book_last_event_time,
    # which made both event-time fields equal to the bar open. The pandas and
    # streaming paths correctly keep the true first/last event times.
    frame = frame.with_columns(pl.col(cfg.time_col).alias("_book_event_timestamp"))
    group_keys = ["timestamp"]
    if cfg.require_symbol:
        group_keys = [cfg.symbol_col, "timestamp"]
    frame = frame.with_columns(pl.col(cfg.time_col).dt.truncate(every).alias("timestamp"))
    out = frame.group_by(group_keys).agg([
        pl.col(cfg.bid_price_col).last().alias("book_last_bid_price"),
        pl.col(cfg.bid_qty_col).last().alias("book_last_bid_qty"),
        pl.col(cfg.ask_price_col).last().alias("book_last_ask_price"),
        pl.col(cfg.ask_qty_col).last().alias("book_last_ask_qty"),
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
        pl.col(cfg.bid_price_col).mean().alias("book_bid_price_mean"),
        pl.col(cfg.ask_price_col).mean().alias("book_ask_price_mean"),
        pl.col(cfg.bid_qty_col).mean().alias("book_bid_qty_mean"),
        pl.col(cfg.bid_qty_col).std(ddof=0).alias("book_bid_qty_std"),
        pl.col(cfg.ask_qty_col).mean().alias("book_ask_qty_mean"),
        pl.col(cfg.ask_qty_col).std(ddof=0).alias("book_ask_qty_std"),
        pl.col("mid_price").mean().alias("book_mid_price_mean"),
        pl.col("mid_price").std(ddof=0).alias("book_mid_price_std"),
        pl.col("microprice").mean().alias("book_microprice_mean"),
        pl.col("imbalance").mean().alias("book_imbalance_mean"),
        pl.col("imbalance").std(ddof=0).alias("book_imbalance_std"),
        pl.len().alias("book_update_count"),
        (pl.col("mid_price").max() - pl.col("mid_price").min()).alias("book_mid_price_range"),
        (pl.col("spread_abs").max() - pl.col("spread_abs").min()).alias("book_spread_range"),
        (pl.col("mid_price").last() - pl.col("mid_price").first()).alias("book_mid_price_trend"),
        pl.col("_book_event_timestamp").min().alias("book_first_event_time"),
        pl.col("_book_event_timestamp").max().alias("book_last_event_time"),
    ]).sort(group_keys)
    pdf = out.to_pandas().reset_index(drop=True)
    return _finalize_bookticker_bars(pdf, cfg)


def _finalize_bookticker_bars(out: pd.DataFrame, cfg: BookTickerBarsConfig) -> pd.DataFrame:
    if "timestamp" in out.columns:
        out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True, errors="coerce")
    seconds_per_bar = float(_interval_to_seconds(cfg.interval))
    out["book_update_count"] = out["book_update_count"].fillna(0).astype("Int64")
    out["book_update_rate"] = out["book_update_count"].astype(float) / seconds_per_bar
    out["book_has_data"] = out["book_update_count"].astype(float) > 0
    out["book_bid_ask_inversion_flag"] = (out["book_last_ask_price"] < out["book_last_bid_price"]).fillna(False)
    out["book_negative_spread_flag"] = (out["book_last_spread_abs"] < 0).fillna(False)
    out["book_outlier_flag"] = ((out["book_last_spread_pct"] > 0.05) | (out["book_last_spread_pct"] < 0)).fillna(False)

    # Legacy aliases for backward compatibility
    out["book_best_bid_price"] = out["book_last_bid_price"]
    out["book_best_bid_qty"] = out["book_last_bid_qty"]
    out["book_best_ask_price"] = out["book_last_ask_price"]
    out["book_best_ask_qty"] = out["book_last_ask_qty"]
    out["book_mid_price"] = out["book_last_mid_price"]
    out["book_spread"] = out["book_last_spread_abs"]
    out["book_imbalance"] = out["book_imbalance_last"]

    sort_cols = ["timestamp"]
    if cfg.require_symbol and cfg.symbol_col in out.columns:
        sort_cols = [cfg.symbol_col, "timestamp"]
    return out.sort_values(sort_cols, kind="stable").reset_index(drop=True)


def _interval_to_pandas_freq(interval: str) -> str:
    mapping = {"1m": "1min", "5m": "5min", "15m": "15min", "30m": "30min", "1h": "1h", "2h": "2h", "4h": "4h", "1d": "1D"}
    if interval not in mapping:
        raise BookTickerBarsError(f"Intervalle non supporté pour bookTickerBars: {interval}")
    return mapping[interval]


def _interval_to_polars_every(interval: str) -> str:
    mapping = {"1m": "1m", "5m": "5m", "15m": "15m", "30m": "30m", "1h": "1h", "2h": "2h", "4h": "4h", "1d": "1d"}
    if interval not in mapping:
        raise BookTickerBarsError(f"Intervalle non supporté pour bookTickerBars: {interval}")
    return mapping[interval]


def _interval_to_seconds(interval: str) -> int:
    mapping = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400}
    if interval not in mapping:
        raise BookTickerBarsError(f"Intervalle non supporté pour bookTickerBars: {interval}")
    return mapping[interval]
