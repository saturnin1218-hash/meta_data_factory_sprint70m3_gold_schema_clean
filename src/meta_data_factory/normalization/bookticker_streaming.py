from __future__ import annotations

import json
import logging
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from meta_data_factory.normalization.bookticker_bars import BookTickerBarsConfig, _finalize_bookticker_bars, _interval_to_pandas_freq
from meta_data_factory.sources.binance.parser import BOOKTICKER_CANONICAL_COLUMNS, BOOKTICKER_HEADER_ALIASES

logger = logging.getLogger(__name__)


class BookTickerStreamingError(Exception):
    pass


@dataclass(frozen=True)
class BookTickerStreamingConfig:
    interval: str = "1h"
    chunk_rows: int = 500_000
    symbol: Optional[str] = None
    compute_median: bool = False
    fast_mode: bool = False
    compute_std: bool = True
    engine: str = "auto"  # auto|pandas|polars. Sprint49 auto privilégie pandas_fast pour éviter le coût pandas->polars par chunk.


def stream_bookticker_bars_from_zip(zip_path: str | Path, cfg: Optional[BookTickerStreamingConfig] = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Aggregate a Binance Vision bookTicker ZIP incrementally into bar features.

    This avoids materialising the full event-driven CSV as one DataFrame. The
    returned DataFrame uses the same institutional book_* schema consumed by the
    silver merge layer.
    """
    cfg = cfg or BookTickerStreamingConfig()
    zip_path = Path(zip_path)
    if cfg.chunk_rows <= 0:
        raise BookTickerStreamingError("chunk_rows doit être strictement positif")

    states: dict[tuple[str, pd.Timestamp], dict[str, Any]] = {}
    raw_rows = 0
    valid_rows = 0
    chunk_count = 0

    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise BookTickerStreamingError(f"Aucun CSV trouvé dans {zip_path}")
        csv_name = csv_names[0]
        has_header = _bookticker_member_has_header(zf, csv_name)
        with zf.open(csv_name) as member:
            reader = pd.read_csv(
                member,
                header=0 if has_header else None,
                names=None if has_header else BOOKTICKER_CANONICAL_COLUMNS,
                usecols=None if has_header else list(range(len(BOOKTICKER_CANONICAL_COLUMNS))),
                chunksize=cfg.chunk_rows,
            )
            for chunk in reader:
                chunk_count += 1
                raw_rows += int(len(chunk))
                chunk = _canonicalize_bookticker_chunk(chunk, cfg.symbol)
                normalized = _normalize_streaming_chunk(chunk)
                valid_rows += int(len(normalized))
                if not normalized.empty:
                    if cfg.fast_mode:
                        engine = (cfg.engine or "auto").lower()
                        # Sprint49: le chemin Polars Sprint48 est disponible, mais sur Windows le coût
                        # pandas.read_csv(chunk) -> polars.from_pandas(chunk) peut dominer. En mode
                        # auto, on choisit donc le reducer pandas vectorisé; Polars reste forcable.
                        if engine == "polars":
                            _merge_normalized_chunk_polars_fast(states, normalized, cfg)
                        else:
                            _merge_normalized_chunk_fast(states, normalized, cfg)
                    else:
                        _merge_normalized_chunk(states, normalized, cfg)

    bars = _states_to_frame(states, cfg)
    stats = {
        "streaming": True,
        "zip_path": str(zip_path),
        "chunk_rows": int(cfg.chunk_rows),
        "chunk_count": int(chunk_count),
        "raw_event_count": int(raw_rows),
        "valid_event_count": int(valid_rows),
        "bar_count": int(len(bars)),
        "interval": cfg.interval,
        "compute_median": bool(cfg.compute_median),
        "fast_mode": bool(cfg.fast_mode),
        "compute_std": bool(cfg.compute_std),
        "engine": str(cfg.engine),
    }
    return bars, stats


def append_bookticker_streaming_manifest(manifest_path: str | Path, stats: dict[str, Any]) -> None:
    path = Path(manifest_path)
    if not path.exists():
        return
    with path.open("r", encoding="utf-8") as f:
        manifest = json.load(f)
    manifest["bookticker_streaming"] = True
    manifest["bookticker_streaming_stats"] = stats
    manifest["schema_version"] = str(manifest.get("schema_version", "v3"))
    with path.open("w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)


def _bookticker_member_has_header(zf: zipfile.ZipFile, csv_name: str) -> bool:
    with zf.open(csv_name) as member:
        first = member.readline().decode("utf-8", errors="ignore").strip().split(",")
    aliases = {k.lower(): v for k, v in BOOKTICKER_HEADER_ALIASES.items()}
    hits = 0
    for token in first:
        cleaned = token.replace("\ufeff", "").strip().lower().replace(" ", "_")
        if cleaned in aliases or cleaned in BOOKTICKER_CANONICAL_COLUMNS:
            hits += 1
    return hits >= 2


def _canonicalize_bookticker_chunk(df: pd.DataFrame, symbol: Optional[str]) -> pd.DataFrame:
    rename = {}
    aliases = {k.lower(): v for k, v in BOOKTICKER_HEADER_ALIASES.items()}
    for col in df.columns:
        cleaned = str(col).replace("\ufeff", "").strip()
        key = cleaned.lower().replace(" ", "_")
        rename[col] = aliases.get(key, cleaned)
    out = df.rename(columns=rename)
    missing = [c for c in BOOKTICKER_CANONICAL_COLUMNS if c not in out.columns]
    if missing:
        raise BookTickerStreamingError(f"Colonnes bookTicker manquantes en streaming: {missing}")
    out = out[BOOKTICKER_CANONICAL_COLUMNS].copy()
    out["symbol"] = str(symbol).upper() if symbol else ""
    return out


def _to_datetime_utc(series: pd.Series) -> pd.Series:
    numeric = pd.to_numeric(series, errors="coerce")
    # Binance Vision bookTicker timestamps are generally epoch milliseconds.
    if numeric.notna().any():
        med = float(numeric.dropna().median())
        unit = "ms" if med > 10_000_000_000 else "s"
        parsed = pd.to_datetime(numeric, unit=unit, utc=True, errors="coerce")
        fallback = pd.to_datetime(series, utc=True, errors="coerce")
        return parsed.where(parsed.notna(), fallback)
    return pd.to_datetime(series, utc=True, errors="coerce")


def _normalize_streaming_chunk(df: pd.DataFrame) -> pd.DataFrame:
    tx_time = _to_datetime_utc(df["transaction_time"])
    event_time = _to_datetime_utc(df["event_time"])
    out = pd.DataFrame({
        "timestamp": tx_time.where(tx_time.notna(), event_time),
        "symbol": df["symbol"].astype("string").str.upper(),
        "best_bid_price": pd.to_numeric(df["best_bid_price"], errors="coerce"),
        "best_bid_qty": pd.to_numeric(df["best_bid_qty"], errors="coerce"),
        "best_ask_price": pd.to_numeric(df["best_ask_price"], errors="coerce"),
        "best_ask_qty": pd.to_numeric(df["best_ask_qty"], errors="coerce"),
    })
    out = out.loc[
        out["timestamp"].notna()
        & out["symbol"].notna()
        & out["best_bid_price"].notna()
        & out["best_ask_price"].notna()
        & out["best_bid_qty"].notna()
        & out["best_ask_qty"].notna()
        & (out["best_bid_price"] > 0)
        & (out["best_ask_price"] > 0)
        & (out["best_bid_qty"] >= 0)
        & (out["best_ask_qty"] >= 0)
        & (out["best_ask_price"] >= out["best_bid_price"])
    ].copy()
    if out.empty:
        return out
    denom = out["best_bid_qty"] + out["best_ask_qty"]
    out["mid_price"] = (out["best_bid_price"] + out["best_ask_price"]) / 2.0
    out["spread_abs"] = out["best_ask_price"] - out["best_bid_price"]
    out["spread_pct"] = out["spread_abs"] / out["mid_price"].where(out["mid_price"] != 0)
    out["imbalance"] = out["best_bid_qty"] / denom.where(denom != 0)
    out["microprice"] = (out["best_ask_price"] * out["best_bid_qty"] + out["best_bid_price"] * out["best_ask_qty"]) / denom.where(denom != 0)
    out = out.sort_values(["symbol", "timestamp"], kind="stable").reset_index(drop=True)
    return out


def _merge_normalized_chunk(states: dict[tuple[str, pd.Timestamp], dict[str, Any]], df: pd.DataFrame, cfg: BookTickerStreamingConfig) -> None:
    freq = _interval_to_pandas_freq(cfg.interval)
    df = df.copy()
    df["bar_ts"] = df["timestamp"].dt.floor(freq)
    for (symbol, bar_ts), g in df.groupby(["symbol", "bar_ts"], sort=True):
        key = (str(symbol), pd.Timestamp(bar_ts))
        st = states.get(key)
        if st is None:
            st = _empty_state(str(symbol), pd.Timestamp(bar_ts), cfg.compute_median)
            states[key] = st
        _merge_group_into_state(st, g, cfg.compute_median)






def _merge_normalized_chunk_polars_fast(states: dict[tuple[str, pd.Timestamp], dict[str, Any]], df: pd.DataFrame, cfg: BookTickerStreamingConfig) -> None:
    """Polars-backed reducer for Sprint 48 when parser_engine=polars.

    The ZIP is still read safely by chunks, but the hot aggregation path is
    executed with Polars when available. If Polars is missing or rejects a
    platform-specific dtype, the vectorised pandas reducer is used as a safe
    fallback.
    """
    try:
        import polars as pl  # type: ignore
    except Exception:
        _merge_normalized_chunk_fast(states, df, cfg)
        return

    try:
        freq = _interval_to_pandas_freq(cfg.interval)
        work = df.copy()
        work["bar_ts"] = work["timestamp"].dt.floor(freq)
        work = work.sort_values(["symbol", "bar_ts", "timestamp"], kind="stable")
        pl_df = pl.from_pandas(work)
        agg_exprs = [
            pl.col("timestamp").first().alias("timestamp_first"),
            pl.col("timestamp").last().alias("timestamp_last"),
            pl.len().alias("count"),
            pl.col("best_bid_price").last().alias("best_bid_price_last"),
            pl.col("best_bid_price").sum().alias("best_bid_price_sum"),
            pl.col("best_bid_qty").last().alias("best_bid_qty_last"),
            pl.col("best_bid_qty").sum().alias("best_bid_qty_sum"),
            pl.col("best_ask_price").last().alias("best_ask_price_last"),
            pl.col("best_ask_price").sum().alias("best_ask_price_sum"),
            pl.col("best_ask_qty").last().alias("best_ask_qty_last"),
            pl.col("best_ask_qty").sum().alias("best_ask_qty_sum"),
            pl.col("mid_price").first().alias("mid_price_first"),
            pl.col("mid_price").last().alias("mid_price_last"),
            pl.col("mid_price").min().alias("mid_price_min"),
            pl.col("mid_price").max().alias("mid_price_max"),
            pl.col("mid_price").sum().alias("mid_price_sum"),
            pl.col("spread_abs").first().alias("spread_abs_first"),
            pl.col("spread_abs").last().alias("spread_abs_last"),
            pl.col("spread_abs").min().alias("spread_abs_min"),
            pl.col("spread_abs").max().alias("spread_abs_max"),
            pl.col("spread_abs").sum().alias("spread_abs_sum"),
            pl.col("spread_pct").last().alias("spread_pct_last"),
            pl.col("imbalance").last().alias("imbalance_last"),
            pl.col("imbalance").sum().alias("imbalance_sum"),
            pl.col("microprice").last().alias("microprice_last"),
            pl.col("microprice").sum().alias("microprice_sum"),
        ]
        if cfg.compute_std:
            for col in ["spread_abs", "best_bid_price", "best_ask_price", "best_bid_qty", "best_ask_qty", "mid_price", "microprice", "imbalance"]:
                agg_exprs.append((pl.col(col) * pl.col(col)).sum().alias(f"{col}_sumsq"))
        reduced = pl_df.group_by(["symbol", "bar_ts"], maintain_order=True).agg(agg_exprs).to_pandas()
        reduced = reduced.set_index(["symbol", "bar_ts"])
        for (symbol, bar_ts), row in reduced.iterrows():
            key = (str(symbol), pd.Timestamp(bar_ts))
            st = states.get(key)
            if st is None:
                st = _empty_state(str(symbol), pd.Timestamp(bar_ts), cfg.compute_median)
                states[key] = st
            _merge_reduced_row_into_state(st, row, cfg)
    except Exception:
        _merge_normalized_chunk_fast(states, df, cfg)

def _merge_normalized_chunk_fast(states: dict[tuple[str, pd.Timestamp], dict[str, Any]], df: pd.DataFrame, cfg: BookTickerStreamingConfig) -> None:
    """Vectorised per-chunk reducer for Sprint 48.

    It reduces millions of raw events into at most a few bar states per chunk
    before touching Python dictionaries. This keeps Sprint 47 memory safety but
    removes the most expensive per-group DataFrame loops from the hot path.
    """
    freq = _interval_to_pandas_freq(cfg.interval)
    work = df.copy()
    work["bar_ts"] = work["timestamp"].dt.floor(freq)
    work = work.sort_values(["symbol", "bar_ts", "timestamp"], kind="stable")

    group_cols = ["symbol", "bar_ts"]
    reducers: dict[str, Any] = {
        "timestamp": ["first", "last"],
        "best_bid_price": ["last", "sum"],
        "best_bid_qty": ["last", "sum"],
        "best_ask_price": ["last", "sum"],
        "best_ask_qty": ["last", "sum"],
        "mid_price": ["first", "last", "min", "max", "sum"],
        "spread_abs": ["first", "last", "min", "max", "sum"],
        "spread_pct": ["last"],
        "imbalance": ["last", "sum"],
        "microprice": ["last", "sum"],
    }
    agg = work.groupby(group_cols, sort=False, observed=True).agg(reducers)
    agg.columns = [f"{c}_{fn}" for c, fn in agg.columns]
    agg["count"] = work.groupby(group_cols, sort=False, observed=True).size().to_numpy()

    if cfg.compute_std:
        for col in ["spread_abs", "best_bid_price", "best_ask_price", "best_bid_qty", "best_ask_qty", "mid_price", "microprice", "imbalance"]:
            agg[f"{col}_sumsq"] = work.assign(_sq=work[col] * work[col]).groupby(group_cols, sort=False, observed=True)["_sq"].sum().to_numpy()

    for (symbol, bar_ts), row in agg.iterrows():
        key = (str(symbol), pd.Timestamp(bar_ts))
        st = states.get(key)
        if st is None:
            st = _empty_state(str(symbol), pd.Timestamp(bar_ts), cfg.compute_median)
            states[key] = st
        _merge_reduced_row_into_state(st, row, cfg)


def _merge_reduced_row_into_state(st: dict[str, Any], row: pd.Series, cfg: BookTickerStreamingConfig) -> None:
    n = int(row["count"])
    if n <= 0:
        return
    if st["count"] == 0:
        st["book_spread_open"] = float(row["spread_abs_first"])
        st["first_mid"] = float(row["mid_price_first"])
        st["book_first_event_time"] = row["timestamp_first"]

    st["book_last_bid_price"] = float(row["best_bid_price_last"])
    st["book_last_bid_qty"] = float(row["best_bid_qty_last"])
    st["book_last_ask_price"] = float(row["best_ask_price_last"])
    st["book_last_ask_qty"] = float(row["best_ask_qty_last"])
    st["book_last_mid_price"] = float(row["mid_price_last"])
    st["book_last_spread_abs"] = float(row["spread_abs_last"])
    st["book_last_spread_pct"] = float(row["spread_pct_last"])
    st["book_imbalance_last"] = float(row["imbalance_last"])
    st["book_microprice_last"] = float(row["microprice_last"])
    st["book_spread_close"] = float(row["spread_abs_last"])
    st["book_last_event_time"] = row["timestamp_last"]
    st["book_spread_high"] = max(float(st.get("book_spread_high", float("-inf"))), float(row["spread_abs_max"]))
    st["book_spread_low"] = min(float(st.get("book_spread_low", float("inf"))), float(row["spread_abs_min"]))
    st["mid_min"] = min(float(st.get("mid_min", float("inf"))), float(row["mid_price_min"]))
    st["mid_max"] = max(float(st.get("mid_max", float("-inf"))), float(row["mid_price_max"]))

    mapping = {
        "spread_abs": "spread_abs",
        "best_bid_price": "best_bid_price",
        "best_ask_price": "best_ask_price",
        "best_bid_qty": "best_bid_qty",
        "best_ask_qty": "best_ask_qty",
        "mid_price": "mid_price",
        "microprice": "microprice",
        "imbalance": "imbalance",
    }
    for src, name in mapping.items():
        st[f"sum_{name}"] = float(st.get(f"sum_{name}", 0.0)) + float(row[f"{src}_sum"])
        if cfg.compute_std and f"{src}_sumsq" in row.index:
            st[f"sumsq_{name}"] = float(st.get(f"sumsq_{name}", 0.0)) + float(row[f"{src}_sumsq"])
    st["count"] += n

def _empty_state(symbol: str, ts: pd.Timestamp, compute_median: bool) -> dict[str, Any]:
    st: dict[str, Any] = {"symbol": symbol, "timestamp": ts, "count": 0}
    if compute_median:
        st["spread_values"] = []
    return st


def _merge_group_into_state(st: dict[str, Any], g: pd.DataFrame, compute_median: bool) -> None:
    g = g.sort_values("timestamp", kind="stable")
    n = int(len(g))
    first = g.iloc[0]
    last = g.iloc[-1]
    if st["count"] == 0:
        st["book_spread_open"] = float(first["spread_abs"])
        st["first_mid"] = float(first["mid_price"])
        st["book_first_event_time"] = first["timestamp"]
    st["book_last_bid_price"] = float(last["best_bid_price"])
    st["book_last_bid_qty"] = float(last["best_bid_qty"])
    st["book_last_ask_price"] = float(last["best_ask_price"])
    st["book_last_ask_qty"] = float(last["best_ask_qty"])
    st["book_last_mid_price"] = float(last["mid_price"])
    st["book_last_spread_abs"] = float(last["spread_abs"])
    st["book_last_spread_pct"] = float(last["spread_pct"])
    st["book_imbalance_last"] = float(last["imbalance"])
    st["book_microprice_last"] = float(last["microprice"])
    st["book_spread_close"] = float(last["spread_abs"])
    st["book_last_event_time"] = last["timestamp"]
    st["book_spread_high"] = max(float(st.get("book_spread_high", float("-inf"))), float(g["spread_abs"].max()))
    st["book_spread_low"] = min(float(st.get("book_spread_low", float("inf"))), float(g["spread_abs"].min()))
    st["mid_min"] = min(float(st.get("mid_min", float("inf"))), float(g["mid_price"].min()))
    st["mid_max"] = max(float(st.get("mid_max", float("-inf"))), float(g["mid_price"].max()))
    for col in ["spread_abs", "best_bid_price", "best_ask_price", "best_bid_qty", "best_ask_qty", "mid_price", "microprice", "imbalance"]:
        vals = pd.to_numeric(g[col], errors="coerce")
        st[f"sum_{col}"] = float(st.get(f"sum_{col}", 0.0)) + float(vals.sum())
        st[f"sumsq_{col}"] = float(st.get(f"sumsq_{col}", 0.0)) + float((vals * vals).sum())
    if compute_median:
        st["spread_values"].extend([float(x) for x in g["spread_abs"].dropna().to_numpy()])
    st["count"] += n


def _std_from_state(st: dict[str, Any], col: str) -> float:
    n = int(st["count"])
    if n <= 0:
        return float("nan")
    mean = float(st.get(f"sum_{col}", 0.0)) / n
    var = max(float(st.get(f"sumsq_{col}", 0.0)) / n - mean * mean, 0.0)
    return var ** 0.5


def _states_to_frame(states: dict[tuple[str, pd.Timestamp], dict[str, Any]], cfg: BookTickerStreamingConfig) -> pd.DataFrame:
    rows = []
    for _, st in sorted(states.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        n = int(st["count"])
        row = {
            "symbol": st["symbol"],
            "timestamp": st["timestamp"],
            "book_last_bid_price": st.get("book_last_bid_price"),
            "book_last_bid_qty": st.get("book_last_bid_qty"),
            "book_last_ask_price": st.get("book_last_ask_price"),
            "book_last_ask_qty": st.get("book_last_ask_qty"),
            "book_last_mid_price": st.get("book_last_mid_price"),
            "book_last_spread_abs": st.get("book_last_spread_abs"),
            "book_last_spread_pct": st.get("book_last_spread_pct"),
            "book_imbalance_last": st.get("book_imbalance_last"),
            "book_microprice_last": st.get("book_microprice_last"),
            "book_spread_open": st.get("book_spread_open"),
            "book_spread_high": st.get("book_spread_high"),
            "book_spread_low": st.get("book_spread_low"),
            "book_spread_close": st.get("book_spread_close"),
            "book_spread_mean": st.get("sum_spread_abs", 0.0) / n,
            "book_spread_std": _std_from_state(st, "spread_abs") if cfg.compute_std else pd.NA,
            "book_spread_median": pd.Series(st.get("spread_values", []), dtype="float64").median() if cfg.compute_median else pd.NA,
            "book_bid_price_mean": st.get("sum_best_bid_price", 0.0) / n,
            "book_ask_price_mean": st.get("sum_best_ask_price", 0.0) / n,
            "book_bid_qty_mean": st.get("sum_best_bid_qty", 0.0) / n,
            "book_bid_qty_std": _std_from_state(st, "best_bid_qty") if cfg.compute_std else pd.NA,
            "book_ask_qty_mean": st.get("sum_best_ask_qty", 0.0) / n,
            "book_ask_qty_std": _std_from_state(st, "best_ask_qty") if cfg.compute_std else pd.NA,
            "book_mid_price_mean": st.get("sum_mid_price", 0.0) / n,
            "book_mid_price_std": _std_from_state(st, "mid_price") if cfg.compute_std else pd.NA,
            "book_microprice_mean": st.get("sum_microprice", 0.0) / n,
            "book_imbalance_mean": st.get("sum_imbalance", 0.0) / n,
            "book_imbalance_std": _std_from_state(st, "imbalance") if cfg.compute_std else pd.NA,
            "book_update_count": n,
            "book_mid_price_range": st.get("mid_max") - st.get("mid_min"),
            "book_spread_range": st.get("book_spread_high") - st.get("book_spread_low"),
            "book_mid_price_trend": st.get("book_last_mid_price") - st.get("first_mid"),
            "book_first_event_time": st.get("book_first_event_time"),
            "book_last_event_time": st.get("book_last_event_time"),
        }
        rows.append(row)
    if not rows:
        return pd.DataFrame(columns=["timestamp", "symbol", "book_has_data"])
    out = pd.DataFrame(rows)
    return _finalize_bookticker_bars(out, BookTickerBarsConfig(interval=cfg.interval, require_symbol=True))
