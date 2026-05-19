from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from pandas.errors import OutOfBoundsDatetime

import pandas as pd

try:
    import polars as pl
except Exception:
    pl = None


SUPPORTED_DATASETS = {
    "aggTrades",
    "metrics",
    "fundingRate",
    "klines",
    "markPriceKlines",
    "indexPriceKlines",
    "premiumIndexKlines",
    "bookTicker",
    "spotKlines",
}

_KLINES_LIKE_DATASETS = {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines", "spotKlines"}

_EMPTY_COLUMNS_BY_DATASET = {
    "metrics": [
        "timestamp",
        "symbol",
        "open_interest",
        "open_interest_value",
        "toptrader_account_long_short_ratio",
        "toptrader_position_long_short_ratio",
        "global_account_long_short_ratio",
        "taker_long_short_vol_ratio",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ],
    "fundingRate": [
        "timestamp",
        "symbol",
        "funding_rate",
        "mark_price",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ],
    "aggTrades": [
        "timestamp",
        "symbol",
        "agg_trade_id",
        "first_trade_id",
        "last_trade_id",
        "price",
        "quantity",
        "is_buyer_maker",
        "aggressor_side",
        "notional",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ],
    "bookTicker": [
        "timestamp",
        "symbol",
        "update_id",
        "best_bid_price",
        "best_bid_qty",
        "best_ask_price",
        "best_ask_qty",
        "mid_price",
        "spread",
        "imbalance",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ],
    "_klines_like": [
        "timestamp",
        "close_time",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_asset_volume",
        "number_of_trades",
        "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume",
        "bar_source",
        "interval",
        "_quote_asset_volume_missing_source",
        "_quote_asset_volume_imputed",
        "_dataset",
        "_requested_symbol",
        "_requested_interval",
    ],
}


class BinanceVisionAdapterError(Exception):
    pass


@dataclass(frozen=True)
class AdaptedBinanceFrame:
    dataset: str
    dataframe: pd.DataFrame
    schema_version: str = "v1"


@dataclass(frozen=True)
class AdaptedBinancePolarsFrame:
    dataset: str
    dataframe: any
    schema_version: str = "v1_polars"


def adapt_binance_dataframe(
    df: pd.DataFrame,
    dataset: str,
    symbol: Optional[str] = None,
    interval: Optional[str] = None,
) -> AdaptedBinanceFrame:
    if dataset not in SUPPORTED_DATASETS:
        raise BinanceVisionAdapterError(f"Dataset non supporté: {dataset}")

    if df is None or df.empty:
        return AdaptedBinanceFrame(dataset=dataset, dataframe=_empty_frame_for_dataset(dataset))

    if dataset == "metrics":
        adapted = _adapt_metrics(df, symbol=symbol)
    elif dataset == "fundingRate":
        adapted = _adapt_funding(df, symbol=symbol)
    elif dataset == "aggTrades":
        adapted = _adapt_aggtrades(df, symbol=symbol)
    elif dataset == "bookTicker":
        adapted = _adapt_bookticker(df, symbol=symbol)
    elif dataset in _KLINES_LIKE_DATASETS:
        adapted = _adapt_klines_like(df, dataset=dataset, symbol=symbol, interval=interval)
    else:
        raise BinanceVisionAdapterError(f"Dataset non géré: {dataset}")

    _inject_metadata_columns(adapted, dataset=dataset, symbol=symbol, interval=interval)
    adapted = _sort_by_timestamp_if_present(adapted)
    return AdaptedBinanceFrame(dataset=dataset, dataframe=adapted)


def _adapt_metrics(df: pd.DataFrame, symbol: Optional[str]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "timestamp": _pick_required_column(df, ["create_time", "timestamp"], "metrics.timestamp"),
            "symbol": _pick_symbol_column(df, fallback=symbol),
            "open_interest": _pick_optional_numeric(df, ["sum_open_interest", "open_interest"]),
            "open_interest_value": _pick_optional_numeric(df, ["sum_open_interest_value", "open_interest_value"]),
            "toptrader_account_long_short_ratio": _pick_optional_numeric(
                df,
                ["count_toptrader_long_short_ratio", "toptrader_account_long_short_ratio"],
            ),
            "toptrader_position_long_short_ratio": _pick_optional_numeric(
                df,
                ["sum_toptrader_long_short_ratio", "toptrader_position_long_short_ratio"],
            ),
            "global_account_long_short_ratio": _pick_optional_numeric(
                df,
                ["count_long_short_ratio", "global_account_long_short_ratio"],
            ),
            "taker_long_short_vol_ratio": _pick_optional_numeric(
                df,
                ["sum_taker_long_short_vol_ratio", "taker_long_short_vol_ratio"],
            ),
        },
        copy=False,
    )


def _adapt_funding(df: pd.DataFrame, symbol: Optional[str]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "timestamp": _pick_required_column(
                df,
                ["fundingTime", "funding_time", "calc_time", "timestamp"],
                "fundingRate.timestamp",
            ),
            "symbol": _pick_symbol_column(df, fallback=symbol),
            "funding_rate": _pick_optional_numeric(
                df,
                ["fundingRate", "funding_rate", "lastFundingRate", "last_funding_rate"],
            ),
            "mark_price": _pick_optional_numeric(df, ["markPrice", "mark_price"]),
        },
        copy=False,
    )


def _adapt_aggtrades(df: pd.DataFrame, symbol: Optional[str]) -> pd.DataFrame:
    is_buyer_maker = _pick_optional_bool(df, ["is_buyer_maker"])
    price = _pick_optional_numeric(df, ["price"])
    quantity = _pick_optional_numeric(df, ["quantity"])
    return pd.DataFrame(
        {
            "timestamp": _pick_required_column(df, ["transact_time", "timestamp"], "aggTrades.timestamp"),
            "symbol": _pick_symbol_column(df, fallback=symbol),
            "agg_trade_id": _pick_optional_int(df, ["agg_trade_id"]),
            "first_trade_id": _pick_optional_int(df, ["first_trade_id"]),
            "last_trade_id": _pick_optional_int(df, ["last_trade_id"]),
            "price": price,
            "quantity": quantity,
            "is_buyer_maker": is_buyer_maker,
            "aggressor_side": _aggressor_side_from_is_buyer_maker(is_buyer_maker),
            "notional": price * quantity,
        },
        copy=False,
    )


def _adapt_bookticker(df: pd.DataFrame, symbol: Optional[str]) -> pd.DataFrame:
    bid = _pick_optional_numeric(df, ["best_bid_price"])
    ask = _pick_optional_numeric(df, ["best_ask_price"])
    bid_qty = _pick_optional_numeric(df, ["best_bid_qty"])
    ask_qty = _pick_optional_numeric(df, ["best_ask_qty"])
    denom = bid_qty + ask_qty
    imbalance = (bid_qty - ask_qty) / denom.where(denom != 0)
    return pd.DataFrame(
        {
            "timestamp": _pick_required_column(df, ["transaction_time", "event_time", "timestamp"], "bookTicker.timestamp"),
            "symbol": _pick_symbol_column(df, fallback=symbol),
            "update_id": _pick_optional_int(df, ["update_id"]),
            "best_bid_price": bid,
            "best_bid_qty": bid_qty,
            "best_ask_price": ask,
            "best_ask_qty": ask_qty,
            "mid_price": (bid + ask) / 2.0,
            "spread": ask - bid,
            "imbalance": imbalance,
        },
        copy=False,
    )


def _adapt_klines_like(df: pd.DataFrame, dataset: str, symbol: Optional[str], interval: Optional[str]) -> pd.DataFrame:
    recognized_quote_asset_volume_columns = ["quote_asset_volume", "quoteAssetVolume", "quote_volume", "quoteVolume"]
    quote_asset_volume = _pick_optional_numeric(df, recognized_quote_asset_volume_columns)
    return pd.DataFrame(
        {
            "timestamp": _pick_required_column(df, ["open_time", "timestamp"], f"{dataset}.timestamp"),
            "close_time": _pick_optional_datetime(df, ["close_time"]),
            "symbol": _pick_symbol_column(df, fallback=symbol),
            "open": _pick_optional_numeric(df, ["open"]),
            "high": _pick_optional_numeric(df, ["high"]),
            "low": _pick_optional_numeric(df, ["low"]),
            "close": _pick_optional_numeric(df, ["close"]),
            "volume": _pick_optional_numeric(df, ["volume"]),
            "quote_asset_volume": quote_asset_volume,
            "_quote_asset_volume_missing_source": _constant_series(
                len(df),
                all(col not in df.columns for col in recognized_quote_asset_volume_columns),
                dtype="boolean",
            ),
            "_quote_asset_volume_imputed": _constant_series(len(df), False, dtype="boolean"),
            "number_of_trades": _pick_optional_int(df, ["number_of_trades", "count"]),
            "taker_buy_base_asset_volume": _pick_optional_numeric(df, ["taker_buy_base_asset_volume"]),
            "taker_buy_quote_asset_volume": _pick_optional_numeric(df, ["taker_buy_quote_asset_volume"]),
            "bar_source": _constant_series(len(df), dataset, dtype="string"),
            "interval": _constant_series(len(df), interval if interval is not None else pd.NA, dtype="string"),
        },
        copy=False,
    )


def adapt_binance_dataframe_polars(
    df,
    dataset: str,
    symbol: Optional[str] = None,
    interval: Optional[str] = None,
) -> AdaptedBinancePolarsFrame:
    if pl is None:
        raise BinanceVisionAdapterError("Polars non disponible pour l'adaptation bronze native.")
    if dataset not in SUPPORTED_DATASETS:
        raise BinanceVisionAdapterError(f"Dataset non supporté: {dataset}")
    if df is None or df.height == 0:
        return AdaptedBinancePolarsFrame(dataset=dataset, dataframe=pl.DataFrame(schema={c: pl.Utf8 for c in _EMPTY_COLUMNS_BY_DATASET.get(dataset, _EMPTY_COLUMNS_BY_DATASET['_klines_like'])}))

    if dataset == "metrics":
        adapted = pl.DataFrame({
            "timestamp": _pl_pick_required(df, ["create_time", "timestamp"]),
            "symbol": _pl_pick_symbol(df, fallback=symbol),
            "open_interest": _pl_pick_optional_numeric(df, ["sum_open_interest", "open_interest"]),
            "open_interest_value": _pl_pick_optional_numeric(df, ["sum_open_interest_value", "open_interest_value"]),
            "toptrader_account_long_short_ratio": _pl_pick_optional_numeric(df, ["count_toptrader_long_short_ratio", "toptrader_account_long_short_ratio"]),
            "toptrader_position_long_short_ratio": _pl_pick_optional_numeric(df, ["sum_toptrader_long_short_ratio", "toptrader_position_long_short_ratio"]),
            "global_account_long_short_ratio": _pl_pick_optional_numeric(df, ["count_long_short_ratio", "global_account_long_short_ratio"]),
            "taker_long_short_vol_ratio": _pl_pick_optional_numeric(df, ["sum_taker_long_short_vol_ratio", "taker_long_short_vol_ratio"]),
        })
    elif dataset == "fundingRate":
        adapted = pl.DataFrame({
            "timestamp": _pl_pick_required(df, ["fundingTime", "funding_time", "calc_time", "timestamp"]),
            "symbol": _pl_pick_symbol(df, fallback=symbol),
            "funding_rate": _pl_pick_optional_numeric(df, ["fundingRate", "funding_rate", "lastFundingRate", "last_funding_rate"]),
            "mark_price": _pl_pick_optional_numeric(df, ["markPrice", "mark_price"]),
        })
    elif dataset == "aggTrades":
        price = _pl_pick_optional_numeric(df, ["price"])
        quantity = _pl_pick_optional_numeric(df, ["quantity"])
        is_buyer_maker = _pl_pick_optional_bool(df, ["is_buyer_maker"])
        adapted = pl.DataFrame({
            "timestamp": _pl_pick_required(df, ["transact_time", "timestamp"]),
            "symbol": _pl_pick_symbol(df, fallback=symbol),
            "agg_trade_id": _pl_pick_optional_int(df, ["agg_trade_id"]),
            "first_trade_id": _pl_pick_optional_int(df, ["first_trade_id"]),
            "last_trade_id": _pl_pick_optional_int(df, ["last_trade_id"]),
            "price": price,
            "quantity": quantity,
            "is_buyer_maker": is_buyer_maker,
        }).with_columns(
            pl.when(pl.col("is_buyer_maker").is_null())
            .then(pl.lit(None, dtype=pl.Utf8))
            .when(pl.col("is_buyer_maker"))
            .then(pl.lit("sell"))
            .otherwise(pl.lit("buy"))
            .alias("aggressor_side"),
            (pl.col("price") * pl.col("quantity")).alias("notional"),
        )
    elif dataset == "bookTicker":
        bid = _pl_pick_optional_numeric(df, ["best_bid_price"])
        ask = _pl_pick_optional_numeric(df, ["best_ask_price"])
        bid_qty = _pl_pick_optional_numeric(df, ["best_bid_qty"])
        ask_qty = _pl_pick_optional_numeric(df, ["best_ask_qty"])
        adapted = pl.DataFrame({
            "timestamp": _pl_pick_required(df, ["transaction_time", "event_time", "timestamp"]),
            "symbol": _pl_pick_symbol(df, fallback=symbol),
            "update_id": _pl_pick_optional_int(df, ["update_id"]),
            "best_bid_price": bid,
            "best_bid_qty": bid_qty,
            "best_ask_price": ask,
            "best_ask_qty": ask_qty,
        }).with_columns(
            ((pl.col("best_bid_price") + pl.col("best_ask_price")) / 2.0).alias("mid_price"),
            (pl.col("best_ask_price") - pl.col("best_bid_price")).alias("spread"),
            pl.when((pl.col("best_bid_qty") + pl.col("best_ask_qty")) != 0)
            .then((pl.col("best_bid_qty") - pl.col("best_ask_qty")) / (pl.col("best_bid_qty") + pl.col("best_ask_qty")))
            .otherwise(None)
            .alias("imbalance"),
        )
    elif dataset in _KLINES_LIKE_DATASETS:
        quote_asset_volume = _pl_pick_optional_numeric(df, ["quote_asset_volume", "quoteAssetVolume", "quote_volume", "quoteVolume"])
        adapted = pl.DataFrame({
            "timestamp": _pl_pick_required(df, ["open_time", "timestamp"]),
            "close_time": _pl_pick_optional_datetime(df, ["close_time"]),
            "symbol": _pl_pick_symbol(df, fallback=symbol),
            "open": _pl_pick_optional_numeric(df, ["open"]),
            "high": _pl_pick_optional_numeric(df, ["high"]),
            "low": _pl_pick_optional_numeric(df, ["low"]),
            "close": _pl_pick_optional_numeric(df, ["close"]),
            "volume": _pl_pick_optional_numeric(df, ["volume"]),
            "quote_asset_volume": quote_asset_volume,
            "_quote_asset_volume_missing_source": pl.Series("_quote_asset_volume_missing_source", [all(col not in df.columns for col in ["quote_asset_volume", "quoteAssetVolume", "quote_volume", "quoteVolume"]) for _ in range(df.height)], dtype=pl.Boolean),
            "_quote_asset_volume_imputed": pl.Series("_quote_asset_volume_imputed", [False] * df.height, dtype=pl.Boolean),
            "number_of_trades": _pl_pick_optional_int(df, ["number_of_trades", "count"]),
            "taker_buy_base_asset_volume": _pl_pick_optional_numeric(df, ["taker_buy_base_asset_volume"]),
            "taker_buy_quote_asset_volume": _pl_pick_optional_numeric(df, ["taker_buy_quote_asset_volume"]),
            "bar_source": pl.Series("bar_source", [dataset] * df.height, dtype=pl.Utf8),
            "interval": pl.Series("interval", [interval if interval is not None else None] * df.height, dtype=pl.Utf8),
        })
    else:
        raise BinanceVisionAdapterError(f"Dataset non géré: {dataset}")

    adapted = _pl_inject_metadata(adapted, dataset=dataset, symbol=symbol, interval=interval)
    if "timestamp" in adapted.columns:
        adapted = adapted.sort("timestamp")
    return AdaptedBinancePolarsFrame(dataset=dataset, dataframe=adapted)


def _pl_pick_required(df, candidates: list[str]):
    for col in candidates:
        if col in df.columns:
            return df.get_column(col)
    raise BinanceVisionAdapterError(f"Colonne requise absente. Candidates={candidates}")


def _pl_pick_optional_numeric(df, candidates: list[str]):
    for col in candidates:
        if col in df.columns:
            return df.get_column(col).cast(pl.Float64, strict=False)
    return pl.Series([None] * df.height, dtype=pl.Float64)


def _pl_pick_optional_int(df, candidates: list[str]):
    for col in candidates:
        if col in df.columns:
            return df.get_column(col).cast(pl.Int64, strict=False)
    return pl.Series([None] * df.height, dtype=pl.Int64)


def _pl_pick_optional_bool(df, candidates: list[str]):
    for col in candidates:
        if col in df.columns:
            s = df.get_column(col)
            if s.dtype == pl.Boolean:
                return s
            return s.cast(pl.Utf8, strict=False).str.to_lowercase().replace({"true": True, "false": False, "1": True, "0": False}, default=None).cast(pl.Boolean, strict=False)
    return pl.Series([None] * df.height, dtype=pl.Boolean)


def _pl_pick_optional_datetime(df, candidates: list[str]):
    for col in candidates:
        if col in df.columns:
            return df.get_column(col)
    return pl.Series([None] * df.height, dtype=pl.Datetime(time_zone="UTC"))


def _pl_pick_symbol(df, fallback: Optional[str]):
    if "symbol" in df.columns:
        return df.get_column("symbol").cast(pl.Utf8, strict=False).str.to_uppercase()
    return pl.Series([fallback.upper() if fallback else None] * df.height, dtype=pl.Utf8)


def _pl_inject_metadata(df, dataset: str, symbol: Optional[str], interval: Optional[str]):
    return df.with_columns(
        pl.lit(dataset).alias("_dataset"),
        pl.lit(symbol.upper() if symbol else None).alias("_requested_symbol"),
        pl.lit(interval if interval else None).alias("_requested_interval"),
    )


def _inject_metadata_columns(df: pd.DataFrame, dataset: str, symbol: Optional[str], interval: Optional[str]) -> None:
    requested_symbol = symbol.upper() if symbol else pd.NA
    requested_interval = interval if interval else pd.NA
    if "_dataset" not in df.columns:
        df["_dataset"] = _constant_series(len(df), dataset, dtype="string")
    if "_requested_symbol" not in df.columns:
        df["_requested_symbol"] = _constant_series(len(df), requested_symbol, dtype="string")
    if "_requested_interval" not in df.columns:
        df["_requested_interval"] = _constant_series(len(df), requested_interval, dtype="string")


def _sort_by_timestamp_if_present(df: pd.DataFrame) -> pd.DataFrame:
    if "timestamp" not in df.columns:
        return df.reset_index(drop=True)
    timestamp = df["timestamp"]
    if getattr(timestamp, "is_monotonic_increasing", False):
        if df.index.equals(pd.RangeIndex(start=0, stop=len(df))):
            return df
        return df.reset_index(drop=True)
    return df.sort_values("timestamp", kind="stable").reset_index(drop=True)


def _pick_required_column(df: pd.DataFrame, candidates: list[str], label: str) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return df[col]
    raise BinanceVisionAdapterError(f"Colonne requise absente pour {label}. Candidates={candidates}")


def _pick_symbol_column(df: pd.DataFrame, fallback: Optional[str]) -> pd.Series:
    if "symbol" in df.columns:
        series = df["symbol"]
        if str(series.dtype) == "string":
            return series.str.upper()
        return series.astype("string").str.upper()
    if fallback is not None:
        return _constant_series(len(df), fallback.upper(), dtype="string")
    return _constant_series(len(df), pd.NA, dtype="string")


def _pick_optional_numeric(df: pd.DataFrame, candidates: list[str]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            series = df[col]
            if str(series.dtype) == "Float64":
                return series
            return pd.to_numeric(series, errors="coerce").astype("Float64")
    return _constant_series(len(df), pd.NA, dtype="Float64")


def _pick_optional_int(df: pd.DataFrame, candidates: list[str]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            series = df[col]
            if str(series.dtype) == "Int64":
                return series
            return pd.to_numeric(series, errors="coerce").astype("Int64")
    return _constant_series(len(df), pd.NA, dtype="Int64")


def _pick_optional_bool(df: pd.DataFrame, candidates: list[str]) -> pd.Series:
    mapping = {
        "true": True,
        "false": False,
        "1": True,
        "0": False,
        "t": True,
        "f": False,
        "yes": True,
        "no": False,
        True: True,
        False: False,
        1: True,
        0: False,
    }
    for col in candidates:
        if col in df.columns:
            series = df[col]
            if str(series.dtype) == "boolean":
                return series
            normalized = series.astype("string").str.strip().str.lower()
            return normalized.map(mapping).astype("boolean")
    return _constant_series(len(df), pd.NA, dtype="boolean")


def _pick_optional_datetime(df: pd.DataFrame, candidates: list[str]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            series = df[col]
            if str(series.dtype) == "datetime64[ns, UTC]":
                return series
            return pd.to_datetime(series, errors="coerce", utc=True)
    return _constant_series(len(df), pd.NaT, dtype="datetime64[ns, UTC]")


def _aggressor_side_from_is_buyer_maker(series: pd.Series) -> pd.Series:
    return series.map({True: "sell", False: "buy", pd.NA: pd.NA}).astype("string")


def _constant_series(length: int, value: Any, dtype: Optional[str] = None) -> pd.Series:
    data = [value] * length
    s = pd.Series(data)
    if dtype is None:
        return s
    try:
        return s.astype(dtype)
    except (TypeError, ValueError, OutOfBoundsDatetime) as exc:
        raise BinanceVisionAdapterError(
            f"Impossible de caster une série constante vers {dtype}: value={value!r}, length={length}, error={exc}"
        ) from exc


def _empty_frame_for_dataset(dataset: str) -> pd.DataFrame:
    cols = _EMPTY_COLUMNS_BY_DATASET.get(dataset, _EMPTY_COLUMNS_BY_DATASET["_klines_like"])
    return pd.DataFrame(columns=cols)
