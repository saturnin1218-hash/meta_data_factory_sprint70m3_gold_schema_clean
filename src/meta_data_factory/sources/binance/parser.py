from __future__ import annotations

import logging
import re
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Any

import pandas as pd

logger = logging.getLogger(__name__)

try:
    import polars as pl
except Exception as exc:
    logger.info("Polars indisponible pour le parser Binance; fallback pandas activé. cause=%s", exc)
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

HEADERED_REQUIRED_COLUMNS = {
    "metrics": {"symbol", "create_time"},
    # Le funding rate Binance Vision est parfois livré sans colonne symbol explicite.
    # Le symbole est alors porté par le chemin/nom du fichier et réinjecté à l'adaptation.
    "fundingRate": set(),
}

KLINES_LIKE_DATASETS = {
    "klines",
    "markPriceKlines",
    "indexPriceKlines",
    "premiumIndexKlines",
    "bookTicker",
    "spotKlines",
}

KLINES_LIKE_CANONICAL_COLUMNS = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "ignore",
]

KLINES_LIKE_HEADER_ALIASES = {
    "open_time": "open_time",
    "opentime": "open_time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "close_time": "close_time",
    "closetime": "close_time",
    "quote_asset_volume": "quote_asset_volume",
    "quoteassetvolume": "quote_asset_volume",
    "quote_volume": "quote_asset_volume",
    "quotevolume": "quote_asset_volume",
    "count": "number_of_trades",
    "trades": "number_of_trades",
    "number_of_trades": "number_of_trades",
    "numberoftrades": "number_of_trades",
    "taker_buy_volume": "taker_buy_base_asset_volume",
    "taker_buy_base_asset_volume": "taker_buy_base_asset_volume",
    "takerbuybaseassetvolume": "taker_buy_base_asset_volume",
    "taker_buy_base_volume": "taker_buy_base_asset_volume",
    "taker_buy_quote_volume": "taker_buy_quote_asset_volume",
    "taker_buy_quote_asset_volume": "taker_buy_quote_asset_volume",
    "takerbuyquoteassetvolume": "taker_buy_quote_asset_volume",
    "taker_buy_quote_vol": "taker_buy_quote_asset_volume",
    "ignore": "ignore",
}


BOOKTICKER_CANONICAL_COLUMNS = [
    "update_id",
    "best_bid_price",
    "best_bid_qty",
    "best_ask_price",
    "best_ask_qty",
    "transaction_time",
    "event_time",
]

BOOKTICKER_HEADER_ALIASES = {
    "update_id": "update_id",
    "updateid": "update_id",
    "u": "update_id",
    "best_bid_price": "best_bid_price",
    "bestbidprice": "best_bid_price",
    "bidprice": "best_bid_price",
    "b": "best_bid_price",
    "best_bid_qty": "best_bid_qty",
    "bestbidqty": "best_bid_qty",
    "bidqty": "best_bid_qty",
    "B": "best_bid_qty",
    "best_ask_price": "best_ask_price",
    "bestaskprice": "best_ask_price",
    "askprice": "best_ask_price",
    "a": "best_ask_price",
    "best_ask_qty": "best_ask_qty",
    "bestaskqty": "best_ask_qty",
    "askqty": "best_ask_qty",
    "A": "best_ask_qty",
    "transaction_time": "transaction_time",
    "transactiontime": "transaction_time",
    "transact_time": "transaction_time",
    "time": "transaction_time",
    "T": "transaction_time",
    "event_time": "event_time",
    "eventtime": "event_time",
    "E": "event_time",
}

AGGTRADES_CANONICAL_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

AGGTRADES_HEADER_ALIASES = {
    "agg_trade_id": "agg_trade_id",
    "aggtradeid": "agg_trade_id",
    "aggid": "agg_trade_id",
    "a": "agg_trade_id",
    "price": "price",
    "p": "price",
    "quantity": "quantity",
    "qty": "quantity",
    "q": "quantity",
    "first_trade_id": "first_trade_id",
    "firsttradeid": "first_trade_id",
    "f": "first_trade_id",
    "last_trade_id": "last_trade_id",
    "lasttradeid": "last_trade_id",
    "l": "last_trade_id",
    "transact_time": "transact_time",
    "tradetime": "transact_time",
    "tradedtime": "transact_time",
    "timestamp": "transact_time",
    "time": "transact_time",
    "t": "transact_time",
    "is_buyer_maker": "is_buyer_maker",
    "isbuyermaker": "is_buyer_maker",
    "buyermaker": "is_buyer_maker",
    "m": "is_buyer_maker",
}

METRICS_HEADER_ALIASES = {
    "symbol": "symbol",
    "createtime": "create_time",
    "create_time": "create_time",
    "sumopeninterest": "sum_open_interest",
    "sum_open_interest": "sum_open_interest",
    "sumopeninterestvalue": "sum_open_interest_value",
    "sum_open_interest_value": "sum_open_interest_value",
    "counttoptraderlongshortratio": "count_toptrader_long_short_ratio",
    "sumtoptraderlongshortratio": "sum_toptrader_long_short_ratio",
    "countlongshortratio": "count_long_short_ratio",
    "sumtakerlongshortvolratio": "sum_taker_long_short_vol_ratio",
}

FUNDINGRATE_HEADER_ALIASES = {
    "symbol": "symbol",
    "fundingtime": "fundingTime",
    "funding_time": "fundingTime",
    "calctime": "calc_time",
    "calc_time": "calc_time",
    "fundingrate": "fundingRate",
    "funding_rate": "fundingRate",
    "lastfundingrate": "lastFundingRate",
    "last_funding_rate": "lastFundingRate",
    "markprice": "markPrice",
    "mark_price": "markPrice",
}

CSV_SNIFF_MAX_BYTES = 262_144
CSV_SNIFF_CHUNK_SIZE = 8_192

BOOKTICKER_READ_DTYPES = {
    "update_id": "Int64",
    "best_bid_price": "float64",
    "best_bid_qty": "float64",
    "best_ask_price": "float64",
    "best_ask_qty": "float64",
    "transaction_time": "string",
    "event_time": "string",
}

AGGTRADES_READ_DTYPES = {
    "agg_trade_id": "Int64",
    "price": "float64",
    "quantity": "float64",
    "first_trade_id": "Int64",
    "last_trade_id": "Int64",
    "transact_time": "string",
    "is_buyer_maker": "string",
}

KLINES_LIKE_READ_DTYPES = {
    "open_time": "string",
    "open": "float64",
    "high": "float64",
    "low": "float64",
    "close": "float64",
    "volume": "float64",
    "close_time": "string",
    "quote_asset_volume": "float64",
    "number_of_trades": "Int64",
    "taker_buy_base_asset_volume": "float64",
    "taker_buy_quote_asset_volume": "float64",
    "ignore": "string",
}


@dataclass(frozen=True)
class ParsedBinanceFile:
    dataset: str
    source_path: Path
    zip_member_name: str
    dataframe: pd.DataFrame
    row_count: int
    column_count: int


@dataclass(frozen=True)
class ParsedBinancePolarsFile:
    dataset: str
    source_path: Path
    zip_member_name: str
    dataframe: Any
    row_count: int
    column_count: int


class BinanceVisionParseError(Exception):
    pass


def parse_binance_vision_zip(
    zip_path: str | Path,
    dataset: str,
    symbol: Optional[str] = None,
    interval: Optional[str] = None,
    encoding: str = "utf-8",
    parser_engine: str = "auto",
) -> ParsedBinanceFile:
    zip_path = Path(zip_path)

    if dataset not in SUPPORTED_DATASETS:
        raise BinanceVisionParseError(f"Dataset non supporté: {dataset}")
    if not zip_path.exists():
        raise BinanceVisionParseError(f"ZIP introuvable: {zip_path}")
    if not zip_path.is_file():
        raise BinanceVisionParseError(f"Chemin non valide: {zip_path}")

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            bad_member = zf.testzip()
            if bad_member is not None:
                raise BinanceVisionParseError(f"Archive corrompue: premier membre invalide={bad_member}")
            csv_members = _select_csv_members(zf.namelist())
            if not csv_members:
                raise BinanceVisionParseError(f"Aucun CSV trouvé dans {zip_path}")
            if len(csv_members) != 1:
                raise BinanceVisionParseError(f"ZIP ambigu: plusieurs CSV trouvés dans {zip_path}: {csv_members}")
            csv_name = csv_members[0]
            _validate_member_contract(csv_name=csv_name, dataset=dataset, symbol=symbol, interval=interval)
            member_info = zf.getinfo(csv_name)
            if member_info.file_size == 0:
                raise BinanceVisionParseError(f"CSV vide dans {zip_path} ({csv_name})")
            df = _read_csv_member(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding, parser_engine=parser_engine)
    except zipfile.BadZipFile as exc:
        raise BinanceVisionParseError(f"ZIP invalide: {zip_path}") from exc
    except (OSError, RuntimeError, ValueError) as exc:
        if isinstance(exc, BinanceVisionParseError):
            raise
        raise BinanceVisionParseError(f"Erreur lecture ZIP {zip_path}: {exc}") from exc

    if df.empty:
        raise BinanceVisionParseError(f"CSV sans lignes exploitables dans {zip_path} ({csv_name})")

    df = _postprocess_dataset(
        df=df,
        dataset=dataset,
        symbol=symbol,
        interval=interval,
        source_path=zip_path,
        zip_member_name=csv_name,
    )

    return ParsedBinanceFile(
        dataset=dataset,
        source_path=zip_path,
        zip_member_name=csv_name,
        dataframe=df,
        row_count=len(df),
        column_count=len(df.columns),
    )


def parse_binance_vision_zip_polars(
    zip_path: str | Path,
    dataset: str,
    symbol: Optional[str] = None,
    interval: Optional[str] = None,
    encoding: str = "utf-8",
) -> ParsedBinancePolarsFile:
    if pl is None:
        raise BinanceVisionParseError("Polars non disponible pour le parsing raw natif bronze.")

    zip_path = Path(zip_path)
    if dataset not in SUPPORTED_DATASETS:
        raise BinanceVisionParseError(f"Dataset non supporté: {dataset}")
    if not zip_path.exists():
        raise BinanceVisionParseError(f"ZIP introuvable: {zip_path}")
    if not zip_path.is_file():
        raise BinanceVisionParseError(f"Chemin non valide: {zip_path}")

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            bad_member = zf.testzip()
            if bad_member is not None:
                raise BinanceVisionParseError(f"Archive corrompue: premier membre invalide={bad_member}")
            csv_members = _select_csv_members(zf.namelist())
            if not csv_members:
                raise BinanceVisionParseError(f"Aucun CSV trouvé dans {zip_path}")
            if len(csv_members) != 1:
                raise BinanceVisionParseError(f"ZIP ambigu: plusieurs CSV trouvés dans {zip_path}: {csv_members}")
            csv_name = csv_members[0]
            _validate_member_contract(csv_name=csv_name, dataset=dataset, symbol=symbol, interval=interval)
            member_info = zf.getinfo(csv_name)
            if member_info.file_size == 0:
                raise BinanceVisionParseError(f"CSV vide dans {zip_path} ({csv_name})")
            df = _read_csv_member_polars(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding)
    except zipfile.BadZipFile as exc:
        raise BinanceVisionParseError(f"ZIP invalide: {zip_path}") from exc

    if df.height == 0:
        raise BinanceVisionParseError(f"CSV sans lignes exploitables dans {zip_path} ({csv_name})")

    df = _postprocess_dataset_polars(
        df=df,
        dataset=dataset,
        symbol=symbol,
        interval=interval,
        source_path=zip_path,
        zip_member_name=csv_name,
    )
    return ParsedBinancePolarsFile(
        dataset=dataset,
        source_path=zip_path,
        zip_member_name=csv_name,
        dataframe=df,
        row_count=int(df.height),
        column_count=int(df.width),
    )


def _read_csv_member(zf: zipfile.ZipFile, csv_name: str, dataset: str, encoding: str, parser_engine: str = "auto") -> pd.DataFrame:
    try:
        if dataset in {"metrics", "fundingRate"}:
            return _read_headered_dataset_csv(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding)

        if dataset == "aggTrades":
            return _read_aggtrades_csv(zf=zf, csv_name=csv_name, encoding=encoding, parser_engine=parser_engine)

        if dataset == "bookTicker":
            return _read_bookticker_csv(zf=zf, csv_name=csv_name, encoding=encoding, parser_engine=parser_engine)

        if dataset in KLINES_LIKE_DATASETS:
            return _read_klines_like_csv(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding, parser_engine=parser_engine)
    except UnicodeDecodeError as exc:
        raise BinanceVisionParseError(f"Erreur d'encodage sur {dataset}: {exc}") from exc
    except pd.errors.EmptyDataError as exc:
        raise BinanceVisionParseError(f"CSV vide pour {dataset}") from exc
    except pd.errors.ParserError as exc:
        raise BinanceVisionParseError(f"CSV invalide pour {dataset}: {exc}") from exc

    raise BinanceVisionParseError(f"Dataset non géré: {dataset}")



def _read_csv_member_polars(zf: zipfile.ZipFile, csv_name: str, dataset: str, encoding: str):
    if pl is None:
        raise BinanceVisionParseError("Polars non disponible")
    try:
        if dataset in {"metrics", "fundingRate"}:
            return _read_headered_dataset_csv_polars(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding)
        if dataset == "aggTrades":
            return _read_aggtrades_csv_polars(zf=zf, csv_name=csv_name, encoding=encoding)
        if dataset == "bookTicker":
            return _read_bookticker_csv_polars(zf=zf, csv_name=csv_name, encoding=encoding)
        if dataset in KLINES_LIKE_DATASETS:
            return _read_klines_like_csv_polars(zf=zf, csv_name=csv_name, dataset=dataset, encoding=encoding)
    except Exception as exc:
        raise BinanceVisionParseError(f"CSV invalide pour {dataset}: {exc}") from exc
    raise BinanceVisionParseError(f"Dataset non géré: {dataset}")


def _rename_columns_by_aliases_polars(df, aliases: dict[str, str]):
    normalized_aliases = _normalized_aliases(aliases)
    rename_map = {}
    for col in df.columns:
        token = _normalize_header_token(col)
        rename_map[col] = normalized_aliases.get(token, str(col).replace("\ufeff", "").strip())
    return df.rename(rename_map)


def _read_headered_dataset_csv_polars(zf: zipfile.ZipFile, csv_name: str, dataset: str, encoding: str):
    with zf.open(csv_name) as member:
        df = _polars_read_csv(member, has_header=True, encoding=encoding)
    aliases = METRICS_HEADER_ALIASES if dataset == "metrics" else FUNDINGRATE_HEADER_ALIASES
    df = _rename_columns_by_aliases_polars(df, aliases)
    return df


def _read_aggtrades_csv_polars(zf: zipfile.ZipFile, csv_name: str, encoding: str):
    expected_width = len(AGGTRADES_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(first_row, AGGTRADES_HEADER_ALIASES, {"agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"})
    with zf.open(csv_name) as member:
        if has_header:
            df = _polars_read_csv(member, has_header=True, encoding=encoding)
            df = _rename_columns_by_aliases_polars(df, AGGTRADES_HEADER_ALIASES)
            if df.width < expected_width:
                raise BinanceVisionParseError(f"Dataset aggTrades: largeur insuffisante avec header ({df.width} < {expected_width}).")
            return df.select([pl.col(c) for c in df.columns[:expected_width]]).rename(dict(zip(df.columns[:expected_width], AGGTRADES_CANONICAL_COLUMNS)))
        return _polars_read_csv(member, has_header=False, new_columns=AGGTRADES_CANONICAL_COLUMNS, columns=list(range(expected_width)), schema_overrides=_polars_dtype_overrides(AGGTRADES_READ_DTYPES), encoding=encoding)


def _read_bookticker_csv(zf: zipfile.ZipFile, csv_name: str, encoding: str, parser_engine: str = "auto") -> pd.DataFrame:
    expected_width = len(BOOKTICKER_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(first_row, BOOKTICKER_HEADER_ALIASES, {"update_id", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"})
    if has_header:
        with zf.open(csv_name) as member:
            header_df = pd.read_csv(member, encoding=encoding)
        header_df = _rename_columns_by_aliases(header_df, BOOKTICKER_HEADER_ALIASES)
        _validate_fixed_width_dataset(header_df, "bookTicker", expected_width)
        header_df.columns = BOOKTICKER_CANONICAL_COLUMNS
        return header_df
    with zf.open(csv_name) as member:
        df = pd.read_csv(member, header=None, names=BOOKTICKER_CANONICAL_COLUMNS, usecols=list(range(expected_width)), dtype=BOOKTICKER_READ_DTYPES, encoding=encoding)
    _validate_fixed_width_dataset(df, "bookTicker", expected_width)
    return df

def _read_bookticker_csv_polars(zf: zipfile.ZipFile, csv_name: str, encoding: str):
    expected_width = len(BOOKTICKER_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(first_row, BOOKTICKER_HEADER_ALIASES, {"update_id", "best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"})
    with zf.open(csv_name) as member:
        if has_header:
            df = _polars_read_csv(member, has_header=True, encoding=encoding)
            df = _rename_columns_by_aliases_polars(df, BOOKTICKER_HEADER_ALIASES)
            if df.width < expected_width:
                raise BinanceVisionParseError(f"Dataset bookTicker: largeur insuffisante avec header ({df.width} < {expected_width}).")
            return df.select([pl.col(c) for c in df.columns[:expected_width]]).rename(dict(zip(df.columns[:expected_width], BOOKTICKER_CANONICAL_COLUMNS)))
        return _polars_read_csv(member, has_header=False, new_columns=BOOKTICKER_CANONICAL_COLUMNS, columns=list(range(expected_width)), schema_overrides=_polars_dtype_overrides(BOOKTICKER_READ_DTYPES), encoding=encoding)

def _read_klines_like_csv_polars(zf: zipfile.ZipFile, csv_name: str, dataset: str, encoding: str):
    expected_width = len(KLINES_LIKE_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(first_row, KLINES_LIKE_HEADER_ALIASES, {"open_time", "close_time", "open", "high", "low", "close"})
    with zf.open(csv_name) as member:
        if has_header:
            df = _polars_read_csv(member, has_header=True, encoding=encoding)
            df = _rename_columns_by_aliases_polars(df, KLINES_LIKE_HEADER_ALIASES)
            if df.width < expected_width:
                raise BinanceVisionParseError(f"Dataset {dataset}: largeur insuffisante avec header ({df.width} < {expected_width}).")
            return df.select([pl.col(c) for c in df.columns[:expected_width]]).rename(dict(zip(df.columns[:expected_width], KLINES_LIKE_CANONICAL_COLUMNS)))
        return _polars_read_csv(member, has_header=False, new_columns=KLINES_LIKE_CANONICAL_COLUMNS, columns=list(range(expected_width)), schema_overrides=_polars_dtype_overrides(KLINES_LIKE_READ_DTYPES), encoding=encoding)


def _postprocess_dataset_polars(df, dataset: str, symbol: Optional[str], interval: Optional[str], source_path: Path, zip_member_name: str):
    if pl is None:
        raise BinanceVisionParseError("Polars non disponible")
    df = df.with_columns(
        pl.lit(dataset).alias("_source_dataset"),
        pl.lit(str(source_path)).alias("_source_file"),
        pl.lit(zip_member_name).alias("_source_zip_member"),
        pl.lit(symbol.upper() if symbol is not None else None).alias("_requested_symbol"),
        pl.lit(interval).alias("_requested_interval"),
    )
    if dataset == "metrics":
        exprs=[]
        for c in ["sum_open_interest","sum_open_interest_value","count_toptrader_long_short_ratio","sum_toptrader_long_short_ratio","count_long_short_ratio","sum_taker_long_short_vol_ratio"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        if "create_time" in df.columns: exprs.append(_pl_to_utc_expr("create_time", df.schema.get("create_time")).alias("create_time"))
        if "symbol" in df.columns: exprs.append(pl.col("symbol").cast(pl.Utf8, strict=False).str.to_uppercase().alias("symbol"))
        if exprs: df=df.with_columns(*exprs)
    elif dataset == "fundingRate":
        exprs=[]
        for c in ["fundingRate","funding_rate","lastFundingRate","last_funding_rate","markPrice","mark_price"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        for c in ["fundingTime","funding_time","calc_time"]:
            if c in df.columns: exprs.append(_pl_to_utc_expr(c, df.schema.get(c)).alias(c))
        if "symbol" in df.columns: exprs.append(pl.col("symbol").cast(pl.Utf8, strict=False).str.to_uppercase().alias("symbol"))
        if exprs: df=df.with_columns(*exprs)
    elif dataset == "aggTrades":
        exprs=[]
        for c in ["agg_trade_id","first_trade_id","last_trade_id"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Int64, strict=False).alias(c))
        for c in ["price","quantity"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        if "is_buyer_maker" in df.columns: exprs.append(_pl_to_bool_expr("is_buyer_maker").alias("is_buyer_maker"))
        if "transact_time" in df.columns: exprs.append(_pl_to_utc_expr("transact_time", df.schema.get("transact_time")).alias("transact_time"))
        if exprs: df=df.with_columns(*exprs)
    elif dataset == "bookTicker":
        exprs=[]
        for c in ["update_id"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Int64, strict=False).alias(c))
        for c in ["best_bid_price","best_bid_qty","best_ask_price","best_ask_qty"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        # Binance Vision bookTicker timestamps are epoch milliseconds.
        # Do not use the generic mixed timestamp parser here: Polars may still
        # evaluate the text strptime branch on numeric string data and fail
        # during eager collection. Epoch-ms conversion is both faster and safer.
        for c in ["transaction_time", "event_time"]:
            if c in df.columns: exprs.append(_pl_epoch_ms_expr(c).alias(c))
        if exprs: df=df.with_columns(*exprs)
    elif dataset in KLINES_LIKE_DATASETS:
        exprs=[]
        rename_map={}
        if "count" in df.columns and "number_of_trades" not in df.columns: rename_map["count"]="number_of_trades"
        if "taker_buy_volume" in df.columns and "taker_buy_base_asset_volume" not in df.columns: rename_map["taker_buy_volume"]="taker_buy_base_asset_volume"
        if "taker_buy_quote_volume" in df.columns and "taker_buy_quote_asset_volume" not in df.columns: rename_map["taker_buy_quote_volume"]="taker_buy_quote_asset_volume"
        if rename_map: df=df.rename(rename_map)
        for c in ["open","high","low","close","volume","quote_asset_volume","taker_buy_base_asset_volume","taker_buy_quote_asset_volume"]:
            if c in df.columns: exprs.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        if "number_of_trades" in df.columns: exprs.append(pl.col("number_of_trades").cast(pl.Int64, strict=False).alias("number_of_trades"))
        if "open_time" in df.columns: exprs.append(_pl_epoch_ms_expr("open_time").alias("open_time"))
        if "close_time" in df.columns: exprs.append(_pl_epoch_ms_expr("close_time").alias("close_time"))
        if exprs: df=df.with_columns(*exprs)
    primary_ts = _infer_primary_timestamp_column_polars(df)
    if primary_ts is not None:
        df = df.sort(primary_ts)
    return df


def _infer_primary_timestamp_column_polars(df) -> Optional[str]:
    for col in ["create_time", "fundingTime", "funding_time", "calc_time", "transact_time", "transaction_time", "event_time", "open_time", "close_time"]:
        if col in df.columns:
            return col
    return None


def _pl_to_bool_expr(col: str):
    return (
        pl.col(col).cast(pl.Utf8, strict=False).str.strip_chars().str.to_lowercase()
        .replace({"true": "true", "false": "false", "1": "true", "0": "false"})
        .replace({"true": True, "false": False}, default=None)
        .cast(pl.Boolean, strict=False)
    )


def _pl_epoch_ms_expr(col: str):
    return pl.from_epoch(pl.col(col).cast(pl.Int64, strict=False), time_unit="ms").dt.replace_time_zone("UTC")


def _pl_to_utc_expr(col: str, dtype=None):
    numeric = pl.col(col).cast(pl.Int64, strict=False)
    is_numeric_dtype = dtype in {pl.Int64, pl.Int32, pl.Int16, pl.Int8, pl.UInt64, pl.UInt32, pl.UInt16, pl.UInt8, pl.Float64, pl.Float32}
    epoch_expr = (
        pl.when(numeric.is_not_null() & (numeric > 100_000_000_000_000))
        .then(pl.from_epoch(numeric, time_unit="us").dt.replace_time_zone("UTC"))
        .when(numeric.is_not_null() & (numeric > 100_000_000_000))
        .then(pl.from_epoch(numeric, time_unit="ms").dt.replace_time_zone("UTC"))
        .when(numeric.is_not_null() & (numeric > 1_000_000_000))
        .then(pl.from_epoch(numeric, time_unit="s").dt.replace_time_zone("UTC"))
    )
    if is_numeric_dtype:
        return epoch_expr.otherwise(None)
    text = pl.col(col).cast(pl.Utf8, strict=False)
    return epoch_expr.otherwise(text.str.to_datetime(strict=False).dt.replace_time_zone("UTC"))


def _normalize_header_token(value: object) -> str:
    text = str(value).replace("\ufeff", "").strip().lower()
    text = re.sub(r"[^a-z0-9]+", "", text)
    return text


def _normalized_aliases(aliases: dict[str, str]) -> dict[str, str]:
    return {_normalize_header_token(key): value for key, value in aliases.items()}


def _rename_columns_by_aliases(df: pd.DataFrame, aliases: dict[str, str]) -> pd.DataFrame:
    normalized_aliases = _normalized_aliases(aliases)
    renamed = []
    for col in df.columns:
        token = _normalize_header_token(col)
        renamed.append(normalized_aliases.get(token, str(col).replace("\ufeff", "").strip()))
    out = df.copy()
    out.columns = renamed
    return out


def _read_headered_dataset_csv(
    zf: zipfile.ZipFile,
    csv_name: str,
    dataset: str,
    encoding: str,
) -> pd.DataFrame:
    with zf.open(csv_name) as member:
        df = pd.read_csv(member, encoding=encoding, low_memory=False)
    aliases = METRICS_HEADER_ALIASES if dataset == "metrics" else FUNDINGRATE_HEADER_ALIASES
    df = _rename_columns_by_aliases(df, aliases)
    _validate_headered_dataset(df, dataset)
    return df


def _use_polars_parser(parser_engine: str) -> bool:
    if parser_engine not in {"auto", "pandas", "polars"}:
        raise BinanceVisionParseError(f"parser_engine invalide: {parser_engine}")
    if parser_engine == "pandas":
        return False
    return pl is not None


def _polars_dtype_overrides(dtype_map: dict[str, str]) -> dict[str, object]:
    if pl is None:
        return {}
    mapping = {
        "Int64": pl.Int64,
        "float64": pl.Float64,
        "string": pl.Utf8,
        "bool": pl.Boolean,
        "boolean": pl.Boolean,
    }
    return {col: mapping.get(dtype, pl.Utf8) for col, dtype in dtype_map.items()}


def _polars_read_csv(member, *, has_header: bool, encoding: str, new_columns: list[str] | None = None, columns: list[int] | None = None, schema_overrides: dict[str, object] | None = None):
    if pl is None:
        raise RuntimeError("polars non disponible")
    kwargs = {
        "has_header": has_header,
        "encoding": "utf8-lossy",
        "ignore_errors": False,
        "truncate_ragged_lines": True,
    }
    if new_columns is not None:
        kwargs["new_columns"] = new_columns
    if columns is not None:
        kwargs["columns"] = columns
    if schema_overrides:
        kwargs["schema_overrides"] = schema_overrides
    return pl.read_csv(member, **kwargs)



def _first_nonempty_csv_row(zf: zipfile.ZipFile, csv_name: str, encoding: str) -> list[str]:
    buffer = b""
    total_read = 0
    with zf.open(csv_name) as member:
        while total_read < CSV_SNIFF_MAX_BYTES:
            chunk = member.read(min(CSV_SNIFF_CHUNK_SIZE, CSV_SNIFF_MAX_BYTES - total_read))
            if not chunk:
                break
            buffer += chunk
            total_read += len(chunk)
            text = buffer.decode(encoding, errors="replace")
            for line in text.splitlines():
                cleaned = line.replace("\ufeff", "").strip()
                if cleaned:
                    return [part.strip() for part in cleaned.split(",")]
    if not buffer:
        return []
    text = buffer.decode(encoding, errors="replace")
    for line in text.splitlines():
        cleaned = line.replace("\ufeff", "").strip()
        if cleaned:
            return [part.strip() for part in cleaned.split(",")]
    return []


def _looks_like_header_row(tokens: list[str], aliases: dict[str, str], required: set[str]) -> bool:
    normalized_aliases = _normalized_aliases(aliases)
    normalized = [_normalize_header_token(token) for token in tokens]
    renamed = {normalized_aliases.get(token, token) for token in normalized if token}
    return required.issubset(renamed)



def _validate_fundingrate_headered_dataset(df: pd.DataFrame) -> None:
    lowered = {str(c).strip() for c in df.columns}
    timestamp_candidates = {"fundingTime", "funding_time", "calc_time"}
    rate_candidates = {"fundingRate", "funding_rate", "lastFundingRate", "last_funding_rate"}
    if not lowered.intersection(timestamp_candidates):
        raise BinanceVisionParseError(
            "Dataset fundingRate: colonne de temps absente (fundingTime/funding_time/calc_time)."
        )
    if not lowered.intersection(rate_candidates):
        raise BinanceVisionParseError(
            "Dataset fundingRate: colonne de funding absente (fundingRate/funding_rate/lastFundingRate)."
        )


def _read_aggtrades_csv(zf: zipfile.ZipFile, csv_name: str, encoding: str, parser_engine: str = "auto") -> pd.DataFrame:
    expected_width = len(AGGTRADES_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(
        first_row,
        AGGTRADES_HEADER_ALIASES,
        {"agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"},
    )

    if has_header:
        with zf.open(csv_name) as member:
            if _use_polars_parser(parser_engine):
                try:
                    header_df = _polars_read_csv(member, has_header=True, encoding=encoding).to_pandas()
                except Exception as exc:
                    logger.warning("Fallback parser Polars->Pandas activé pour aggTrades headered: file=%s cause=%s", csv_name, exc)
                    member.close()
                    with zf.open(csv_name) as fallback_member:
                        header_df = pd.read_csv(fallback_member, encoding=encoding, low_memory=False)
            else:
                header_df = pd.read_csv(member, encoding=encoding, low_memory=False)
        header_df = _rename_columns_by_aliases(header_df, AGGTRADES_HEADER_ALIASES)
        if header_df.shape[1] < expected_width:
            raise BinanceVisionParseError(
                f"Dataset aggTrades: largeur insuffisante avec header ({header_df.shape[1]} < {expected_width})."
            )
        header_df = header_df.iloc[:, :expected_width].copy()
        header_df.columns = AGGTRADES_CANONICAL_COLUMNS
        _validate_aggtrades_columns(header_df)
        return _coerce_read_dtypes(header_df, AGGTRADES_READ_DTYPES)

    with zf.open(csv_name) as member:
        if _use_polars_parser(parser_engine):
            try:
                raw_df = _polars_read_csv(
                    member,
                    has_header=False,
                    new_columns=AGGTRADES_CANONICAL_COLUMNS,
                    columns=list(range(expected_width)),
                    schema_overrides=_polars_dtype_overrides(AGGTRADES_READ_DTYPES),
                    encoding=encoding,
                ).to_pandas()
            except Exception as exc:
                logger.warning("Fallback parser Polars->Pandas activé pour aggTrades fixed-width: file=%s cause=%s", csv_name, exc)
                member.close()
                with zf.open(csv_name) as fallback_member:
                    raw_df = pd.read_csv(
                        fallback_member,
                        header=None,
                        names=AGGTRADES_CANONICAL_COLUMNS,
                        usecols=list(range(expected_width)),
                        dtype=AGGTRADES_READ_DTYPES,
                        encoding=encoding,
                        low_memory=False,
                    )
        else:
            raw_df = pd.read_csv(
                member,
                header=None,
                names=AGGTRADES_CANONICAL_COLUMNS,
                usecols=list(range(expected_width)),
                dtype=AGGTRADES_READ_DTYPES,
                encoding=encoding,
                low_memory=False,
            )
    _validate_fixed_width_dataset(raw_df, "aggTrades", expected_width)
    return raw_df


def _validate_aggtrades_columns(df: pd.DataFrame) -> None:
    required = {"agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"}
    missing = sorted(required.difference(set(df.columns)))
    if missing:
        raise BinanceVisionParseError(
            f"Colonnes requises absentes pour aggTrades: missing={missing}, found={list(df.columns)}"
        )


def _read_klines_like_csv(zf: zipfile.ZipFile, csv_name: str, dataset: str, encoding: str, parser_engine: str = "auto") -> pd.DataFrame:
    expected_width = len(KLINES_LIKE_CANONICAL_COLUMNS)
    first_row = _first_nonempty_csv_row(zf, csv_name, encoding)
    has_header = _looks_like_header_row(
        first_row,
        KLINES_LIKE_HEADER_ALIASES,
        {"open_time", "close_time", "open", "high", "low", "close"},
    )

    if has_header:
        with zf.open(csv_name) as member:
            if _use_polars_parser(parser_engine):
                try:
                    header_df = _polars_read_csv(member, has_header=True, encoding=encoding).to_pandas()
                except Exception as exc:
                    logger.warning("Fallback parser Polars->Pandas activé pour %s headered: file=%s cause=%s", dataset, csv_name, exc)
                    member.close()
                    with zf.open(csv_name) as fallback_member:
                        header_df = pd.read_csv(fallback_member, encoding=encoding, low_memory=False)
            else:
                header_df = pd.read_csv(member, encoding=encoding, low_memory=False)
        header_df = _rename_columns_by_aliases(header_df, KLINES_LIKE_HEADER_ALIASES)
        if header_df.shape[1] < expected_width:
            raise BinanceVisionParseError(
                f"Dataset {dataset}: largeur insuffisante avec header ({header_df.shape[1]} < {expected_width})."
            )
        header_df = header_df.iloc[:, :expected_width].copy()
        header_df.columns = KLINES_LIKE_CANONICAL_COLUMNS
        _validate_klines_like_columns(header_df, dataset)
        return _coerce_read_dtypes(header_df, KLINES_LIKE_READ_DTYPES)

    with zf.open(csv_name) as member:
        if _use_polars_parser(parser_engine):
            try:
                raw_df = _polars_read_csv(
                    member,
                    has_header=False,
                    new_columns=KLINES_LIKE_CANONICAL_COLUMNS,
                    columns=list(range(expected_width)),
                    schema_overrides=_polars_dtype_overrides(KLINES_LIKE_READ_DTYPES),
                    encoding=encoding,
                ).to_pandas()
            except Exception as exc:
                logger.warning("Fallback parser Polars->Pandas activé pour %s fixed-width: file=%s cause=%s", dataset, csv_name, exc)
                member.close()
                with zf.open(csv_name) as fallback_member:
                    raw_df = pd.read_csv(
                        fallback_member,
                        header=None,
                        names=KLINES_LIKE_CANONICAL_COLUMNS,
                        usecols=list(range(expected_width)),
                        dtype=KLINES_LIKE_READ_DTYPES,
                        encoding=encoding,
                        low_memory=False,
                    )
        else:
            raw_df = pd.read_csv(
                member,
                header=None,
                names=KLINES_LIKE_CANONICAL_COLUMNS,
                usecols=list(range(expected_width)),
                dtype=KLINES_LIKE_READ_DTYPES,
                encoding=encoding,
                low_memory=False,
            )
    _validate_fixed_width_dataset(raw_df, dataset, expected_width)
    return raw_df


def _coerce_read_dtypes(df: pd.DataFrame, dtype_map: dict[str, str]) -> pd.DataFrame:
    out = df.copy()
    for col, dtype in dtype_map.items():
        if col not in out.columns:
            continue
        try:
            out[col] = out[col].astype(dtype)
        except (TypeError, ValueError):
            # On retombe sur la coercition post-parse existante pour préserver la robustesse.
            continue
    return out


def _postprocess_dataset(
    df: pd.DataFrame,
    dataset: str,
    symbol: Optional[str],
    interval: Optional[str],
    source_path: Path,
    zip_member_name: str,
) -> pd.DataFrame:
    df = df.copy()
    df.columns = [str(c).strip() for c in df.columns]
    df["_source_dataset"] = dataset
    df["_source_file"] = str(source_path)
    df["_source_zip_member"] = zip_member_name
    if symbol is not None:
        df["_requested_symbol"] = symbol.upper()
    if interval is not None:
        df["_requested_interval"] = interval

    if dataset == "metrics":
        df = _postprocess_metrics(df)
    elif dataset == "fundingRate":
        df = _postprocess_funding(df)
    elif dataset == "aggTrades":
        df = _postprocess_aggtrades(df)
    elif dataset in {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"}:
        df = _postprocess_klines_like(df)

    primary_ts = _infer_primary_timestamp_column(df)
    if primary_ts is not None:
        df = df.sort_values(primary_ts, kind="stable").reset_index(drop=True)
    return df


def _postprocess_metrics(df: pd.DataFrame) -> pd.DataFrame:
    numeric_candidates = [
        "sum_open_interest",
        "sum_open_interest_value",
        "count_toptrader_long_short_ratio",
        "sum_toptrader_long_short_ratio",
        "count_long_short_ratio",
        "sum_taker_long_short_vol_ratio",
    ]
    for col in numeric_candidates:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "create_time" in df.columns:
        df["create_time"] = _to_utc_datetime(df["create_time"])
    if "symbol" in df.columns:
        df["symbol"] = df["symbol"].astype("string").str.upper()
    return df


def _postprocess_funding(df: pd.DataFrame) -> pd.DataFrame:
    for col in ["fundingRate", "funding_rate", "lastFundingRate", "last_funding_rate", "markPrice", "mark_price"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in ["fundingTime", "funding_time", "calc_time"]:
        if col in df.columns:
            df[col] = _to_utc_datetime(df[col])
    if "symbol" in df.columns:
        df["symbol"] = df["symbol"].astype("string").str.upper()
    return df


def _postprocess_aggtrades(df: pd.DataFrame) -> pd.DataFrame:
    for col in ["agg_trade_id", "first_trade_id", "last_trade_id"]:
        if col in df.columns and str(df[col].dtype) != "Int64":
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in ["price", "quantity"]:
        if col in df.columns and str(df[col].dtype) != "float64":
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "is_buyer_maker" in df.columns:
        df["is_buyer_maker"] = _to_boolean_series(df["is_buyer_maker"])
    if "transact_time" in df.columns:
        df["transact_time"] = _to_utc_datetime(df["transact_time"])
    return df


def _postprocess_bookticker(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if "update_id" in out.columns:
        out["update_id"] = pd.to_numeric(out["update_id"], errors="coerce").astype("Int64")
    for col in ["best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    for col in ["transaction_time", "event_time"]:
        if col in out.columns:
            out[col] = _coerce_mixed_timestamp(out[col])
    return out

def _postprocess_klines_like(df: pd.DataFrame) -> pd.DataFrame:
    float_cols = [
        "open", "high", "low", "close", "volume", "quote_asset_volume",
        "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume",
    ]
    int_cols = ["number_of_trades"]

    # Compatibilité avec certaines variantes de header Binance Vision.
    if "count" in df.columns and "number_of_trades" not in df.columns:
        df = df.rename(columns={"count": "number_of_trades"})
    if "taker_buy_volume" in df.columns and "taker_buy_base_asset_volume" not in df.columns:
        df = df.rename(columns={"taker_buy_volume": "taker_buy_base_asset_volume"})
    if "taker_buy_quote_volume" in df.columns and "taker_buy_quote_asset_volume" not in df.columns:
        df = df.rename(columns={"taker_buy_quote_volume": "taker_buy_quote_asset_volume"})

    for col in float_cols:
        if col in df.columns and str(df[col].dtype) != "float64":
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in int_cols:
        if col in df.columns and str(df[col].dtype) != "Int64":
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    if "open_time" in df.columns:
        df["open_time"] = _to_epoch_datetime_series(df["open_time"], unit="ms")
    if "close_time" in df.columns:
        df["close_time"] = _to_epoch_datetime_series(df["close_time"], unit="ms")
    return df




def _ensure_datetime64ns_utc(series: pd.Series) -> pd.Series:
    try:
        return series.astype("datetime64[ns, UTC]")
    except (TypeError, ValueError):
        return series


def _to_epoch_datetime_series(series: pd.Series, unit: str) -> pd.Series:
    numeric = pd.to_numeric(series, errors="coerce")
    return _ensure_datetime64ns_utc(pd.to_datetime(numeric, unit=unit, errors="coerce", utc=True))

def _to_boolean_series(series: pd.Series) -> pd.Series:
    mapping = {
        "true": True,
        "false": False,
        "1": True,
        "0": False,
        True: True,
        False: False,
    }
    normalized = series.astype("string").str.strip().str.lower()
    return normalized.map(mapping).astype("boolean")


def _to_utc_datetime(series: pd.Series) -> pd.Series:
    non_null = series.dropna()
    if non_null.empty:
        return _ensure_datetime64ns_utc(pd.to_datetime(series, errors="coerce", utc=True))

    numeric = pd.to_numeric(series, errors="coerce")
    numeric_non_null = numeric.dropna()
    # De nombreux exports Binance livrent les timestamps epoch en millisecondes
    # sous forme de chaînes CSV. Si on laisse pandas inférer librement, il bascule
    # sur un parsing texte très lent (dateutil) et peut faire exploser les temps
    # de traitement sur aggTrades. On privilégie donc le chemin numérique dès que
    # la majorité des valeurs non nulles est convertible.
    if not numeric_non_null.empty:
        numeric_ratio = float(len(numeric_non_null)) / float(len(non_null))
        if numeric_ratio >= 0.8:
            median_val = float(numeric_non_null.median())
            if median_val > 1e11:
                return _ensure_datetime64ns_utc(pd.to_datetime(numeric, unit="ms", errors="coerce", utc=True))
            if median_val > 1e9:
                return _ensure_datetime64ns_utc(pd.to_datetime(numeric, unit="s", errors="coerce", utc=True))
            return _ensure_datetime64ns_utc(pd.to_datetime(numeric, errors="coerce", utc=True))

    sample = non_null.iloc[0]
    if _looks_numeric(sample):
        return _ensure_datetime64ns_utc(pd.to_datetime(pd.to_numeric(series, errors="coerce"), errors="coerce", utc=True))
    return _ensure_datetime64ns_utc(pd.to_datetime(series, errors="coerce", utc=True))


def _looks_numeric(value: object) -> bool:
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False


def _infer_primary_timestamp_column(df: pd.DataFrame) -> Optional[str]:
    for col in ["create_time", "fundingTime", "funding_time", "calc_time", "transact_time", "transaction_time", "event_time", "open_time", "close_time"]:
        if col in df.columns:
            return col
    return None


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


def _validate_member_contract(csv_name: str, dataset: str, symbol: Optional[str], interval: Optional[str]) -> None:
    basename = Path(csv_name).name
    if not basename.lower().endswith('.csv'):
        raise BinanceVisionParseError(f"Membre ZIP non CSV sélectionné: {csv_name}")

    if symbol and symbol.upper() not in basename.upper():
        raise BinanceVisionParseError(
            f"Le membre CSV ne correspond pas au symbole demandé: symbol={symbol} member={basename}"
        )

    if interval and interval not in basename:
        raise BinanceVisionParseError(
            f"Le membre CSV ne correspond pas à l'intervalle demandé: interval={interval} member={basename}"
        )

    dataset_hints = {
        'metrics': ['metrics'],
        'fundingRate': ['funding'],
        'aggTrades': ['aggtrades'],
        'klines': [],
        # Binance Vision stores these UM/CM auxiliary kline datasets under
        # dedicated dataset directories, but the ZIP member itself keeps the
        # plain kline-style name: SYMBOL-INTERVAL-DATE.csv. Requiring the
        # dataset token in the member basename incorrectly rejects valid files
        # like ETHUSDT-1h-2024-01-01.csv.
        'markPriceKlines': [],
        'indexPriceKlines': [],
        'premiumIndexKlines': [],
    }
    hints = dataset_hints.get(dataset, [])
    lowered = re.sub(r'[^a-z0-9]+', '', basename.lower())
    if hints and not any(hint in lowered for hint in hints):
        raise BinanceVisionParseError(
            f"Nom de membre CSV inattendu pour {dataset}: {basename}"
        )


def _validate_klines_like_columns(df: pd.DataFrame, dataset: str) -> None:
    required = {"open_time", "open", "high", "low", "close", "close_time"}
    missing = sorted(required.difference(set(df.columns)))
    if missing:
        raise BinanceVisionParseError(
            f"Colonnes requises absentes pour {dataset}: missing={missing}, found={list(df.columns)}"
        )
    if len(df.columns) < len(KLINES_LIKE_CANONICAL_COLUMNS):
        raise BinanceVisionParseError(
            f"Largeur CSV inattendue pour {dataset}: attendu>={len(KLINES_LIKE_CANONICAL_COLUMNS)}, observé={len(df.columns)}"
        )
    if df.columns.duplicated().any():
        duplicated = pd.Index(df.columns)[pd.Index(df.columns).duplicated()].tolist()
        raise BinanceVisionParseError(f"Colonnes dupliquées détectées pour {dataset}: {duplicated}")


def _validate_fixed_width_dataset(df: pd.DataFrame, dataset: str, expected_width: int) -> None:
    actual_width = int(df.shape[1])
    if actual_width != expected_width:
        raise BinanceVisionParseError(
            f"Largeur CSV inattendue pour {dataset}: attendu={expected_width}, observé={actual_width}"
        )
    if df.columns.duplicated().any():
        raise BinanceVisionParseError(f"Colonnes dupliquées détectées pour {dataset}")


def _validate_headered_dataset(df: pd.DataFrame, dataset: str) -> None:
    df.columns = [str(col).replace("﻿", "").strip() for col in df.columns]
    if any(col == "" or col.lower().startswith("unnamed") for col in df.columns):
        raise BinanceVisionParseError(f"En-têtes CSV invalides ou vides pour {dataset}: {list(df.columns)}")
    if df.columns.duplicated().any():
        duplicated = pd.Index(df.columns)[pd.Index(df.columns).duplicated()].tolist()
        raise BinanceVisionParseError(f"Colonnes dupliquées détectées pour {dataset}: {duplicated}")

    required_columns = HEADERED_REQUIRED_COLUMNS.get(dataset, set())
    missing = sorted(required_columns.difference(set(df.columns)))
    if missing:
        raise BinanceVisionParseError(
            f"Colonnes requises absentes pour {dataset}: missing={missing}, found={list(df.columns)}"
        )
    if dataset == "fundingRate":
        _validate_fundingrate_headered_dataset(df)
