from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import pandas as pd
from pandas import DatetimeTZDtype

try:
    import polars as pl
except Exception:
    pl = None


SEVERITY_FATAL = "fatal"
SEVERITY_ERROR = "error"
SEVERITY_WARNING = "warning"
SEVERITY_INFO = "info"


class BinanceRawQAError(Exception):
    pass


@dataclass(frozen=True)
class QAIssue:
    severity: str
    code: str
    message: str
    details: dict[str, Any]


@dataclass(frozen=True)
class QAReport:
    dataset: str
    passed: bool
    row_count: int
    column_count: int
    issues: list[QAIssue]
    stats: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "passed": self.passed,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "issues": [asdict(x) for x in self.issues],
            "stats": self.stats,
        }


def run_binance_raw_qa(
    df: pd.DataFrame,
    dataset: str,
    min_rows: int = 1,
    null_threshold_critical: float = 0.05,
    null_threshold_warning: float = 0.01,
) -> QAReport:
    if df is None:
        raise BinanceRawQAError("df is None")
    if dataset not in {"aggTrades", "metrics", "fundingRate", "klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines", "bookTicker", "spotKlines", "PERPliquidationSnapshot", "PERPliquidationSnapshotBars"}:
        raise BinanceRawQAError(f"dataset non supporté: {dataset}")

    issues: list[QAIssue] = []
    issues.extend(_check_empty(df, min_rows))
    issues.extend(_check_required_columns(df, dataset))
    issues.extend(_check_optional_columns(df, dataset))
    issues.extend(_check_primary_timestamp(df, dataset))
    issues.extend(_check_duplicate_keys(df, dataset))
    issues.extend(_check_monotonic_primary_timestamp(df, dataset))
    issues.extend(_check_critical_nulls(df, dataset, null_threshold_critical, null_threshold_warning))
    issues.extend(_check_symbol_consistency(df))
    issues.extend(_check_imputation_flags(df))

    if dataset == "aggTrades":
        issues.extend(_check_aggtrades(df))
    elif dataset in {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines", "spotKlines"}:
        issues.extend(_check_klines_like(df, dataset))
    elif dataset == "metrics":
        issues.extend(_check_metrics(df))
    elif dataset == "fundingRate":
        issues.extend(_check_funding(df))
    elif dataset == "bookTicker":
        issues.extend(_check_bookticker(df))
    elif dataset == "PERPliquidationSnapshot":
        issues.extend(_check_perp_liquidation_snapshot(df))
    elif dataset == "PERPliquidationSnapshotBars":
        issues.extend(_check_perp_liquidation_snapshot_bars(df))

    stats = _build_stats(df, issues, dataset)
    passed = not any(issue.severity in {SEVERITY_FATAL, SEVERITY_ERROR} for issue in issues)
    return QAReport(dataset=dataset, passed=passed, row_count=len(df), column_count=len(df.columns), issues=issues, stats=stats)


def _issue(severity: str, code: str, message: str, **details: Any) -> QAIssue:
    return QAIssue(severity=severity, code=code, message=message, details=details)


def _check_empty(df: pd.DataFrame, min_rows: int) -> list[QAIssue]:
    if df.empty:
        return [_issue(SEVERITY_FATAL, "RAW_EMPTY_DATAFRAME", "Le DataFrame raw est vide.", row_count=0)]
    if len(df) < min_rows:
        return [_issue(SEVERITY_ERROR, "RAW_TOO_FEW_ROWS", "Le DataFrame raw contient trop peu de lignes.", row_count=int(len(df)), min_rows=int(min_rows))]
    return []


def _required_columns_for_dataset(dataset: str) -> list[str]:
    mapping = {
        "aggTrades": ["agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"],
        "metrics": ["symbol", "create_time"],
        "fundingRate": [],
        "bookTicker": [],
        "spotKlines": [],
        "klines": ["open_time", "open", "high", "low", "close", "close_time"],
        "markPriceKlines": ["open_time", "open", "high", "low", "close", "close_time"],
        "indexPriceKlines": ["open_time", "open", "high", "low", "close", "close_time"],
        "premiumIndexKlines": ["open_time", "open", "high", "low", "close", "close_time"],
        "PERPliquidationSnapshot": ["timestamp", "side", "event_price", "effective_qty", "event_notional"],
        "PERPliquidationSnapshotBars": ["timestamp", "liq_event_count_total", "liq_notional_total", "liq_snapshot_loaded", "liq_bar_has_events", "liq_quality_flag"],
    }
    return mapping[dataset]




def _optional_columns_for_dataset(dataset: str) -> list[str]:
    mapping = {
        "aggTrades": ["first_trade_id", "last_trade_id"],
        "metrics": ["sum_open_interest", "sum_open_interest_value", "count_toptrader_long_short_ratio", "sum_toptrader_long_short_ratio", "count_long_short_ratio", "sum_taker_long_short_vol_ratio"],
        "fundingRate": ["symbol", "fundingRate", "funding_rate", "markPrice", "mark_price"],
        "bookTicker": ["best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"],
        "spotKlines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "klines": ["volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"],
        "markPriceKlines": ["volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"],
        "indexPriceKlines": ["volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"],
        "premiumIndexKlines": ["volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"],
        "PERPliquidationSnapshot": ["price", "avg_price", "last_fill_qty", "filled_qty", "orig_qty", "_contract_symbol"],
        "PERPliquidationSnapshotBars": ["liq_buy_count", "liq_sell_count", "liq_zero_activity_flag", "liq_dedup_ratio", "liq_snapshot_available"],
    }
    return mapping[dataset]


def _check_optional_columns(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    optional_columns = _optional_columns_for_dataset(dataset)
    missing = [col for col in optional_columns if col not in df.columns]
    if not missing:
        return []
    return [_issue(SEVERITY_INFO, "RAW_OPTIONAL_COLUMNS_MISSING", "Colonnes optionnelles absentes dans le raw.", missing_columns=missing, optional_columns=optional_columns)]


def _check_imputation_flags(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    if "_quote_asset_volume_missing_source" in df.columns:
        missing_source_ratio = float(pd.Series(df["_quote_asset_volume_missing_source"]).fillna(False).astype(bool).mean())
        if missing_source_ratio > 0:
            issues.append(_issue(SEVERITY_INFO, "RAW_QUOTE_ASSET_VOLUME_SOURCE_MISSING", "La colonne source quote_asset_volume est absente du raw/adapted.", ratio=missing_source_ratio))
    if "_quote_asset_volume_imputed" in df.columns:
        imputed_ratio = float(pd.Series(df["_quote_asset_volume_imputed"]).fillna(False).astype(bool).mean())
        if imputed_ratio > 0:
            issues.append(_issue(SEVERITY_WARNING, "RAW_IMPUTED_COLUMNS_PRESENT", "Des colonnes imputées sont présentes dans le raw/adapted.", imputed_columns=["quote_asset_volume"], ratio=imputed_ratio))
    return issues

def _check_required_columns(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    required = _required_columns_for_dataset(dataset)
    missing = [col for col in required if col not in df.columns]
    return [_issue(SEVERITY_FATAL, "RAW_MISSING_REQUIRED_COLUMNS", "Colonnes requises absentes.", missing_columns=missing, required_columns=required)] if missing else []


def _primary_timestamp_column(dataset: str, df: pd.DataFrame) -> str | None:
    candidates = {
        "aggTrades": ["transact_time"],
        "metrics": ["create_time"],
        "fundingRate": ["fundingTime", "funding_time", "calc_time"],
        "klines": ["open_time", "timestamp"],
        "markPriceKlines": ["open_time", "timestamp"],
        "indexPriceKlines": ["open_time", "timestamp"],
        "premiumIndexKlines": ["open_time", "timestamp"],
        "bookTicker": ["transaction_time", "event_time", "timestamp"],
        "spotKlines": ["open_time", "timestamp"],
        "PERPliquidationSnapshot": ["timestamp"],
        "PERPliquidationSnapshotBars": ["timestamp"],
    }[dataset]
    for col in candidates:
        if col in df.columns:
            return col
    return None


def _check_primary_timestamp(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    col = _primary_timestamp_column(dataset, df)
    if col is None:
        return [_issue(SEVERITY_FATAL, "RAW_TIMESTAMP_COLUMN_MISSING", "Colonne de timestamp primaire absente.", dataset=dataset)]
    ts = pd.to_datetime(df[col], utc=True, errors="coerce")
    null_ratio = float(ts.isna().mean()) if len(ts) else 1.0
    issues: list[QAIssue] = []
    if null_ratio >= 1.0:
        issues.append(_issue(SEVERITY_FATAL, "RAW_TIMESTAMP_ALL_NULL", "Tous les timestamps primaires sont nuls.", column=col, null_ratio=null_ratio))
    elif null_ratio > 0:
        issues.append(_issue(SEVERITY_ERROR, "RAW_TIMESTAMP_PARTIAL_NULL", "Le timestamp primaire contient des valeurs nulles.", column=col, null_ratio=null_ratio))
    if len(ts.dropna()) > 0 and not isinstance(ts.dtype, DatetimeTZDtype):
        issues.append(_issue(SEVERITY_WARNING, "RAW_TIMESTAMP_NOT_TZ_AWARE", "Le timestamp primaire n'est pas timezone-aware.", column=col, dtype=str(ts.dtype)))
    return issues


def _check_duplicate_keys(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    # bookTicker est un flux événementiel dense : plusieurs updates peuvent partager
    # les mêmes timestamps transaction_time/event_time sans que cela représente une corruption.
    # On désactive donc la règle de clé métier unique pour ce dataset.
    if dataset == "bookTicker":
        return []

    key_candidates = {
        "aggTrades": ["agg_trade_id", "transact_time"],
        "metrics": ["symbol", "create_time"],
        "fundingRate": ["fundingTime"] if "fundingTime" in df.columns else ["funding_time"] if "funding_time" in df.columns else ["calc_time"] if "calc_time" in df.columns else [],
        "klines": ["open_time", "timestamp"],
        "markPriceKlines": ["open_time", "timestamp"],
        "indexPriceKlines": ["open_time", "timestamp"],
        "premiumIndexKlines": ["open_time", "timestamp"],
        "bookTicker": ["transaction_time", "event_time", "timestamp"],
        "spotKlines": ["open_time", "timestamp"],
        "PERPliquidationSnapshot": ["timestamp"],
        "PERPliquidationSnapshotBars": ["timestamp"],
    }[dataset]
    key_cols = [col for col in key_candidates if col in df.columns]
    if not key_cols:
        return []
    dup_count = int(df.duplicated(subset=key_cols, keep=False).sum())
    return [_issue(SEVERITY_ERROR, "RAW_DUPLICATE_KEYS", "Des doublons ont été détectés sur la clé métier.", key_columns=key_cols, duplicate_count=dup_count)] if dup_count > 0 else []


def _check_monotonic_primary_timestamp(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    col = _primary_timestamp_column(dataset, df)
    if col is None or len(df) <= 1:
        return []
    ts = pd.to_datetime(df[col], utc=True, errors="coerce").dropna()
    if len(ts) <= 1:
        return []
    return [_issue(SEVERITY_WARNING, "RAW_TIMESTAMP_NOT_SORTED", "Le timestamp primaire n'est pas trié croissant.", column=col)] if not bool(ts.is_monotonic_increasing) else []


def _critical_columns_for_dataset(dataset: str) -> list[str]:
    mapping = {
        "aggTrades": ["price", "quantity", "transact_time"],
        "metrics": ["symbol", "create_time"],
        "fundingRate": ["fundingTime", "funding_time", "calc_time", "fundingRate", "funding_rate"],
        "klines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "markPriceKlines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "bookTicker": ["transaction_time", "event_time", "best_bid_price", "best_ask_price"],
        "spotKlines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "indexPriceKlines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "premiumIndexKlines": ["open_time", "timestamp", "open", "high", "low", "close"],
        "PERPliquidationSnapshot": ["timestamp", "side", "event_price", "effective_qty", "event_notional"],
        "PERPliquidationSnapshotBars": ["timestamp", "liq_event_count_total", "liq_notional_total"],
    }
    return list(mapping[dataset])


def _check_critical_nulls(df: pd.DataFrame, dataset: str, null_threshold_critical: float, null_threshold_warning: float) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in [c for c in _critical_columns_for_dataset(dataset) if c in df.columns]:
        null_ratio = float(df[col].isna().mean())
        if null_ratio > null_threshold_critical:
            issues.append(_issue(SEVERITY_ERROR, "RAW_CRITICAL_NULL_RATIO", "Trop de valeurs nulles sur une colonne critique.", column=col, null_ratio=null_ratio, threshold=null_threshold_critical))
        elif null_ratio > null_threshold_warning:
            issues.append(_issue(SEVERITY_WARNING, "RAW_WARNING_NULL_RATIO", "Taux de nulls notable sur une colonne critique.", column=col, null_ratio=null_ratio, threshold=null_threshold_warning))
    return issues


def _check_symbol_consistency(df: pd.DataFrame) -> list[QAIssue]:
    if "symbol" not in df.columns:
        return []
    normalized = df["symbol"].dropna().astype("string").str.upper().unique().tolist()
    return [_issue(SEVERITY_WARNING, "RAW_MULTIPLE_SYMBOLS", "Plusieurs symboles ont été détectés dans le même fichier raw.", symbols=normalized)] if len(normalized) > 1 else []


def _check_aggtrades(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in ["price", "quantity"]:
        if col in df.columns:
            series = pd.to_numeric(df[col], errors="coerce")
            negative_or_zero = int((series <= 0).fillna(False).sum())
            if negative_or_zero > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_AGGTRADES_NON_POSITIVE", "Prix ou quantité non positifs dans aggTrades.", column=col, count_non_positive=negative_or_zero))
    if "first_trade_id" in df.columns and "last_trade_id" in df.columns:
        first_id = pd.to_numeric(df["first_trade_id"], errors="coerce")
        last_id = pd.to_numeric(df["last_trade_id"], errors="coerce")
        bad = int((last_id < first_id).fillna(False).sum())
        if bad > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_AGGTRADES_ID_RANGE_INVALID", "last_trade_id < first_trade_id détecté.", count_invalid=bad))
    return issues


def _check_bookticker(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in ["best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty"]:
        if col in df.columns:
            series = pd.to_numeric(df[col], errors="coerce")
            if series.isna().all():
                issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_ALL_NULL", f"Colonne {col} entièrement nulle.", column=col))

    for col in ["best_bid_price", "best_ask_price"]:
        if col in df.columns:
            series = pd.to_numeric(df[col], errors="coerce")
            non_positive = int((series <= 0).fillna(False).sum())
            if non_positive > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_NON_POSITIVE_PRICE", "Prix bid/ask non positifs détectés dans bookTicker.", column=col, count_non_positive=non_positive))

    for col in ["best_bid_qty", "best_ask_qty"]:
        if col in df.columns:
            series = pd.to_numeric(df[col], errors="coerce")
            negative = int((series < 0).fillna(False).sum())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_NEGATIVE_QTY", "Quantités négatives détectées dans bookTicker.", column=col, count_negative=negative))

    if "best_bid_price" in df.columns and "best_ask_price" in df.columns:
        bid = pd.to_numeric(df["best_bid_price"], errors="coerce")
        ask = pd.to_numeric(df["best_ask_price"], errors="coerce")
        crossed = int((ask < bid).fillna(False).sum())
        if crossed > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_CROSSED_BOOK", "best_ask_price < best_bid_price détecté dans bookTicker.", count_invalid=crossed))
    return issues

def _check_klines_like(df: pd.DataFrame, dataset: str) -> list[QAIssue]:
    issues: list[QAIssue] = []
    numeric_cols = ["open", "high", "low", "close", "volume", "quote_asset_volume", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume"]
    allow_negative_ohlc = dataset == "premiumIndexKlines"
    for col in numeric_cols:
        if col not in df.columns:
            continue
        values = pd.to_numeric(df[col], errors="coerce")
        if allow_negative_ohlc and col in {"open", "high", "low", "close"}:
            continue
        count_negative = int((values < 0).fillna(False).sum())
        if count_negative > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_KLINES_NEGATIVE_VALUE", "Valeurs négatives détectées dans les bougies.", column=col, count_negative=count_negative))
    enforce_positive_ohlc = not allow_negative_ohlc
    if enforce_positive_ohlc:
        for col in ["open", "high", "low", "close"]:
            if col in df.columns:
                non_positive = int((pd.to_numeric(df[col], errors="coerce") <= 0).fillna(False).sum())
                if non_positive > 0:
                    issues.append(_issue(SEVERITY_ERROR, "RAW_KLINES_NON_POSITIVE_OHLC", "OHLC non positifs détectés.", column=col, count_non_positive=non_positive))
    if all(col in df.columns for col in ["open", "high", "low", "close"]):
        high = pd.to_numeric(df["high"], errors="coerce")
        low = pd.to_numeric(df["low"], errors="coerce")
        open_ = pd.to_numeric(df["open"], errors="coerce")
        close = pd.to_numeric(df["close"], errors="coerce")
        bad_high = int((high < pd.concat([open_, low, close], axis=1).max(axis=1)).fillna(False).sum())
        bad_low = int((low > pd.concat([open_, high, close], axis=1).min(axis=1)).fillna(False).sum())
        if bad_high > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_KLINES_HIGH_INCONSISTENT", "high < max(open, low, close) détecté.", count_invalid=bad_high))
        if bad_low > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_KLINES_LOW_INCONSISTENT", "low > min(open, high, close) détecté.", count_invalid=bad_low))
    if all(col in df.columns for col in ["open_time", "close_time"]):
        open_time = pd.to_datetime(df["open_time"], utc=True, errors="coerce")
        close_time = pd.to_datetime(df["close_time"], utc=True, errors="coerce")
        bad_close = int((close_time < open_time).fillna(False).sum())
        if bad_close > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_KLINES_CLOSE_BEFORE_OPEN", "close_time < open_time détecté.", count_invalid=bad_close))
    return issues


def _check_metrics(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in ["sum_open_interest", "sum_open_interest_value"]:
        if col in df.columns:
            bad = int((pd.to_numeric(df[col], errors="coerce") < 0).fillna(False).sum())
            if bad > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_METRICS_NEGATIVE_VALUE", "Valeurs négatives détectées dans metrics.", column=col, count_negative=bad))
    ratio_cols = [
        "count_toptrader_long_short_ratio",
        "sum_toptrader_long_short_ratio",
        "count_long_short_ratio",
        "sum_taker_long_short_vol_ratio",
    ]
    for col in ratio_cols:
        if col in df.columns:
            bad = int((pd.to_numeric(df[col], errors="coerce") <= 0).fillna(False).sum())
            if bad > 0:
                issues.append(_issue(SEVERITY_WARNING, "RAW_METRICS_NON_POSITIVE_RATIO", "Ratios metrics non positifs détectés.", column=col, count_non_positive=bad))
    return issues


def _check_funding(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in ["fundingRate", "funding_rate"]:
        if col in df.columns:
            values = pd.to_numeric(df[col], errors="coerce")
            out_of_bounds = int((values.abs() > 0.05).fillna(False).sum())
            if out_of_bounds > 0:
                issues.append(_issue(SEVERITY_WARNING, "RAW_FUNDING_EXTREME_RATE", "Funding rate extrême détecté (> 5%).", column=col, count_out_of_bounds=out_of_bounds, threshold_abs=0.05))
    for col in ["markPrice", "mark_price"]:
        if col in df.columns:
            non_positive = int((pd.to_numeric(df[col], errors="coerce") <= 0).fillna(False).sum())
            if non_positive > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_FUNDING_NON_POSITIVE_MARK_PRICE", "mark_price non positif détecté.", column=col, count_non_positive=non_positive))
    return issues



def _check_perp_liquidation_snapshot(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    if 'side' in df.columns:
        invalid = int((~df['side'].astype('string').str.upper().isin(['BUY', 'SELL'])).fillna(False).sum())
        if invalid > 0:
            issues.append(_issue(SEVERITY_ERROR, 'RAW_PERP_LIQ_INVALID_SIDE', 'Valeurs side invalides détectées dans PERPliquidationSnapshot.', count_invalid=invalid))
    for col in ['event_price', 'effective_qty', 'event_notional']:
        if col in df.columns:
            negative = int((pd.to_numeric(df[col], errors='coerce') < 0).fillna(False).sum())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, 'RAW_PERP_LIQ_NEGATIVE_VALUE', 'Valeurs négatives détectées dans PERPliquidationSnapshot.', column=col, count_negative=negative))
    return issues


def _check_perp_liquidation_snapshot_bars(df: pd.DataFrame) -> list[QAIssue]:
    issues: list[QAIssue] = []
    for col in ['liq_event_count_total', 'liq_notional_total', 'liq_buy_count', 'liq_sell_count', 'liq_snapshot_loaded', 'liq_bar_has_events', 'liq_zero_activity_flag', 'liq_dedup_ratio']:
        if col in df.columns:
            negative = int((pd.to_numeric(df[col], errors='coerce') < 0).fillna(False).sum())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, 'RAW_PERP_LIQ_BARS_NEGATIVE', 'Valeurs négatives détectées dans PERPliquidationSnapshotBars.', column=col, count_negative=negative))
    for col in ['liq_perp_event_ratio', 'liq_perp_notional_ratio']:
        if col in df.columns:
            series = pd.to_numeric(df[col], errors='coerce')
            bad = int(((series < 0) | (series > 1)).fillna(False).sum())
            if bad > 0:
                issues.append(_issue(SEVERITY_ERROR, 'RAW_PERP_LIQ_BARS_RATIO_RANGE', 'Ratios hors bornes [0,1].', column=col, count_invalid=bad))
    if all(c in df.columns for c in ['liq_event_count_total', 'liq_buy_count', 'liq_sell_count']):
        total = pd.to_numeric(df['liq_event_count_total'], errors='coerce').fillna(0)
        parts = pd.to_numeric(df['liq_buy_count'], errors='coerce').fillna(0) + pd.to_numeric(df['liq_sell_count'], errors='coerce').fillna(0)
        bad = int((total != parts).sum())
        if bad > 0:
            issues.append(_issue(SEVERITY_ERROR, 'RAW_PERP_LIQ_BARS_COUNT_MISMATCH', 'buy_count + sell_count != event_count_total.', count_invalid=bad))
    return issues


def _build_stats(df: pd.DataFrame, issues: list[QAIssue], dataset: str) -> dict[str, Any]:
    null_ratio_by_column = {col: float(df[col].isna().mean()) for col in df.columns}
    severity_counts: dict[str, int] = {}
    code_counts: dict[str, int] = {}
    for issue in issues:
        severity_counts[issue.severity] = severity_counts.get(issue.severity, 0) + 1
        code_counts[issue.code] = code_counts.get(issue.code, 0) + 1

    missing_required_columns = [col for col in _required_columns_for_dataset(dataset) if col not in df.columns]
    missing_optional_columns = [col for col in _optional_columns_for_dataset(dataset) if col not in df.columns]
    imputation_ratios: dict[str, float] = {}
    imputed_columns: list[str] = []
    for column_name, source_flag in [("quote_asset_volume", "_quote_asset_volume_imputed")]:
        if source_flag in df.columns:
            ratio = float(pd.Series(df[source_flag]).fillna(False).astype(bool).mean())
            imputation_ratios[column_name] = ratio
            if ratio > 0:
                imputed_columns.append(column_name)

    stats: dict[str, Any] = {
        "dataset": dataset,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "null_ratio_by_column": null_ratio_by_column,
        "severity_counts": severity_counts,
        "issue_count": len(issues),
        "issue_code_counts": code_counts,
        "missing_required_columns": missing_required_columns,
        "missing_optional_columns": missing_optional_columns,
        "imputed_columns": imputed_columns,
        "imputation_ratios": imputation_ratios,
    }
    primary_ts_col = _primary_timestamp_column(dataset, df)
    if primary_ts_col and primary_ts_col in df.columns:
        ts = pd.to_datetime(df[primary_ts_col], utc=True, errors="coerce")
        stats["primary_timestamp_column"] = primary_ts_col
        stats["timestamp_min"] = ts.min().isoformat() if not ts.dropna().empty else None
        stats["timestamp_max"] = ts.max().isoformat() if not ts.dropna().empty else None
    return stats


def run_binance_raw_qa_polars(
    df,
    dataset: str,
    min_rows: int = 1,
    null_threshold_critical: float = 0.05,
    null_threshold_warning: float = 0.01,
) -> QAReport:
    if pl is None:
        raise BinanceRawQAError("Polars non disponible pour la QA bronze native.")
    if df is None:
        raise BinanceRawQAError("df is None")
    if not isinstance(df, pl.DataFrame):
        raise BinanceRawQAError("df n'est pas un DataFrame polars")
    # Sprint 44.3: bookTicker est très volumineux; éviter df.to_pandas() en QA native.
    if dataset == "bookTicker":
        return _run_bookticker_raw_qa_polars(df, min_rows=min_rows, null_threshold_critical=null_threshold_critical, null_threshold_warning=null_threshold_warning)
    # Les autres datasets restent alignés avec la QA pandas existante pour éviter les divergences métier.
    return run_binance_raw_qa(
        df.to_pandas(),
        dataset=dataset,
        min_rows=min_rows,
        null_threshold_critical=null_threshold_critical,
        null_threshold_warning=null_threshold_warning,
    )


def _run_bookticker_raw_qa_polars(
    df,
    *,
    min_rows: int,
    null_threshold_critical: float,
    null_threshold_warning: float,
) -> QAReport:
    issues: list[QAIssue] = []
    row_count = int(df.height)
    column_count = int(df.width)
    if row_count == 0:
        issues.append(_issue(SEVERITY_FATAL, "RAW_EMPTY_DATAFRAME", "Le DataFrame raw est vide.", row_count=0))
    elif row_count < min_rows:
        issues.append(_issue(SEVERITY_ERROR, "RAW_TOO_FEW_ROWS", "Le DataFrame raw contient trop peu de lignes.", row_count=row_count, min_rows=int(min_rows)))

    optional_columns = _optional_columns_for_dataset("bookTicker")
    missing_optional = [col for col in optional_columns if col not in df.columns]
    if missing_optional:
        issues.append(_issue(SEVERITY_INFO, "RAW_OPTIONAL_COLUMNS_MISSING", "Colonnes optionnelles absentes dans le raw.", missing_columns=missing_optional, optional_columns=optional_columns))

    ts_col = next((col for col in ["transaction_time", "event_time", "timestamp"] if col in df.columns), None)
    if ts_col is None:
        issues.append(_issue(SEVERITY_FATAL, "RAW_TIMESTAMP_COLUMN_MISSING", "Colonne de timestamp primaire absente.", dataset="bookTicker"))
    elif row_count:
        ts_nulls = int(df.select(pl.col(ts_col).is_null().sum()).item())
        ts_null_ratio = float(ts_nulls / max(row_count, 1))
        if ts_null_ratio >= 1.0:
            issues.append(_issue(SEVERITY_FATAL, "RAW_TIMESTAMP_ALL_NULL", "Tous les timestamps primaires sont nuls.", column=ts_col, null_ratio=ts_null_ratio))
        elif ts_null_ratio > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_TIMESTAMP_PARTIAL_NULL", "Le timestamp primaire contient des valeurs nulles.", column=ts_col, null_ratio=ts_null_ratio))
        if row_count > 1:
            unsorted = int(df.select((pl.col(ts_col).diff().dt.total_microseconds() < 0).fill_null(False).sum()).item())
            if unsorted > 0:
                issues.append(_issue(SEVERITY_WARNING, "RAW_TIMESTAMP_NOT_SORTED", "Le timestamp primaire n'est pas trié croissant.", column=ts_col))

    critical = _critical_columns_for_dataset("bookTicker")
    for col in critical:
        if col not in df.columns:
            continue
        ratio = float(df.select(pl.col(col).is_null().mean()).item()) if row_count else 1.0
        if ratio > null_threshold_critical:
            issues.append(_issue(SEVERITY_ERROR, "RAW_CRITICAL_HIGH_NULL_RATIO", "Taux de nulls élevé sur une colonne critique.", column=col, null_ratio=ratio, threshold=null_threshold_critical))
        elif ratio > null_threshold_warning:
            issues.append(_issue(SEVERITY_WARNING, "RAW_CRITICAL_NULL_RATIO_WARNING", "Taux de nulls non nul sur une colonne critique.", column=col, null_ratio=ratio, threshold=null_threshold_warning))

    for col in ["best_bid_price", "best_ask_price"]:
        if col in df.columns:
            non_positive = int(df.select(((pl.col(col).cast(pl.Float64, strict=False) <= 0).fill_null(False)).sum()).item())
            if non_positive > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_NON_POSITIVE_PRICE", "Prix bid/ask non positifs détectés dans bookTicker.", column=col, count_non_positive=non_positive))
    for col in ["best_bid_qty", "best_ask_qty"]:
        if col in df.columns:
            negative = int(df.select(((pl.col(col).cast(pl.Float64, strict=False) < 0).fill_null(False)).sum()).item())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_NEGATIVE_QTY", "Quantités négatives détectées dans bookTicker.", column=col, count_negative=negative))
    if {"best_bid_price", "best_ask_price"}.issubset(set(df.columns)):
        crossed = int(df.select(((pl.col("best_ask_price").cast(pl.Float64, strict=False) < pl.col("best_bid_price").cast(pl.Float64, strict=False)).fill_null(False)).sum()).item())
        if crossed > 0:
            issues.append(_issue(SEVERITY_ERROR, "RAW_BOOKTICKER_CROSSED_BOOK", "best_ask_price < best_bid_price détecté dans bookTicker.", count_invalid=crossed))

    severity_counts: dict[str, int] = {}
    code_counts: dict[str, int] = {}
    for issue in issues:
        severity_counts[issue.severity] = severity_counts.get(issue.severity, 0) + 1
        code_counts[issue.code] = code_counts.get(issue.code, 0) + 1
    null_ratio_by_column = {col: (float(df.select(pl.col(col).is_null().mean()).item()) if row_count else 1.0) for col in df.columns}
    stats: dict[str, Any] = {
        "dataset": "bookTicker",
        "row_count": row_count,
        "column_count": column_count,
        "null_ratio_by_column": null_ratio_by_column,
        "severity_counts": severity_counts,
        "issue_count": len(issues),
        "issue_code_counts": code_counts,
        "missing_required_columns": [],
        "missing_optional_columns": missing_optional,
        "imputed_columns": [],
        "imputation_ratios": {},
    }
    if ts_col and ts_col in df.columns and row_count:
        non_null_ts = df.select(pl.col(ts_col).drop_nulls())
        stats["primary_timestamp_column"] = ts_col
        if non_null_ts.height:
            stats["timestamp_min"] = str(df.select(pl.col(ts_col).min()).item())
            stats["timestamp_max"] = str(df.select(pl.col(ts_col).max()).item())
        else:
            stats["timestamp_min"] = None
            stats["timestamp_max"] = None

    passed = not any(issue.severity in {SEVERITY_FATAL, SEVERITY_ERROR} for issue in issues)
    return QAReport(dataset="bookTicker", passed=passed, row_count=row_count, column_count=column_count, issues=issues, stats=stats)
