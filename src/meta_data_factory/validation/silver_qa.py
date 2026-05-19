from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import pandas as pd


SEVERITY_ERROR = "error"
SEVERITY_WARNING = "warning"
SEVERITY_INFO = "info"


@dataclass(frozen=True)
class SilverQAIssue:
    severity: str
    code: str
    message: str
    details: dict[str, Any]


@dataclass(frozen=True)
class SilverQAReport:
    passed: bool
    row_count: int
    column_count: int
    issues: list[SilverQAIssue]
    stats: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "issues": [asdict(x) for x in self.issues],
            "stats": self.stats,
        }


def run_silver_qa(
    df: pd.DataFrame,
    min_rows: int = 10,
    base_null_threshold_error: float = 0.01,
    derived_null_threshold_warning: float = 0.25,
    metrics_coverage_warning: float = 0.50,
    funding_coverage_warning: float = 0.20,
    aggtrades_coverage_warning: float = 0.20,
    metrics_max_age_warning_seconds: float = 6 * 3600,
    funding_max_age_warning_seconds: float = 12 * 3600,
) -> SilverQAReport:
    issues: list[SilverQAIssue] = []
    issues.extend(_check_empty(df, min_rows))
    issues.extend(_check_required_columns(df))
    issues.extend(_check_timestamp(df))
    issues.extend(_check_monotonicity(df))
    issues.extend(_check_duplicates(df))
    issues.extend(_check_base_ohlc(df))
    issues.extend(_check_base_nulls(df, base_null_threshold_error))
    issues.extend(_check_optional_source_coverage(df, metrics_coverage_warning, funding_coverage_warning, aggtrades_coverage_warning))
    issues.extend(_check_optional_nulls(df, derived_null_threshold_warning))
    issues.extend(_check_price_relationships(df))
    issues.extend(_check_aggtrades_block(df))
    issues.extend(_check_temporal_completeness(df))
    issues.extend(_check_causal_joins(df))
    issues.extend(_check_staleness(df, "metrics", metrics_max_age_warning_seconds))
    issues.extend(_check_staleness(df, "funding", funding_max_age_warning_seconds))

    stats = _build_stats(df, issues)
    passed = not any(issue.severity == SEVERITY_ERROR for issue in issues)
    return SilverQAReport(passed=passed, row_count=len(df), column_count=len(df.columns), issues=issues, stats=stats)


def _issue(severity: str, code: str, message: str, **details: Any) -> SilverQAIssue:
    return SilverQAIssue(severity=severity, code=code, message=message, details=details)


def _check_empty(df: pd.DataFrame, min_rows: int) -> list[SilverQAIssue]:
    if df.empty:
        return [_issue(SEVERITY_ERROR, "SILVER_EMPTY_DATAFRAME", "Le DataFrame silver est vide.", row_count=0)]
    if len(df) < min_rows:
        return [_issue(SEVERITY_ERROR, "SILVER_TOO_FEW_ROWS", "Le DataFrame silver contient trop peu de lignes.", row_count=int(len(df)), min_rows=int(min_rows))]
    return []


def _check_required_columns(df: pd.DataFrame) -> list[SilverQAIssue]:
    required = ["timestamp", "symbol", "open", "high", "low", "close"]
    missing = [c for c in required if c not in df.columns]
    return [_issue(SEVERITY_ERROR, "SILVER_MISSING_REQUIRED_COLUMNS", "Colonnes requises absentes dans le silver.", missing_columns=missing, required_columns=required)] if missing else []


def _check_timestamp(df: pd.DataFrame) -> list[SilverQAIssue]:
    if "timestamp" not in df.columns:
        return []
    ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    null_ratio = float(ts.isna().mean()) if len(ts) else 1.0
    issues: list[SilverQAIssue] = []
    if null_ratio >= 1.0:
        issues.append(_issue(SEVERITY_ERROR, "SILVER_TIMESTAMP_ALL_NULL", "Tous les timestamps du silver sont nuls.", null_ratio=null_ratio))
        return issues
    if null_ratio > 0:
        issues.append(_issue(SEVERITY_ERROR, "SILVER_TIMESTAMP_PARTIAL_NULL", "Le silver contient des timestamps nuls.", null_ratio=null_ratio))
    return issues


def _check_monotonicity(df: pd.DataFrame) -> list[SilverQAIssue]:
    if "timestamp" not in df.columns or len(df) <= 1:
        return []
    ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce").dropna()
    if len(ts) <= 1:
        return []
    return [_issue(SEVERITY_ERROR, "SILVER_TIMESTAMP_NOT_SORTED", "Le timestamp du silver n'est pas trié croissant.")] if not bool(ts.is_monotonic_increasing) else []


def _check_duplicates(df: pd.DataFrame) -> list[SilverQAIssue]:
    key_cols = [c for c in ["timestamp", "symbol", "interval"] if c in df.columns]
    if not key_cols:
        return []
    dup_count = int(df.duplicated(subset=key_cols, keep=False).sum())
    return [_issue(SEVERITY_ERROR, "SILVER_DUPLICATE_ROWS", "Des doublons ont été détectés dans le silver.", duplicate_count=dup_count, key_columns=key_cols)] if dup_count > 0 else []


def _check_base_ohlc(df: pd.DataFrame) -> list[SilverQAIssue]:
    needed = ["open", "high", "low", "close"]
    if any(c not in df.columns for c in needed):
        return []
    issues: list[SilverQAIssue] = []
    numeric = {col: pd.to_numeric(df[col], errors="coerce") for col in needed}
    for col, series in numeric.items():
        non_positive = int((series <= 0).fillna(False).sum())
        if non_positive > 0:
            issues.append(_issue(SEVERITY_ERROR, "SILVER_NON_POSITIVE_OHLC", "Valeurs OHLC non positives détectées.", column=col, count_non_positive=non_positive))
    bad_high = int((numeric["high"] < pd.concat([numeric["open"], numeric["low"], numeric["close"]], axis=1).max(axis=1)).fillna(False).sum())
    bad_low = int((numeric["low"] > pd.concat([numeric["open"], numeric["high"], numeric["close"]], axis=1).min(axis=1)).fillna(False).sum())
    if bad_high > 0:
        issues.append(_issue(SEVERITY_ERROR, "SILVER_OHLC_HIGH_INCONSISTENT", "high < max(open, low, close) détecté.", count_invalid=bad_high))
    if bad_low > 0:
        issues.append(_issue(SEVERITY_ERROR, "SILVER_OHLC_LOW_INCONSISTENT", "low > min(open, high, close) détecté.", count_invalid=bad_low))
    return issues


def _check_base_nulls(df: pd.DataFrame, threshold_error: float) -> list[SilverQAIssue]:
    issues: list[SilverQAIssue] = []
    for col in ["timestamp", "symbol", "open", "high", "low", "close"]:
        if col not in df.columns:
            continue
        null_ratio = float(df[col].isna().mean())
        if null_ratio > threshold_error:
            issues.append(_issue(SEVERITY_ERROR, "SILVER_CRITICAL_BASE_NULL_RATIO", "Trop de nulls sur une colonne de base.", column=col, null_ratio=null_ratio, threshold=threshold_error))
    return issues


def _check_optional_source_coverage(df: pd.DataFrame, metrics_coverage_warning: float, funding_coverage_warning: float, aggtrades_coverage_warning: float) -> list[SilverQAIssue]:
    issues: list[SilverQAIssue] = []
    issues.extend(_coverage_block_check(df, ["open_interest", "open_interest_value", "toptrader_account_long_short_ratio", "toptrader_position_long_short_ratio", "global_account_long_short_ratio", "taker_long_short_vol_ratio"], metrics_coverage_warning, "SILVER_METRICS_LOW_COVERAGE", "Couverture faible pour le bloc metrics."))
    funding_cols = ["funding_rate"]
    if _should_expect_funding_mark_price(df):
        funding_cols.append("mark_price")
    issues.extend(_coverage_block_check(df, funding_cols, funding_coverage_warning, "SILVER_FUNDING_LOW_COVERAGE", "Couverture faible pour le bloc funding."))
    issues.extend(_coverage_block_check(df, ["agg_trade_count", "agg_volume", "agg_notional", "agg_buy_trade_count", "agg_sell_trade_count", "agg_buy_volume", "agg_sell_volume", "agg_buy_notional", "agg_sell_notional", "agg_vwap", "agg_buy_vwap", "agg_sell_vwap", "agg_trade_imbalance_count", "agg_volume_imbalance", "agg_notional_imbalance"], aggtrades_coverage_warning, "SILVER_AGGTRADES_LOW_COVERAGE", "Couverture faible pour le bloc aggTrades agrégé."))
    return issues


def _coverage_block_check(df: pd.DataFrame, cols: list[str], min_coverage: float, code: str, message: str) -> list[SilverQAIssue]:
    existing = [c for c in cols if c in df.columns]
    if not existing:
        return []
    coverage = {col: 1.0 - float(df[col].isna().mean()) for col in existing}
    avg_coverage = sum(coverage.values()) / len(coverage) if coverage else 0.0
    return [_issue(SEVERITY_WARNING, code, message, average_coverage=avg_coverage, min_expected_coverage=min_coverage, column_coverage=coverage)] if avg_coverage < min_coverage else []


def _check_optional_nulls(df: pd.DataFrame, threshold_warning: float) -> list[SilverQAIssue]:
    issues: list[SilverQAIssue] = []
    optional_cols = [
        "volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume",
        "open_interest", "open_interest_value", "funding_rate",
        "mark_open", "mark_high", "mark_low", "mark_close",
        "index_open", "index_high", "index_low", "index_close",
        "premium_open", "premium_high", "premium_low", "premium_close",
        "agg_trade_count", "agg_volume", "agg_notional", "agg_buy_trade_count", "agg_sell_trade_count",
        "agg_buy_volume", "agg_sell_volume", "agg_buy_notional", "agg_sell_notional",
        "agg_vwap", "agg_buy_vwap", "agg_sell_vwap", "agg_trade_imbalance_count", "agg_volume_imbalance", "agg_notional_imbalance",
    ]
    if _should_expect_funding_mark_price(df):
        optional_cols.append("mark_price")
    for col in optional_cols:
        if col not in df.columns:
            continue
        null_ratio = float(df[col].isna().mean())
        if null_ratio > threshold_warning:
            issues.append(_issue(SEVERITY_WARNING, "SILVER_OPTIONAL_HIGH_NULL_RATIO", "Taux élevé de nulls sur une colonne optionnelle.", column=col, null_ratio=null_ratio, threshold=threshold_warning))
    return issues



def _should_expect_funding_mark_price(df: pd.DataFrame) -> bool:
    if "mark_price" not in df.columns:
        return False
    # Binance Vision fundingRate monthly/daily exports often omit mark_price entirely.
    # When markPriceKlines is present and populated, a fully-null funding mark_price is expected
    # and should not trigger standalone coverage/null warnings.
    has_mark_klines = any(col in df.columns for col in ["mark_open", "mark_high", "mark_low", "mark_close"])
    if not has_mark_klines:
        return True
    return not bool(df["mark_price"].isna().all())

def _check_price_relationships(df: pd.DataFrame) -> list[SilverQAIssue]:
    issues: list[SilverQAIssue] = []
    for prefix, cols in [("mark", ["mark_open", "mark_high", "mark_low", "mark_close"]), ("index", ["index_open", "index_high", "index_low", "index_close"]), ("premium", ["premium_open", "premium_high", "premium_low", "premium_close"])]:
        if any(c not in df.columns for c in cols):
            continue
        o, h, l, c = [pd.to_numeric(df[col], errors="coerce") for col in cols]
        bad_high = int((h < pd.concat([o, l, c], axis=1).max(axis=1)).fillna(False).sum())
        bad_low = int((l > pd.concat([o, h, c], axis=1).min(axis=1)).fillna(False).sum())
        if bad_high > 0:
            issues.append(_issue(SEVERITY_ERROR, f"SILVER_{prefix.upper()}_HIGH_INCONSISTENT", f"Incohérence détectée sur {prefix}: high trop faible.", count_invalid=bad_high))
        if bad_low > 0:
            issues.append(_issue(SEVERITY_ERROR, f"SILVER_{prefix.upper()}_LOW_INCONSISTENT", f"Incohérence détectée sur {prefix}: low trop élevé.", count_invalid=bad_low))
    for col in ["open_interest", "open_interest_value"]:
        if col in df.columns:
            negative = int((pd.to_numeric(df[col], errors="coerce") < 0).fillna(False).sum())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, "SILVER_NEGATIVE_OPEN_INTEREST", "Valeurs négatives détectées sur les colonnes open interest.", column=col, count_negative=negative))
    return issues


def _check_aggtrades_block(df: pd.DataFrame) -> list[SilverQAIssue]:
    issues: list[SilverQAIssue] = []
    core_cols = ["agg_trade_count", "agg_volume", "agg_notional", "agg_buy_trade_count", "agg_sell_trade_count", "agg_buy_volume", "agg_sell_volume", "agg_buy_notional", "agg_sell_notional"]
    if not any(c in df.columns for c in core_cols):
        return issues
    for col in core_cols:
        if col in df.columns:
            negative = int((pd.to_numeric(df[col], errors="coerce") < 0).fillna(False).sum())
            if negative > 0:
                issues.append(_issue(SEVERITY_ERROR, "SILVER_AGGTRADES_NEGATIVE", "Valeurs négatives détectées dans le bloc aggTrades.", column=col, count_negative=negative))
    for total_col, buy_col, sell_col in [("agg_trade_count", "agg_buy_trade_count", "agg_sell_trade_count"), ("agg_volume", "agg_buy_volume", "agg_sell_volume"), ("agg_notional", "agg_buy_notional", "agg_sell_notional")]:
        if all(c in df.columns for c in [total_col, buy_col, sell_col]):
            total = pd.to_numeric(df[total_col], errors="coerce")
            buy = pd.to_numeric(df[buy_col], errors="coerce")
            sell = pd.to_numeric(df[sell_col], errors="coerce")
            if total_col == "agg_trade_count":
                bad_mask = ((buy + sell) != total).fillna(False)
            else:
                # Tolérance relative pour absorber les très petits écarts d'arrondi flottant
                recomposed = buy + sell
                diff = (recomposed - total).abs()
                scale = total.abs().fillna(0.0).clip(lower=1.0)
                bad_mask = (diff > (1e-9 * scale + 1e-8)).fillna(False)
            bad = int(bad_mask.sum())
            if bad > 0:
                issues.append(_issue(SEVERITY_ERROR, "SILVER_AGGTRADES_ADDITIVITY", "Incohérence additive détectée dans le bloc aggTrades.", total_column=total_col, buy_column=buy_col, sell_column=sell_col, count_invalid=bad))
    for col in ["agg_trade_imbalance_count", "agg_volume_imbalance", "agg_notional_imbalance"]:
        if col in df.columns:
            out_of_bounds = int((pd.to_numeric(df[col], errors="coerce").abs() > 1.000001).fillna(False).sum())
            if out_of_bounds > 0:
                issues.append(_issue(SEVERITY_ERROR, "SILVER_AGGTRADES_IMBALANCE_OOB", "Valeurs hors bornes [-1, 1] détectées dans le bloc aggTrades.", column=col, count_out_of_bounds=out_of_bounds))
    return issues


def _check_temporal_completeness(df: pd.DataFrame) -> list[SilverQAIssue]:
    if "timestamp" not in df.columns or len(df) <= 1:
        return []
    ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce").dropna().sort_values(kind="stable")
    if len(ts) <= 1:
        return []
    interval = _resolve_interval(df, ts)
    if interval is None or interval <= pd.Timedelta(0):
        return []
    deltas = ts.diff().dropna()
    if deltas.empty:
        return []

    gap_mask = deltas > interval
    gap_count = int(gap_mask.sum())
    if gap_count <= 0:
        return []
    missing_bars = int(((deltas[gap_mask] / interval) - 1).round().clip(lower=0).sum())
    largest_gap_seconds = float(deltas.max().total_seconds())
    return [_issue(SEVERITY_ERROR, "SILVER_TEMPORAL_GAPS", "Des trous temporels ont été détectés dans la grille silver.", interval_seconds=float(interval.total_seconds()), gap_count=gap_count, missing_bar_count_estimated=missing_bars, largest_gap_seconds=largest_gap_seconds)]


def _check_causal_joins(df: pd.DataFrame) -> list[SilverQAIssue]:
    if "timestamp" not in df.columns:
        return []
    issues: list[SilverQAIssue] = []
    base_ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    for source_name in ["metrics", "funding"]:
        source_col = f"_{source_name}_source_timestamp"
        published_col = f"_{source_name}_published_at"
        if source_col in df.columns:
            source_ts = pd.to_datetime(df[source_col], utc=True, errors="coerce")
            future_join_count = int((source_ts > base_ts).fillna(False).sum())
            if future_join_count > 0:
                issues.append(_issue(SEVERITY_ERROR, f"SILVER_{source_name.upper()}_FUTURE_JOIN", "Une source lente a été jointe avec un timestamp futur, ce qui viole la causalité.", source_column=source_col, count_future_join=future_join_count))
        if published_col in df.columns:
            published_ts = pd.to_datetime(df[published_col], utc=True, errors="coerce")
            unpublished_count = int((published_ts > base_ts).fillna(False).sum())
            if unpublished_count > 0:
                issues.append(_issue(SEVERITY_ERROR, f"SILVER_{source_name.upper()}_UNPUBLISHED_JOIN", "Une source a été utilisée avant sa date de publication PIT.", published_column=published_col, count_unpublished_join=unpublished_count))
    if "_pit_as_of" in df.columns:
        pit_as_of = pd.to_datetime(df["_pit_as_of"], utc=True, errors="coerce")
        late_cols = [c for c in ["_metrics_published_at", "_funding_published_at"] if c in df.columns]
        for col in late_cols:
            published = pd.to_datetime(df[col], utc=True, errors="coerce")
            after_pit = int((published > pit_as_of).fillna(False).sum())
            if after_pit > 0:
                issues.append(_issue(SEVERITY_ERROR, "SILVER_PIT_ASOF_VIOLATION", "Une observation jointe dépasse le cutoff PIT demandé.", published_column=col, count_after_pit_asof=after_pit))
    return issues


def _check_staleness(df: pd.DataFrame, prefix: str, max_age_warning_seconds: float) -> list[SilverQAIssue]:
    age_col = f"_{prefix}_age_seconds"
    if age_col not in df.columns:
        return []
    age = pd.to_numeric(df[age_col], errors="coerce")
    valid = age.dropna()
    if valid.empty:
        return []
    p95 = float(valid.quantile(0.95))
    max_val = float(valid.max())
    if p95 > max_age_warning_seconds:
        return [_issue(SEVERITY_WARNING, f"SILVER_{prefix.upper()}_STALE", "Âge élevé détecté sur une source lente jointe.", age_column=age_col, p95_seconds=p95, max_seconds=max_val, threshold_seconds=max_age_warning_seconds)]
    return []


def _build_stats(df: pd.DataFrame, issues: list[SilverQAIssue]) -> dict[str, Any]:
    severity_counts: dict[str, int] = {}
    issue_code_counts: dict[str, int] = {}
    for issue in issues:
        severity_counts[issue.severity] = severity_counts.get(issue.severity, 0) + 1
        issue_code_counts[issue.code] = issue_code_counts.get(issue.code, 0) + 1
    stats: dict[str, Any] = {
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "severity_counts": severity_counts,
        "issue_count": len(issues),
        "issue_code_counts": issue_code_counts,
        "null_ratio_by_column": {col: float(df[col].isna().mean()) for col in df.columns},
    }
    if "timestamp" in df.columns:
        ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        if not ts.dropna().empty:
            stats["timestamp_min"] = ts.min().isoformat()
            stats["timestamp_max"] = ts.max().isoformat()
    for prefix in ["metrics", "funding"]:
        age_col = f"_{prefix}_age_seconds"
        if age_col in df.columns:
            age = pd.to_numeric(df[age_col], errors="coerce").dropna()
            if not age.empty:
                stats[f"{prefix}_age_seconds"] = {
                    "min": float(age.min()),
                    "p50": float(age.quantile(0.50)),
                    "p95": float(age.quantile(0.95)),
                    "max": float(age.max()),
                }
    return stats


def _resolve_interval(df: pd.DataFrame, ts: pd.Series) -> pd.Timedelta | None:
    if "interval" in df.columns:
        interval_values = df["interval"].dropna().astype(str).str.strip()
        if not interval_values.empty:
            parsed = _parse_interval_to_timedelta(interval_values.mode(dropna=True).iloc[0])
            if parsed is not None:
                return parsed
    deltas = ts.diff().dropna()
    positive = deltas[deltas > pd.Timedelta(0)]
    if positive.empty:
        return None
    return positive.mode().iloc[0]


def _parse_interval_to_timedelta(interval: str) -> pd.Timedelta | None:
    interval = interval.strip().lower()
    mapping = {
        "1m": pd.Timedelta(minutes=1),
        "3m": pd.Timedelta(minutes=3),
        "5m": pd.Timedelta(minutes=5),
        "15m": pd.Timedelta(minutes=15),
        "30m": pd.Timedelta(minutes=30),
        "1h": pd.Timedelta(hours=1),
        "2h": pd.Timedelta(hours=2),
        "4h": pd.Timedelta(hours=4),
        "6h": pd.Timedelta(hours=6),
        "8h": pd.Timedelta(hours=8),
        "12h": pd.Timedelta(hours=12),
        "1d": pd.Timedelta(days=1),
        "1w": pd.Timedelta(days=7),
    }
    return mapping.get(interval)
