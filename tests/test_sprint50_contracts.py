from __future__ import annotations

import datetime as dt
import json

import pytest

from meta_data_factory.pipeline_full import (
    _build_silver_reuse_fingerprint,
    _month_tokens_between,
    _try_reuse_silver_month,
)
from meta_data_factory.sources.binance.fetcher import build_items, date_range_daily, date_range_monthly

pytestmark = pytest.mark.unit


def test_sprint50_end_semantics_is_half_open_for_daily_and_monthly_tokens() -> None:
    start = dt.date(2024, 1, 1)
    end = dt.date(2024, 1, 3)
    assert list(date_range_daily(start, end)) == ["2024-01-01", "2024-01-02"]
    assert [i.date_token for i in build_items("klines", "BTCUSDT", start, end, "daily", "1h")] == [
        "2024-01-01",
        "2024-01-02",
    ]


def test_sprint50_end_semantics_months_intersect_half_open_period() -> None:
    assert list(date_range_monthly(dt.date(2024, 1, 15), dt.date(2024, 3, 1))) == ["2024-01", "2024-02"]
    assert _month_tokens_between(dt.date(2024, 1, 15), dt.date(2024, 3, 1)) == ["2024-01", "2024-02"]
    assert _month_tokens_between(dt.date(2024, 1, 1), dt.date(2024, 1, 1)) == []


def test_sprint50_reuse_fingerprint_changes_when_datasets_or_config_change() -> None:
    base = dict(
        symbol="BTCUSDT",
        interval="1h",
        datasets=["klines", "metrics"],
        dataset_specs=[
            {"dataset": "klines", "interval": "1h", "granularity": "daily"},
            {"dataset": "metrics", "interval": None, "granularity": "daily"},
        ],
        silver_cfg={"metrics_tolerance": "6h", "funding_tolerance": "12h", "strict_feature_availability": True},
        exec_cfg={"parser_engine": "polars", "bookticker_fast": False},
        macro_series=[],
        macro_dataset="auto",
    )
    fp1 = _build_silver_reuse_fingerprint(**base)
    fp2 = _build_silver_reuse_fingerprint(**{**base, "datasets": ["klines"]})
    fp3 = _build_silver_reuse_fingerprint(**{**base, "silver_cfg": {**base["silver_cfg"], "metrics_tolerance": "1h"}})
    assert fp1["hash"] != fp2["hash"]
    assert fp1["hash"] != fp3["hash"]
    assert fp1["payload"]["code"]["hash"]


class _FakeSilverEngine:
    def __init__(self, output_path):
        self._path = output_path

    def _output_path(self, symbol, interval, date_token):
        return self._path


def test_sprint50_reuse_silver_requires_matching_fingerprint(tmp_path) -> None:
    output = tmp_path / "silver_merged_BTCUSDT_1h_2024-01.parquet"
    manifest = output.with_suffix(".manifest.json")
    output.write_bytes(b"not-a-real-parquet-but-exists")
    expected = {"version": "silver-reuse-v1", "hash": "abc", "payload": {"x": 1}}
    manifest.write_text(json.dumps({
        "storage_layer": "silver",
        "symbol": "BTCUSDT",
        "interval": "1h",
        "date_token": "2024-01",
        "write_state": "complete",
        "row_count": 24,
        "column_count": 5,
        "reuse_fingerprint": expected,
    }), encoding="utf-8")

    reused = _try_reuse_silver_month(_FakeSilverEngine(output), "BTCUSDT", "1h", "2024-01", expected)
    assert reused is not None
    assert reused["reused"] is True

    refused = _try_reuse_silver_month(_FakeSilverEngine(output), "BTCUSDT", "1h", "2024-01", {"hash": "different"})
    assert refused is None
