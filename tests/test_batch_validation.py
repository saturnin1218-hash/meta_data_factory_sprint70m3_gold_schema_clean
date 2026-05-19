from __future__ import annotations

import json
from pathlib import Path

import pytest

from meta_data_factory.cli import _load_batch_items
from meta_data_factory.sources.binance.pipeline import BinancePipelineError, normalize_and_validate_batch_item, process_many_raw_zips_to_bronze


def test_cli_batch_validation_rejects_interval_for_metrics(tmp_path: Path) -> None:
    items_path = tmp_path / "items.json"
    items_path.write_text(json.dumps([
        {
            "zip_path": "metrics.zip",
            "dataset": "metrics",
            "symbol": "btcusdt",
            "date_token": "2026-01-01",
            "interval": "1h",
        }
    ]), encoding="utf-8")

    with pytest.raises(ValueError, match="ne doit pas recevoir"):
        _load_batch_items(items_path)


def test_normalize_and_validate_batch_item_requires_interval_for_klines() -> None:
    with pytest.raises(BinancePipelineError, match="exige un interval"):
        normalize_and_validate_batch_item({
            "zip_path": "klines.zip",
            "dataset": "klines",
            "symbol": "ethusdt",
            "date_token": "2026-01",
        })


def test_batch_execution_continues_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_process_raw_zip_to_bronze(**kwargs):
        class Result:
            dataset = kwargs["dataset"]
            symbol = kwargs["symbol"].upper()
            interval = kwargs.get("interval")
            date_token = kwargs["date_token"]
            zip_path = kwargs["zip_path"]
            bronze_output_path = "ok.parquet"
            qa_passed = True

            def to_dict(self):
                return {
                    "dataset": self.dataset,
                    "symbol": self.symbol,
                    "interval": self.interval,
                    "date_token": self.date_token,
                    "zip_path": self.zip_path,
                    "bronze_output_path": self.bronze_output_path,
                    "qa_passed": self.qa_passed,
                }

        return Result()

    monkeypatch.setattr("meta_data_factory.sources.binance.pipeline.process_raw_zip_to_bronze", fake_process_raw_zip_to_bronze)

    execution = process_many_raw_zips_to_bronze([
        {
            "zip_path": "bad.txt",
            "dataset": "metrics",
            "symbol": "BTCUSDT",
            "date_token": "2026-01-01",
        },
        {
            "zip_path": "good.zip",
            "dataset": "metrics",
            "symbol": "BTCUSDT",
            "date_token": "2026-01-01",
        },
    ])

    assert execution.status == "partial"
    assert execution.failed_count == 1
    assert execution.success_count == 1
    assert execution.items[0].status == "failed"
    assert execution.items[0].error is not None
    assert execution.items[1].status == "success"
