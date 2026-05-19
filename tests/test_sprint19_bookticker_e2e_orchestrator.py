from argparse import Namespace
from pathlib import Path

import meta_data_factory.cli as cli
from meta_data_factory.pipeline_full import _bronze_parser_engine_for_dataset, run_full_pipeline


def test_auto_raw_to_bronze_forwards_parser_engine_and_workers(monkeypatch, tmp_path: Path) -> None:
    captured = {}

    def fake_build_batch_items_from_raw_root(*, raw_root, dataset=None, symbol=None, interval=None):
        return []

    class DummyExecution:
        status = "ok"
        item_count = 0
        success_count = 0
        failed_count = 0
        qa_failed_count = 0
        written_count = 0
        items = []

    def fake_process_many_raw_zips_to_bronze(**kwargs):
        captured.update(kwargs)
        return DummyExecution()

    monkeypatch.setattr(cli, "build_batch_items_from_raw_root", fake_build_batch_items_from_raw_root)
    monkeypatch.setattr(cli, "process_many_raw_zips_to_bronze", fake_process_many_raw_zips_to_bronze)

    ns = Namespace(
        raw_root=str(tmp_path / "raw"),
        bronze_root=str(tmp_path / "bronze"),
        dataset="bookTicker",
        symbol="ETHUSDT",
        interval=None,
        overwrite=False,
        fail_on_qa_error=True,
        min_rows=1,
        null_threshold_critical=0.05,
        null_threshold_warning=0.01,
        workers=3,
        parser_engine="polars",
        bronze_validation_mode="full",
        bronze_compute_file_hash=True,
    )
    assert cli._cmd_binance_auto_raw_to_bronze(ns) == 0
    assert captured["workers"] == 3
    assert captured["parser_engine"] == "polars"
    assert captured["bronze_validation_mode"] == "full"
    assert captured["bronze_compute_file_hash"] is True


def test_bookticker_parser_engine_uses_polars_in_e2e_auto_when_available(monkeypatch) -> None:
    import meta_data_factory.pipeline_full as pf

    monkeypatch.setattr(pf.binance_parser, "pl", object())
    assert _bronze_parser_engine_for_dataset("bookTicker", "polars") == "polars"
    assert _bronze_parser_engine_for_dataset("bookTicker", "auto") == "polars"
    assert _bronze_parser_engine_for_dataset("klines", "polars") == "polars"


def test_bookticker_parser_engine_auto_stays_auto_without_polars(monkeypatch) -> None:
    import meta_data_factory.pipeline_full as pf

    monkeypatch.setattr(pf.binance_parser, "pl", None)
    assert _bronze_parser_engine_for_dataset("bookTicker", "auto") == "auto"
