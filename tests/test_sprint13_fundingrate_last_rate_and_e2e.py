import pandas as pd
from argparse import Namespace
from pathlib import Path
import zipfile

import meta_data_factory.cli as cli
from meta_data_factory.sources.binance.adapter import adapt_binance_dataframe
from meta_data_factory.sources.binance.parser import parse_binance_vision_zip


def _make_zip(path: Path, member_name: str, csv_text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, csv_text)
    return path


def test_fundingrate_last_funding_rate_without_mark_price_maps_to_funding_rate(tmp_path: Path) -> None:
    zip_path = _make_zip(
        tmp_path / "ADAUSDT-fundingRate-2026-03.zip",
        "ADAUSDT-fundingRate-2026-03.csv",
        "calc_time,funding_interval_hours,last_funding_rate\n1772323200005,8,0.00010000\n",
    )
    parsed = parse_binance_vision_zip(zip_path, dataset="fundingRate", symbol="ADAUSDT", interval=None)
    adapted = adapt_binance_dataframe(parsed.dataframe, dataset="fundingRate", symbol="ADAUSDT", interval=None)
    assert parsed.row_count == 1
    assert float(adapted.dataframe.loc[0, "funding_rate"]) == 0.0001
    assert pd.isna(adapted.dataframe.loc[0, "mark_price"])
    assert str(adapted.dataframe.loc[0, "symbol"]) == "ADAUSDT"


class DummyResult:
    def to_dict(self):
        return {"ok": True, "silver_results": []}


def test_cmd_binance_e2e(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(cli, "run_full_pipeline", lambda loaded_cfg, config_path='': DummyResult())
    monkeypatch.setattr(cli, "setup_logging", lambda log_dir: Path(tmp_path / "logs" / "run.log"))
    ns = Namespace(
        symbol="BTCUSDT",
        interval="1h",
        start="2025-01-01",
        end="2025-03-31",
        datasets=["klines", "metrics", "fundingRate"],
        raw_root="data_raw",
        bronze_root="data_bronze",
        silver_root="data_silver",
        logs_root="logs",
        overwrite=False,
        fail_on_qa_error=True,
        timeout=30.0,
        max_retries=3,
        retry_backoff_sec=2.0,
        min_rows=1,
        null_threshold_critical=0.05,
        null_threshold_warning=0.01,
        metrics_tolerance="6h",
        funding_tolerance="12h",
        qa_min_rows=10,
        qa_base_null_threshold_error=0.01,
        qa_derived_null_threshold_warning=0.25,
        qa_metrics_coverage_warning=0.50,
        qa_funding_coverage_warning=0.20,
        qa_policy="degraded_allowed",
        pit_as_of_time=None,
        metrics_publication_lag="0s",
        funding_publication_lag="0s",
    )
    assert cli._cmd_binance_e2e(ns) == 0
