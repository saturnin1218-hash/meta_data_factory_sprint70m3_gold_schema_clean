from pathlib import Path
import json
import pandas as pd

from meta_data_factory.sources.deribit.options_history import (
    audit_collection_completeness,
    write_deribit_options_history_bronze,
)


def test_deribit_options_history_to_bronze_schema_and_manifest(tmp_path, monkeypatch):
    raw = tmp_path / "raw.csv"
    raw.write_text(
        "timestamp,instrument_name,trade_id,price,amount,direction,iv,index_price\n"
        "1704067200000,BTC-26JAN24-42000-C,t1,0.10,2,buy,55,42000\n"
        "1704067800000,BTC-26JAN24-38000-P,t2,0.12,3,sell,58,42000\n",
        encoding="utf-8",
    )
    writes = {}

    def fake_write(df, path):
        writes["df"] = df.copy()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("parquet stub", encoding="utf-8")

    import meta_data_factory.sources.deribit.options_history as mod
    monkeypatch.setattr(mod, "_atomic_write_parquet", fake_write)

    result = write_deribit_options_history_bronze(
        [raw],
        currency="BTC",
        start="2024-01-01",
        end="2024-01-02",
        output_root=tmp_path / "bronze",
        overwrite=True,
    )
    df = writes["df"]
    assert result.row_count == 2
    assert result.instrument_count == 2
    assert result.call_count == 1
    assert result.put_count == 1
    assert {"source_timestamp", "available_at", "published_at", "option_type", "strike", "expiry_datetime", "_pit_policy"}.issubset(df.columns)
    assert df["available_at"].equals(df["source_timestamp"])
    meta = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert meta["storage_layer"] == "bronze"
    assert meta["pit_metadata"]["pit_safe"] is True
    assert "no alpha/feature engineering" in meta["pit_metadata"]["transformation_policy"]


def test_collection_completeness_audit_reports_sources(tmp_path):
    complete = tmp_path / "complete"
    missing = tmp_path / "missing"
    complete.mkdir()
    (complete / "sample.manifest.json").write_text(json.dumps({"row_count": 10, "coverage": {"coverage_fraction": 1.0}}), encoding="utf-8")
    out = tmp_path / "audit.json"
    result = audit_collection_completeness(
        start="2024-01-01",
        end="2024-01-02",
        output_path=out,
        roots={"complete_source": complete, "missing_source": missing},
        requested_sources=["complete_source", "missing_source"],
    )
    payload = json.loads(out.read_text(encoding="utf-8"))
    statuses = {item["source"]: item["status"] for item in payload["sources"]}
    assert result.checked_sources == 2
    assert statuses["complete_source"] == "complete"
    assert statuses["missing_source"] == "missing"
