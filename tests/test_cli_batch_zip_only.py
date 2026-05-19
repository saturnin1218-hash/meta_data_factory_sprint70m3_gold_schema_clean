from pathlib import Path

from meta_data_factory.cli import _validate_batch_item_schema


def test_validate_batch_item_schema_accepts_zip_only(tmp_path: Path):
    path = tmp_path / "vision" / "futures_um" / "klines" / "BTCUSDT" / "1h" / "daily" / "2024" / "01"
    path.mkdir(parents=True)
    zip_path = path / "BTCUSDT-1h-2024-01-01.zip"
    zip_path.write_bytes(b"dummy")
    item = _validate_batch_item_schema({"zip_path": str(zip_path)}, 0)
    assert item["dataset"] == "klines"
    assert item["symbol"] == "BTCUSDT"
    assert item["interval"] == "1h"
