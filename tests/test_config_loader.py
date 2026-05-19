from pathlib import Path

from meta_data_factory.config_loader import load_config


def test_load_json_config(tmp_path: Path):
    path = tmp_path / "config.json"
    path.write_text('{"data": {"symbol": "BTCUSDT"}}', encoding="utf-8")
    cfg = load_config(path)
    assert cfg["data"]["symbol"] == "BTCUSDT"
