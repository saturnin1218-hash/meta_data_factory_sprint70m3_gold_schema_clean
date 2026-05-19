from argparse import Namespace
from pathlib import Path

import meta_data_factory.cli as cli


def test_cmd_full_pipeline(monkeypatch, tmp_path: Path):
    cfg = {
        "paths": {"logs": str(tmp_path / "logs")},
        "data": {"dataset": "klines", "symbol": "BTCUSDT", "interval": "1h", "start": "2024-01-01", "end": "2024-01-01"},
    }
    config_path = tmp_path / "config.json"
    config_path.write_text('{"paths": {"logs": "%s"}, "data": {"dataset": "klines", "symbol": "BTCUSDT", "interval": "1h", "start": "2024-01-01", "end": "2024-01-01"}}' % str(tmp_path / "logs").replace('\\','/'), encoding='utf-8')

    class DummyResult:
        def to_dict(self):
            return {"ok": True}

    monkeypatch.setattr(cli, "run_full_pipeline", lambda loaded_cfg, config_path='': DummyResult())
    ns = Namespace(config=str(config_path))
    assert cli._cmd_full_pipeline(ns) == 0
