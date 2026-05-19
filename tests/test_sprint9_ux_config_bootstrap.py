from argparse import Namespace
from pathlib import Path

import meta_data_factory.cli as cli
from meta_data_factory.config_loader import ensure_config, init_config


def test_init_config_copies_example(tmp_path: Path, monkeypatch):
    example = tmp_path / 'config.yaml.example'
    example.write_text('paths:\n  logs: logs\n', encoding='utf-8')
    monkeypatch.chdir(tmp_path)
    created = init_config(tmp_path / 'config.yaml')
    assert created.exists()
    assert created.read_text(encoding='utf-8') == example.read_text(encoding='utf-8')


def test_full_pipeline_auto_bootstraps_config(monkeypatch, tmp_path: Path):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'config.yaml.example').write_text(
        'paths:\n  logs: logs\ndata:\n  dataset: klines\n  symbol: BTCUSDT\n  interval: 1h\n  start: 2024-01-01\n  end: 2024-01-01\n',
        encoding='utf-8',
    )

    class DummyResult:
        def to_dict(self):
            return {'ok': True}

    monkeypatch.setattr(cli, 'run_full_pipeline', lambda loaded_cfg, config_path='': DummyResult())
    ns = Namespace(config='config.yaml', init_config=False)
    rc = cli._cmd_full_pipeline(ns)
    assert rc == 0
    assert (tmp_path / 'config.yaml').exists()
