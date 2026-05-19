from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.normalization.silver_merge import SilverMergeEngine, SilverMergeError


def test_atomic_write_bundle_restores_existing_files_on_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = SilverMergeEngine(bronze_root=tmp_path / 'bronze', silver_root=tmp_path / 'silver')
    output_path = tmp_path / 'silver' / 'BTCUSDT' / '1h' / '2026' / '01' / 'silver_merged_BTCUSDT_1h_2026-01.parquet'
    manifest_path = output_path.with_suffix('.manifest.json')
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(b'old-parquet')
    manifest_path.write_text(json.dumps({'state': 'old'}), encoding='utf-8')

    df = pd.DataFrame({'timestamp': pd.to_datetime(['2026-01-01T00:00:00Z'], utc=True), 'symbol': ['BTCUSDT']})
    manifest = {'state': 'new'}

    original_replace = __import__('os').replace
    state = {'count': 0}

    def flaky_replace(src, dst):
        state['count'] += 1
        if str(dst).endswith('.manifest.json') and state['count'] >= 3:
            raise OSError('boom')
        return original_replace(src, dst)

    monkeypatch.setattr('os.replace', flaky_replace)
    with pytest.raises(SilverMergeError):
        engine._atomic_write_bundle(df, manifest, output_path, manifest_path)

    assert output_path.read_bytes() == b'old-parquet'
    assert json.loads(manifest_path.read_text(encoding='utf-8')) == {'state': 'old'}
