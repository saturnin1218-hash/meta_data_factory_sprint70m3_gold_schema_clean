import json
from pathlib import Path
from datetime import datetime, timezone

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_silver_atomic_write_json_serializes_datetime(tmp_path: Path):
    merger = SilverMergeEngine(bronze_root=str(tmp_path / 'bronze'), silver_root=str(tmp_path / 'silver'))
    payload = {
        'ts': datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc),
        'nested': {'x': datetime(2024, 1, 2, 0, 0, tzinfo=timezone.utc)},
        'items': [datetime(2024, 1, 3, 0, 0, tzinfo=timezone.utc)],
    }
    out = tmp_path / 'manifest.json'
    merger._atomic_write_json(payload, out)
    data = json.loads(out.read_text(encoding='utf-8'))
    assert data['ts'].startswith('2024-01-01T12:00:00')
    assert data['nested']['x'].startswith('2024-01-02T00:00:00')
    assert data['items'][0].startswith('2024-01-03T00:00:00')
