from __future__ import annotations

import json
import time
from pathlib import Path

from meta_data_factory.utils.locking import locked_path


def test_stale_lock_is_recovered(tmp_path: Path) -> None:
    target = tmp_path / 'artifact.parquet'
    lock_path = target.with_name(target.name + '.lock')
    lock_path.write_text(json.dumps({
        'pid': 999999,
        'hostname': 'test',
        'acquired_at_epoch': time.time() - 3600,
        'target': str(target),
    }), encoding='utf-8')

    with locked_path(target, timeout_seconds=0.5, stale_after_seconds=1.0):
        assert lock_path.exists()

    assert not lock_path.exists()
