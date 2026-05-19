from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from meta_data_factory.utils.locking import locked_path


def append_event(events_path: Path, payload: dict[str, object]) -> None:
    events_path.parent.mkdir(parents=True, exist_ok=True)
    with open(events_path, 'a', encoding='utf-8') as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")
        f.flush()


def main(argv: list[str]) -> int:
    if len(argv) != 7:
        raise SystemExit(
            'usage: lock_worker.py <target> <events_path> <worker_name> <hold_seconds> <timeout_seconds> <stale_after_seconds>'
        )
    _, target_arg, events_arg, worker_name, hold_arg, timeout_arg, stale_arg = argv
    target_path = Path(target_arg)
    events_path = Path(events_arg)
    hold_seconds = float(hold_arg)
    timeout_seconds = float(timeout_arg)
    stale_after_seconds = float(stale_arg)

    with locked_path(target_path, timeout_seconds=timeout_seconds, stale_after_seconds=stale_after_seconds):
        entered_at = time.time()
        append_event(events_path, {'worker': worker_name, 'phase': 'enter', 'ts': entered_at})
        with open(target_path, 'a', encoding='utf-8') as f:
            f.write(worker_name)
            f.flush()
        time.sleep(max(hold_seconds, 0.0))
        append_event(events_path, {'worker': worker_name, 'phase': 'exit', 'ts': time.time()})
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
