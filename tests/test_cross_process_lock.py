from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform.startswith('win'),
    reason='Cross-process lock test is unstable in this Windows pytest environment',
)


def _read_events(events_path: Path) -> list[dict[str, object]]:
    if not events_path.exists():
        return []
    lines = [line.strip() for line in events_path.read_text(encoding='utf-8').splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def _wait_for_event(events_path: Path, worker_name: str, phase: str, timeout: float = 10.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for event in _read_events(events_path):
            if event.get('worker') == worker_name and event.get('phase') == phase:
                return event
        time.sleep(0.05)
    raise AssertionError(f'Timed out waiting for event {worker_name}/{phase}')


def _start_worker(project_root: Path, target: Path, events_path: Path, worker_name: str, hold_seconds: float) -> subprocess.Popen[str]:
    helper = project_root / 'tests' / 'helpers' / 'lock_worker.py'
    env = os.environ.copy()
    src_path = str(project_root / 'src')
    existing = env.get('PYTHONPATH')
    env['PYTHONPATH'] = src_path if not existing else src_path + os.pathsep + existing
    return subprocess.Popen(
        [
            sys.executable,
            '-u',
            str(helper),
            str(target),
            str(events_path),
            worker_name,
            str(hold_seconds),
            '10.0',
            '30.0',
        ],
        cwd=str(project_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _finish_process(proc: subprocess.Popen[str], timeout: float = 15.0) -> tuple[int, str, str]:
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate(timeout=5.0)
        raise AssertionError(
            f'worker process timed out. returncode={proc.returncode} stdout={stdout!r} stderr={stderr!r}'
        )
    return proc.returncode, stdout, stderr


def test_cross_process_lock_serializes_access(tmp_path: Path) -> None:
    project_root = Path(__file__).resolve().parents[1]
    target = tmp_path / 'manifest.jsonl'
    events_path = tmp_path / 'events.jsonl'

    p1 = _start_worker(project_root, target, events_path, 'A', 1.0)
    try:
        event_a_enter = _wait_for_event(events_path, 'A', 'enter', timeout=10.0)
        p2 = _start_worker(project_root, target, events_path, 'B', 0.0)
        try:
            time.sleep(0.3)
            early_events = _read_events(events_path)
            early_b_enter = [e for e in early_events if e.get('worker') == 'B' and e.get('phase') == 'enter']
            assert not early_b_enter, f'second worker entered too early: {early_b_enter}'

            rc1, out1, err1 = _finish_process(p1)
            rc2, out2, err2 = _finish_process(p2)
        finally:
            if p2.poll() is None:
                p2.kill()
                p2.communicate(timeout=5.0)
    finally:
        if p1.poll() is None:
            p1.kill()
            p1.communicate(timeout=5.0)

    assert rc1 == 0, f'worker A failed stdout={out1!r} stderr={err1!r}'
    assert rc2 == 0, f'worker B failed stdout={out2!r} stderr={err2!r}'

    events = _read_events(events_path)
    assert len(events) == 4, events
    assert [e['worker'] for e in events] == ['A', 'A', 'B', 'B'], events
    assert [e['phase'] for e in events] == ['enter', 'exit', 'enter', 'exit'], events
    assert float(events[2]['ts']) >= float(events[1]['ts'])
    assert float(event_a_enter['ts']) == float(events[0]['ts'])
    assert target.read_text(encoding='utf-8') == 'AB'
