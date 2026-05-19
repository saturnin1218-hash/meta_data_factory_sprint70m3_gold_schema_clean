from __future__ import annotations
import json
import os
import socket
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
class CrossProcessLockError(Exception):
    pass
class CrossProcessFileLock:
    """Simple lockfile-based cross-process lock with stale lock recovery."""
    def __init__(
        self,
        target: str | Path,
        timeout_seconds: float = 30.0,
        poll_interval_seconds: float = 0.05,
        stale_after_seconds: float | None = None,
    ) -> None:
        self.target = Path(target)
        self.timeout_seconds = timeout_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.stale_after_seconds = stale_after_seconds
        self.lock_path = self.target if self.target.name.endswith('.lock') else self.target.with_name(self.target.name + '.lock')
        self._fd: int | None = None
    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + max(self.timeout_seconds, 0.0)
        payload = {
            'pid': os.getpid(),
            'hostname': socket.gethostname(),
            'acquired_at_epoch': time.time(),
            'target': str(self.target),
            'lock_path': str(self.lock_path),
        }
        encoded = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        while True:
            try:
                fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.write(fd, encoded)
                self._fd = fd
                return
            except FileExistsError:
                if self._recover_stale_lock_if_needed():
                    continue
                if time.monotonic() >= deadline:
                    raise CrossProcessLockError(f"Timeout lock: {self.lock_path}")
                time.sleep(self.poll_interval_seconds)
    def _recover_stale_lock_if_needed(self) -> bool:
        metadata = self._read_lock_metadata()
        now = time.time()
        pid = metadata.get('pid') if isinstance(metadata, dict) else None
        acquired_at = metadata.get('acquired_at_epoch') if isinstance(metadata, dict) else None
        stale_by_age = False
        if self.stale_after_seconds is not None and isinstance(acquired_at, (int, float)):
            stale_by_age = (now - float(acquired_at)) >= max(float(self.stale_after_seconds), 0.0)
        owner_dead = isinstance(pid, int) and not _pid_exists(pid)
        unreadable_metadata = not isinstance(metadata, dict)
        if unreadable_metadata or owner_dead or stale_by_age:
            try:
                self.lock_path.unlink()
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False
        return False
    def _read_lock_metadata(self) -> dict[str, Any] | None:
        try:
            raw = self.lock_path.read_text(encoding='utf-8').strip()
        except OSError:
            return None
        if not raw:
            return None
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = _parse_legacy_lock_payload(raw)
        return payload if isinstance(payload, dict) else None
    def release(self) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
        try:
            if self.lock_path.exists():
                self.lock_path.unlink()
        except OSError:
            pass
    def __enter__(self) -> 'CrossProcessFileLock':
        self.acquire()
        return self
    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
def _parse_legacy_lock_payload(raw: str) -> dict[str, Any] | None:
    parts = [part.strip() for part in raw.split() if '=' in part]
    if not parts:
        return None
    out: dict[str, Any] = {}
    for part in parts:
        key, value = part.split('=', 1)
        if key == 'pid':
            try:
                out[key] = int(value)
                continue
            except ValueError:
                pass
        if key == 'acquired_at':
            try:
                out['acquired_at_epoch'] = float(value)
                continue
            except ValueError:
                pass
        out[key] = value
    return out or None
def _pid_exists(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError as exc:
        # Windows may raise WinError 87 (invalid parameter) for clearly invalid PIDs.
        # Treat that case as a dead owner so stale-lock recovery can proceed.
        if getattr(exc, 'winerror', None) == 87:
            return False
        return False
    return True
@contextmanager
def locked_path(target: str | Path, timeout_seconds: float = 30.0, stale_after_seconds: float | None = None) -> Iterator[None]:
    with CrossProcessFileLock(target=target, timeout_seconds=timeout_seconds, stale_after_seconds=stale_after_seconds):
        yield
