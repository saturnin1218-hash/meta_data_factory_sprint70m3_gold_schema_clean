from __future__ import annotations

import atexit
import ctypes
import logging
import platform
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from meta_data_factory.cli import main

ES_CONTINUOUS = 0x80000000
ES_SYSTEM_REQUIRED = 0x00000001
ES_DISPLAY_REQUIRED = 0x00000002


def _configure_bootstrap_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def prevent_sleep() -> bool:
    if platform.system() != "Windows":
        return False
    try:
        result = ctypes.windll.kernel32.SetThreadExecutionState(
            ES_CONTINUOUS | ES_SYSTEM_REQUIRED | ES_DISPLAY_REQUIRED
        )
        return bool(result)
    except Exception:
        logging.exception("Impossible d'activer le mode NO SLEEP")
        return False


def allow_sleep() -> None:
    if platform.system() != "Windows":
        return
    try:
        ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS)
        logging.info("Mode NO SLEEP désactivé")
    except Exception:
        logging.exception("Impossible de désactiver le mode NO SLEEP")


def _format_seconds(seconds: float) -> str:
    minutes, sec = divmod(seconds, 60.0)
    hours, minutes = divmod(minutes, 60.0)
    if hours >= 1:
        return f"{int(hours)}h {int(minutes)}m {sec:.2f}s"
    if minutes >= 1:
        return f"{int(minutes)}m {sec:.2f}s"
    return f"{seconds:.2f}s"


def _command_label(argv: list[str]) -> str:
    if len(argv) >= 2:
        return argv[1]
    return "<default>"


def _main() -> int:
    _configure_bootstrap_logging()
    cmd = _command_label(sys.argv)
    logging.info("Exécution démarrée: %s", cmd)
    no_sleep_enabled = prevent_sleep()
    if no_sleep_enabled:
        logging.info("Mode NO SLEEP activé")
        atexit.register(allow_sleep)

    started = time.perf_counter()
    try:
        return int(main())
    finally:
        elapsed = time.perf_counter() - started
        logging.info("Exécution terminée: %s | durée totale=%s", cmd, _format_seconds(elapsed))


if __name__ == "__main__":
    raise SystemExit(_main())
