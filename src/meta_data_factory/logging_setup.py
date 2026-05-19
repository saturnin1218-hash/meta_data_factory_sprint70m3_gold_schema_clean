from __future__ import annotations

import logging
from pathlib import Path


def setup_logging(log_dir: str | Path) -> Path:
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / "run.log"

    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    # utf-8-sig ajoute un BOM qui améliore la lecture correcte sous PowerShell / Notepad sur Windows.
    file_handler = logging.FileHandler(log_path, encoding="utf-8-sig")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)
    return log_path
