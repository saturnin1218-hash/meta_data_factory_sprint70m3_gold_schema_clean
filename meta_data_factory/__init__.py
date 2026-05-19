"""Local source-tree shim for running `python -m meta_data_factory.cli` without installing.

The real package lives in `src/meta_data_factory`.  This shim makes Windows
PowerShell smoke tests and subprocess calls resolve the checked-out source tree
before any older globally installed `meta-data-factory` package.
"""
from __future__ import annotations

from pathlib import Path
from pkgutil import extend_path

__path__ = extend_path(__path__, __name__)  # type: ignore[name-defined]
_SRC_PACKAGE = Path(__file__).resolve().parents[1] / "src" / "meta_data_factory"
if _SRC_PACKAGE.exists():
    _src = str(_SRC_PACKAGE)
    if _src not in __path__:
        __path__.insert(0, _src)
