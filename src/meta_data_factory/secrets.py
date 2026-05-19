from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable


class SecretError(RuntimeError):
    """Raised when a required secret is missing or invalid."""


_DEFAULT_ENV_FILES = (".env",)
_LOADED_ENV_FILES: set[Path] = set()


def _iter_candidate_env_paths(env_files: Iterable[str | Path] | None = None) -> list[Path]:
    files = tuple(env_files or _DEFAULT_ENV_FILES)
    candidates: list[Path] = []
    cwd = Path.cwd()
    for item in files:
        p = Path(item)
        if p.is_absolute():
            candidates.append(p)
        else:
            candidates.append(cwd / p)
    return candidates


def load_env_file(path: str | Path = ".env", *, override: bool = False) -> bool:
    """Load KEY=VALUE pairs from a local env file without leaking values.

    This tiny parser intentionally avoids an external dependency. It supports:
    - blank lines and # comments
    - optional leading `export `
    - quoted or unquoted values
    Existing process environment variables win by default.
    """
    env_path = Path(path)
    if not env_path.exists() or not env_path.is_file():
        return False

    resolved = env_path.resolve()
    if resolved in _LOADED_ENV_FILES and not override:
        return True

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip().strip('"').strip("'")
        if override or key not in os.environ:
            os.environ[key] = value

    _LOADED_ENV_FILES.add(resolved)
    return True


def load_default_env_files(env_files: Iterable[str | Path] | None = None) -> None:
    for path in _iter_candidate_env_paths(env_files):
        load_env_file(path)


def mask_secret(value: str | None, *, visible: int = 4) -> str:
    """Return a display-safe representation of a secret."""
    if not value:
        return "<missing>"
    if len(value) <= visible:
        return "*" * len(value)
    return f"{'*' * max(len(value) - visible, 4)}{value[-visible:]}"


def get_secret(
    name: str,
    *,
    explicit_value: str | None = None,
    required: bool = True,
    min_length: int = 1,
    env_files: Iterable[str | Path] | None = None,
) -> str | None:
    """Resolve a secret from CLI override, environment, then local .env files.

    Precedence:
    1. explicit_value, e.g. a CLI flag supplied by the user for a one-off run
    2. existing process environment variable
    3. .env file in the current working directory

    The returned value must never be logged or written into manifests.
    """
    value = explicit_value.strip() if isinstance(explicit_value, str) and explicit_value.strip() else None
    if not value:
        value = os.getenv(name)
    if not value:
        load_default_env_files(env_files)
        value = os.getenv(name)

    if value and len(value) < min_length:
        raise SecretError(f"Secret invalide: {name}. Longueur minimale attendue: {min_length}.")

    if required and not value:
        raise SecretError(
            f"Secret manquant: {name}. Ajoute-le dans un fichier .env local, "
            f"dans une variable d'environnement, ou fournis-le via l'option CLI dédiée."
        )
    return value
