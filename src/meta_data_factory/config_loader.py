from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any


DEFAULT_CONFIG_NAME = "config.yaml"
DEFAULT_EXAMPLE_CANDIDATES = ("config.yaml.example", "config.example.yaml")


def find_example_config(root: str | Path | None = None) -> Path | None:
    base = Path(root) if root is not None else Path.cwd()
    for name in DEFAULT_EXAMPLE_CANDIDATES:
        candidate = base / name
        if candidate.exists():
            return candidate
    return None


def init_config(destination: str | Path = DEFAULT_CONFIG_NAME, *, example_path: str | Path | None = None, force: bool = False) -> Path:
    dest = Path(destination)
    if dest.exists() and not force:
        return dest

    example = Path(example_path) if example_path is not None else find_example_config(dest.parent)
    if example is None or not example.exists():
        raise FileNotFoundError("Aucun fichier de configuration exemple trouvé (config.yaml.example).")

    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(example, dest)
    return dest


def ensure_config(path: str | Path = DEFAULT_CONFIG_NAME, *, example_path: str | Path | None = None) -> tuple[Path, bool]:
    cfg_path = Path(path)
    if cfg_path.exists():
        return cfg_path, False
    created = init_config(cfg_path, example_path=example_path, force=False)
    return created, True


def load_config(path: str | Path) -> dict[str, Any]:
    cfg_path = Path(path)
    if not cfg_path.exists():
        raise FileNotFoundError(f"Fichier de configuration introuvable: {cfg_path}")

    suffix = cfg_path.suffix.lower()
    if suffix == ".json":
        return json.loads(cfg_path.read_text(encoding="utf-8"))

    if suffix in {".yaml", ".yml"}:
        try:
            import yaml  # type: ignore
        except Exception as exc:  # pragma: no cover
            raise RuntimeError("PyYAML est requis pour lire un fichier YAML. Installe les dépendances avec: pip install -e .") from exc
        with cfg_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        if not isinstance(data, dict):
            raise ValueError("Le fichier de configuration doit contenir un objet racine.")
        return data

    raise ValueError(f"Format de configuration non supporté: {cfg_path.suffix}")
