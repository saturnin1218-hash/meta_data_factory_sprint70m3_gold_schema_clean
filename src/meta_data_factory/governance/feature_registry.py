from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any
import re

import pandas as pd
import yaml


DEFAULT_GOVERNANCE_ROOT = Path("config") / "feature_governance"


class FeatureRegistryPolicyError(RuntimeError):
    pass


@dataclass
class FeatureAuditResult:
    dataset_path: str
    governance_root: str
    row_count: int
    column_count: int
    registered_columns_count: int
    unregistered_columns_count: int
    source_group_summary: dict[str, Any]
    unregistered_columns: list[str]
    warnings: list[str]
    errors: list[str] | None = None
    strict_pass: bool = True
    registry_version: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_path": self.dataset_path,
            "governance_root": self.governance_root,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "registered_columns_count": self.registered_columns_count,
            "unregistered_columns_count": self.unregistered_columns_count,
            "source_group_summary": self.source_group_summary,
            "unregistered_columns": self.unregistered_columns,
            "warnings": self.warnings,
            "errors": self.errors or [],
            "strict_pass": bool(self.strict_pass),
            "registry_version": self.registry_version,
        }


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as f:
        loaded = yaml.safe_load(f) or {}
    if not isinstance(loaded, dict):
        raise ValueError(f"Governance YAML invalide: {path}")
    return loaded


def load_feature_governance(governance_root: str | Path = DEFAULT_GOVERNANCE_ROOT) -> dict[str, Any]:
    root = Path(governance_root)
    return {
        "raw_data_catalog": _load_yaml(root / "raw_data_catalog.yml"),
        "feature_registry": _load_yaml(root / "feature_registry.yml"),
        "feature_taxonomy": _load_yaml(root / "feature_taxonomy.yml"),
        "nan_policy": _load_yaml(root / "nan_policy.yml"),
        "warmup_policy": _load_yaml(root / "warmup_policy.yml"),
        "calendar_policy": _load_yaml(root / "calendar_policy.yml"),
    }


def _prefixes_from_registry(governance: dict[str, Any]) -> dict[str, dict[str, Any]]:
    registry = governance.get("feature_registry", {})
    groups = registry.get("feature_groups", {}) if isinstance(registry, dict) else {}
    out: dict[str, dict[str, Any]] = {}
    for group_name, spec in groups.items():
        if not isinstance(spec, dict):
            continue
        prefixes = spec.get("prefixes", []) or []
        exact_columns = spec.get("exact_columns", []) or []
        regex_patterns = spec.get("regex_patterns", []) or []
        out[group_name] = {"prefixes": prefixes, "exact_columns": exact_columns, "regex_patterns": regex_patterns, "spec": spec}
    return out


def _match_column(column: str, groups: dict[str, dict[str, Any]]) -> str | None:
    for group_name, spec in groups.items():
        if column in spec.get("exact_columns", []):
            return group_name
        for prefix in spec.get("prefixes", []):
            if column.startswith(prefix):
                return group_name
        for pattern in spec.get("regex_patterns", []):
            try:
                if re.match(str(pattern), column):
                    return group_name
            except re.error as exc:
                raise ValueError(f"Regex invalide dans feature registry groupe={group_name}: {pattern!r}: {exc}") from exc
    return None


def validate_feature_registry_schema(governance: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    registry = governance.get("feature_registry", {})
    groups = registry.get("feature_groups", {}) if isinstance(registry, dict) else {}
    required = ["family", "source", "pit_safe", "ml_usage", "leakage_risk", "nan_policy"]
    for group_name, spec in groups.items():
        if not isinstance(spec, dict):
            errors.append(f"{group_name}: spec doit être un dictionnaire")
            continue
        if not spec.get("exact_columns") and not spec.get("prefixes") and not spec.get("regex_patterns"):
            errors.append(f"{group_name}: exact_columns, prefixes ou regex_patterns requis")
        for field in required:
            if field not in spec:
                errors.append(f"{group_name}: champ obligatoire manquant: {field}")
    return errors


def audit_feature_registry(
    dataset_path: str | Path,
    governance_root: str | Path = DEFAULT_GOVERNANCE_ROOT,
    max_unregistered: int = 200,
    *,
    enforce: bool = False,
    fail_on_unregistered_feature: bool = False,
    fail_on_non_pit_source: bool = False,
) -> FeatureAuditResult:
    path = Path(dataset_path)
    if not path.exists():
        raise FileNotFoundError(path)

    df = pd.read_parquet(path)
    governance = load_feature_governance(governance_root)
    groups = _prefixes_from_registry(governance)

    schema_errors = validate_feature_registry_schema(governance)
    source_group_summary: dict[str, Any] = {}
    registered_cols: set[str] = set()
    warnings: list[str] = []
    errors: list[str] = list(schema_errors)

    for group_name, group_spec in groups.items():
        cols = [c for c in df.columns if _match_column(c, {group_name: group_spec}) == group_name]
        registered_cols.update(cols)
        if cols:
            coverage = df[cols].notna().mean().mean()
            full_null_cols = [c for c in cols if df[c].notna().sum() == 0]
            source_group_summary[group_name] = {
                "column_count": len(cols),
                "mean_non_null_coverage": None if pd.isna(coverage) else round(float(coverage), 6),
                "full_null_columns": full_null_cols,
                "semantic_family": group_spec.get("spec", {}).get("family"),
                "pit_expected": group_spec.get("spec", {}).get("pit_safe"),
                "ml_usage": group_spec.get("spec", {}).get("ml_usage"),
                "leakage_risk": group_spec.get("spec", {}).get("leakage_risk"),
                "nan_policy": group_spec.get("spec", {}).get("nan_policy"),
            }
            if fail_on_non_pit_source and group_spec.get("spec", {}).get("pit_safe") is not True:
                errors.append(f"{group_name}: groupe présent mais pit_safe != true")
            if full_null_cols:
                warnings.append(f"{group_name}: {len(full_null_cols)} colonnes totalement nulles; vérifier warmup/source/période.")
        else:
            source_group_summary[group_name] = {
                "column_count": 0,
                "mean_non_null_coverage": None,
                "full_null_columns": [],
                "semantic_family": group_spec.get("spec", {}).get("family"),
                "pit_expected": group_spec.get("spec", {}).get("pit_safe"),
                "ml_usage": group_spec.get("spec", {}).get("ml_usage"),
                "leakage_risk": group_spec.get("spec", {}).get("leakage_risk"),
                "nan_policy": group_spec.get("spec", {}).get("nan_policy"),
            }
            if fail_on_non_pit_source and group_spec.get("spec", {}).get("pit_safe") is not True:
                errors.append(f"{group_name}: groupe présent mais pit_safe != true")

    unregistered = [c for c in df.columns if c not in registered_cols]
    if len(unregistered) > max_unregistered:
        warnings.append(f"{len(unregistered)} colonnes non enregistrées; liste tronquée à {max_unregistered}.")
        shown_unregistered = unregistered[:max_unregistered]
    else:
        shown_unregistered = unregistered
    if fail_on_unregistered_feature and unregistered:
        errors.append(f"{len(unregistered)} colonnes non enregistrées détectées")
    strict_pass = len(errors) == 0

    result = FeatureAuditResult(
        dataset_path=str(path),
        governance_root=str(governance_root),
        row_count=len(df),
        column_count=len(df.columns),
        registered_columns_count=len(registered_cols),
        unregistered_columns_count=len(unregistered),
        source_group_summary=source_group_summary,
        unregistered_columns=shown_unregistered,
        warnings=warnings,
        errors=errors,
        strict_pass=strict_pass,
        registry_version=str(governance.get("feature_registry", {}).get("version")) if isinstance(governance.get("feature_registry", {}), dict) else None,
    )
    if enforce and not strict_pass:
        raise FeatureRegistryPolicyError("Feature registry strict failed: " + "; ".join(errors[:10]))
    return result


def write_governance_snapshot(
    result: FeatureAuditResult,
    output_path: str | Path,
    overwrite: bool = False,
) -> Path:
    out = Path(output_path)
    if out.exists() and not overwrite:
        raise FileExistsError(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
    return out
