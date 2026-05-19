from __future__ import annotations

from meta_data_factory.governance.feature_registry import (
    _match_column,
    _prefixes_from_registry,
    load_feature_governance,
    validate_feature_registry_schema,
)


def test_sprint69_registry_schema_is_complete() -> None:
    governance = load_feature_governance("config/feature_governance")
    assert validate_feature_registry_schema(governance) == []


def test_sprint69_registry_matches_new_strict_prefixes() -> None:
    governance = load_feature_governance("config/feature_governance")
    groups = _prefixes_from_registry(governance)
    assert _match_column("deribit_perp_open_interest", groups) == "deribit_options_context"
    assert _match_column("dune_cex_netflow", groups) == "dune_onchain_flows"
    assert _match_column("_gold_source_file", groups) == "gold_lineage"
