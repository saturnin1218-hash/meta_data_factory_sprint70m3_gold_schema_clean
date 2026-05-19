from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SUPPORTED_GRANULARITIES = {"1h": "hour", "hour": "hour", "1d": "day", "day": "day"}

DUNE_CORE_METRICS = {
    "stablecoin_net_issuance",
    "cex_stablecoin_netflow",
    "btc_cex_netflow",
    "eth_cex_netflow",
    "whale_to_cex_flow",
}

# Sprint60: métrique packagée qui mutualise les scans Dune dans une seule requête.
DUNE_COREPACK_METRIC = "dune_corepack_v1"
DUNE_COST_OPTIMIZED_DEFAULT_METRICS = [DUNE_COREPACK_METRIC]

RAW_REQUIRED_COLUMNS = {
    "timestamp",
    "metric_name",
    "chain",
    "asset",
    "value",
    "unit",
    "granularity",
}

BRONZE_REQUIRED_COLUMNS = [
    "timestamp",
    "metric_name",
    "chain",
    "asset",
    "value",
    "unit",
    "granularity",
    "available_at",
    "effective_available_at",
    "_dune_query_id",
    "_dune_execution_id",
    "_dune_query_hash",
    "_dune_executed_at",
    "_dune_publication_lag",
    "_dune_source",
    "_dune_age_seconds",
]


@dataclass(frozen=True)
class DuneMetricConfig:
    metric: str
    query_id: int | None
    sql_path: str
    granularity: str = "1h"
    publication_lag: str = "4h"
    tolerance: str = "48h"
    unit: str | None = None
    # None => ne pas envoyer le champ performance; Dune choisit le tier par défaut du compte/query.
    performance: str | None = None
    description: str | None = None
    # Pour une query bundle/cost-optimized: liste des metric_name réellement produits par les rows.
    # Pour une métrique simple, vaut généralement [metric].
    output_metrics: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "metric": self.metric,
            "query_id": self.query_id,
            "sql_path": self.sql_path,
            "granularity": self.granularity,
            "publication_lag": self.publication_lag,
            "tolerance": self.tolerance,
            "unit": self.unit,
            "performance": self.performance,
            "description": self.description,
            "output_metrics": list(self.output_metrics or (self.metric,)),
        }
