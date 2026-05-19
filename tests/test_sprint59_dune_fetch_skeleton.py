from __future__ import annotations

import json
from pathlib import Path

from meta_data_factory.sources.dune.config import load_dune_config, select_metrics
from meta_data_factory.sources.dune.sql_manager import load_sql, render_sql
from meta_data_factory.sources.dune.fetch import _output_paths
from meta_data_factory.sources.dune.schemas import DUNE_CORE_METRICS


def test_dune_config_loads_core_pack() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    assert DUNE_CORE_METRICS.issubset(set(cfg))
    selected = select_metrics(cfg, ["stablecoin_net_issuance"])
    assert selected[0].metric == "stablecoin_net_issuance"
    assert selected[0].publication_lag == "4h"


def test_dune_sql_hash_and_render() -> None:
    sql = load_sql("stablecoin_net_issuance", "config/dune/sql/stablecoin_net_issuance.sql")
    rendered = render_sql(sql.sql, start="2024-01-01", end="2024-02-01", granularity="hour")
    assert len(sql.query_hash) == 64
    assert "{{start_date}}" not in rendered
    assert "2024-01-01" in rendered
    assert "date_trunc('hour'" in rendered


def test_dune_raw_output_paths_monthly_layout() -> None:
    raw_path, manifest_path = _output_paths("data_raw", "btc_cex_netflow", "1h", "2024-01-01")
    assert raw_path.as_posix().endswith("data_raw/dune/btc_cex_netflow/1h/2024/01/dune_btc_cex_netflow_1h_2024-01.json")
    assert manifest_path.name.endswith(".manifest.json")


def test_dune_raw_manifest_shape_offline(tmp_path: Path) -> None:
    # Contract de forme minimal pour le Raw JSON qui sera écrit par dune-fetch.
    payload = {"source": "dune", "metric": "x", "rows": [{"timestamp": "2024-01-01T00:00:00Z", "value": 1.0}], "metadata": {}}
    path = tmp_path / "raw.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert loaded["source"] == "dune"
    assert isinstance(loaded["rows"], list)
