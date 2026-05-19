from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path


class DuneSqlError(RuntimeError):
    pass


@dataclass(frozen=True)
class LocalSql:
    metric: str
    path: Path
    sql: str
    query_hash: str


def load_sql(metric: str, sql_path: str | Path) -> LocalSql:
    path = Path(sql_path)
    if not path.exists():
        raise DuneSqlError(f"SQL Dune introuvable pour {metric}: {path}")
    sql = path.read_text(encoding="utf-8").strip()
    if not sql:
        raise DuneSqlError(f"SQL Dune vide pour {metric}: {path}")
    query_hash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
    return LocalSql(metric=metric, path=path, sql=sql, query_hash=query_hash)


def render_sql(sql: str, *, start: str, end: str, granularity: str) -> str:
    # Compatible avec SQL direct: on remplace les tokens locaux sans dépendre des paramètres Dune UI.
    # granularity est la valeur SQL Dune (hour/day). output_granularity est la valeur canonique pipeline (1h/1d).
    output_granularity = "1d" if granularity == "day" else "1h" if granularity == "hour" else granularity
    return (
        sql.replace("{{start_date}}", start)
        .replace("{{end_date}}", end)
        .replace("{{granularity}}", granularity)
        .replace("{{output_granularity}}", output_granularity)
        .replace(":start_date", f"TIMESTAMP '{start}'")
        .replace(":end_date", f"TIMESTAMP '{end}'")
    )
