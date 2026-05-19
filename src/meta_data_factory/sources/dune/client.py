from __future__ import annotations

import time
from typing import Any

import requests


class DuneApiError(RuntimeError):
    pass


class DuneClient:
    """Minimal REST client for Dune API v1.

    Uses the official Dune REST API base URL https://api.dune.com/api and the
    X-Dune-API-KEY header. Query execution is asynchronous: execute_* returns an
    execution_id, then poll_status/get_results retrieve data.
    """

    def __init__(self, api_key: str, *, base_url: str = "https://api.dune.com/api", timeout: float = 60.0) -> None:
        if not api_key:
            raise DuneApiError("DUNE_API_KEY manquante")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"X-DUNE-API-KEY": api_key, "Content-Type": "application/json"})

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        try:
            resp = self.session.request(method, url, timeout=self.timeout, **kwargs)
        except requests.RequestException as exc:
            raise DuneApiError(f"Erreur réseau Dune: {exc}") from exc
        if resp.status_code >= 400:
            raise DuneApiError(f"Erreur API Dune HTTP {resp.status_code}: {resp.text[:1000]}")
        try:
            data = resp.json()
        except ValueError as exc:
            raise DuneApiError(f"Réponse Dune non JSON: {resp.text[:500]}") from exc
        if isinstance(data, dict) and data.get("error"):
            raise DuneApiError(f"Erreur API Dune: {data.get('error')}")
        if not isinstance(data, dict):
            raise DuneApiError("Réponse API Dune inattendue: JSON racine non objet")
        return data

    def execute_sql(self, sql: str, *, performance: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"sql": sql}
        if performance:
            body["performance"] = performance
        return self._request("POST", "/v1/sql/execute", json=body)

    def execute_query(self, query_id: int, *, parameters: dict[str, Any] | None = None, performance: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if parameters:
            body["query_parameters"] = parameters
        if performance:
            body["performance"] = performance
        return self._request("POST", f"/v1/query/{query_id}/execute", json=body)

    def create_query(self, *, name: str, query_sql: str, description: str = "", is_private: bool = True) -> dict[str, Any]:
        return self._request("POST", "/v1/query", json={"name": name, "query_sql": query_sql, "description": description, "is_private": is_private})

    def get_status(self, execution_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/execution/{execution_id}/status")

    def get_results(self, execution_id: str, *, limit: int = 10000, offset: int = 0) -> dict[str, Any]:
        return self._request("GET", f"/v1/execution/{execution_id}/results", params={"limit": limit, "offset": offset})

    @staticmethod
    def is_complete(state: str | None) -> bool:
        return str(state or "").upper() in {"QUERY_STATE_COMPLETED", "COMPLETED", "DONE"}

    @staticmethod
    def is_failed(state: str | None) -> bool:
        return str(state or "").upper() in {"QUERY_STATE_FAILED", "QUERY_STATE_CANCELLED", "FAILED", "CANCELLED"}

    def wait_for_completion(self, execution_id: str, *, poll_interval: float = 5.0, max_wait_sec: float = 1800.0) -> dict[str, Any]:
        started = time.monotonic()
        last: dict[str, Any] = {}
        while True:
            last = self.get_status(execution_id)
            state = str(last.get("state") or last.get("execution_state") or "")
            if self.is_complete(state):
                return last
            if self.is_failed(state):
                raise DuneApiError(f"Exécution Dune échouée/cancelled: execution_id={execution_id}, status={last}")
            if time.monotonic() - started > max_wait_sec:
                raise DuneApiError(f"Timeout attente Dune: execution_id={execution_id}, dernier status={last}")
            time.sleep(poll_interval)

    def fetch_all_results(self, execution_id: str, *, limit: int = 10000, max_rows: int | None = None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        offset = 0
        last_payload: dict[str, Any] = {}
        while True:
            payload = self.get_results(execution_id, limit=limit, offset=offset)
            last_payload = payload
            result = payload.get("result", payload)
            batch = result.get("rows") or payload.get("rows") or []
            if not isinstance(batch, list):
                raise DuneApiError("Format results Dune inattendu: rows n'est pas une liste")
            rows.extend(batch)
            if max_rows is not None and len(rows) >= max_rows:
                rows = rows[:max_rows]
                break
            metadata = result.get("metadata", {}) if isinstance(result, dict) else {}
            total = metadata.get("total_row_count") or payload.get("total_row_count")
            if total is not None and len(rows) >= int(total):
                break
            if len(batch) < limit:
                break
            offset += limit
        return rows, last_payload
