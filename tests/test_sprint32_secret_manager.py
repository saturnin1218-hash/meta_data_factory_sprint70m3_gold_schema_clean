from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from meta_data_factory.secrets import SecretError, get_secret, mask_secret
from meta_data_factory.sources.macro.fred import MacroFredError, fetch_fred_series


class _FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self):
        return json.dumps({
            "observations": [
                {"date": "2025-01-01", "realtime_start": "2025-02-01", "realtime_end": "9999-12-31", "value": "4.33"}
            ]
        }).encode("utf-8")


def test_get_secret_reads_dotenv_without_logging_or_hardcoding(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    (tmp_path / ".env").write_text('FRED_API_KEY="abc123456789"\n', encoding="utf-8")

    assert get_secret("FRED_API_KEY", min_length=10) == "abc123456789"
    assert mask_secret("abc123456789").endswith("6789")
    assert "abc12345" not in mask_secret("abc123456789")


def test_get_secret_cli_value_overrides_environment(monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "env_value_12345")
    assert get_secret("FRED_API_KEY", explicit_value="cli_value_67890", min_length=10) == "cli_value_67890"


def test_get_secret_missing_raises_clean_error(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    with pytest.raises(SecretError, match="Secret manquant: FRED_API_KEY"):
        get_secret("FRED_API_KEY", min_length=10)


def test_fetch_fred_uses_secret_manager_and_never_writes_api_key(tmp_path, monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "secret_key_123456")
    captured = {}

    def fake_urlopen(req, timeout=30.0):
        captured["url"] = req.full_url
        return _FakeResponse()

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    result = fetch_fred_series("FEDFUNDS", start="2025-01-01", end="2025-01-31", raw_root=tmp_path)

    assert result.status == "downloaded"
    assert "api_key=secret_key_123456" in captured["url"]
    payload = Path(result.raw_path).read_text(encoding="utf-8")
    assert "secret_key_123456" not in payload
    assert "api_key" not in json.loads(payload).get("_request", {})


def test_fetch_missing_key_error_does_not_include_secret(tmp_path, monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(MacroFredError) as excinfo:
        fetch_fred_series("FEDFUNDS", start="2025-01-01", end="2025-01-31", raw_root=tmp_path)
    assert "FRED_API_KEY" in str(excinfo.value)
    assert "secret_key_123456" not in str(excinfo.value)
