from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.storage.bronze_store import BronzeStore, BronzeStoreError


def test_bronze_store_surfaces_parquet_backend_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2026-01-01T00:00:00Z"]),
        "symbol": ["BTCUSDT"],
        "open": [1.0],
    })

    def raise_import_error(self, path, index=False):
        raise ImportError("Unable to find a usable engine")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", raise_import_error, raising=True)

    store = BronzeStore(bronze_root=tmp_path)
    with pytest.raises(BronzeStoreError, match="Erreur écriture bundle bronze"):
        store.write_dataframe(df=df, dataset="metrics", symbol="BTCUSDT", date_token="2026-01-01")
