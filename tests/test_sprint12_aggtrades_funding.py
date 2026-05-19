
from pathlib import Path
import io
import zipfile

import pandas as pd

from meta_data_factory.sources.binance.adapter import adapt_binance_dataframe
from meta_data_factory.sources.binance.parser import parse_binance_vision_zip
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def _make_zip(path: Path, member_name: str, csv_text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, csv_text)
    return path


def test_fundingrate_without_symbol_column_parses(tmp_path: Path):
    zip_path = _make_zip(
        tmp_path / "BTCUSDT-fundingRate-2024-01.zip",
        "BTCUSDT-fundingRate-2024-01.csv",
        "fundingTime,fundingRate,markPrice\n1704067200000,0.0001,42000\n",
    )
    parsed = parse_binance_vision_zip(zip_path, dataset="fundingRate", symbol="BTCUSDT", interval=None)
    adapted = adapt_binance_dataframe(parsed.dataframe, dataset="fundingRate", symbol="BTCUSDT", interval=None)
    assert len(parsed.dataframe) == 1
    assert "fundingTime" in parsed.dataframe.columns
    assert adapted.dataframe.loc[0, "symbol"] == "BTCUSDT"
    assert float(adapted.dataframe.loc[0, "funding_rate"]) == 0.0001


def test_aggtrades_boolean_strings_and_additivity():
    df = pd.DataFrame({
        "timestamp": pd.to_datetime([
            "2024-01-01T00:01:00Z",
            "2024-01-01T00:10:00Z",
            "2024-01-01T00:20:00Z",
        ], utc=True),
        "price": [100.0, 101.0, 102.0],
        "quantity": [1.0, 2.0, 3.0],
        "notional": [100.0, 202.0, 306.0],
        "aggressor_side": ["buy", "sell", "buy"],
    })
    engine = SilverMergeEngine(bronze_root="unused", silver_root="unused")
    out = engine._aggregate_aggtrades_to_bars(df, symbol="BTCUSDT", interval="1h")
    assert len(out) == 1
    row = out.iloc[0]
    assert int(row["agg_trade_count"]) == 3
    assert int(row["agg_buy_trade_count"]) == 2
    assert int(row["agg_sell_trade_count"]) == 1
    assert abs(float(row["agg_buy_volume"]) + float(row["agg_sell_volume"]) - float(row["agg_volume"])) < 1e-12
    assert abs(float(row["agg_buy_notional"]) + float(row["agg_sell_notional"]) - float(row["agg_notional"])) < 1e-12
