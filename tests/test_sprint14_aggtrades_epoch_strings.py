from pathlib import Path
import zipfile

from meta_data_factory.sources.binance.parser import parse_binance_vision_zip
from meta_data_factory.sources.binance.raw_qa import run_binance_raw_qa


def _make_zip(path: Path, member_name: str, csv_text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, csv_text)
    return path


def test_aggtrades_headered_epoch_strings_parse_fast_and_clean(tmp_path: Path) -> None:
    zip_path = _make_zip(
        tmp_path / "ADAUSDT-aggTrades-2026-03.zip",
        "ADAUSDT-aggTrades-2026-03.csv",
        "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n"
        "556979319,0.2808,82854.0,1836187972,1836187986,1772323200336,false\n"
        "556979320,0.2809,15584.0,1836187987,1836187989,1772323200358,false\n",
    )
    parsed = parse_binance_vision_zip(zip_path, dataset="aggTrades", symbol="ADAUSDT")
    df = parsed.dataframe
    assert str(df["transact_time"].dtype) == "datetime64[ns, UTC]"
    assert df.loc[0, "transact_time"].isoformat() == "2026-03-01T00:00:00.336000+00:00"
    qa = run_binance_raw_qa(df, dataset="aggTrades", min_rows=1, null_threshold_critical=0.05, null_threshold_warning=0.01)
    assert qa.passed is True
    assert qa.stats["issue_count"] == 0
