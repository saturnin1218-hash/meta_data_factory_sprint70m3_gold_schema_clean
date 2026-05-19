import zipfile
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.binance.cm_snapshot_multicontract import parse_downloaded_snapshot_files, SnapshotDownloadResult


def test_snapshot_notional_parses_human_readable_headers(tmp_path: Path):
    csv_path = tmp_path / "ETHUSD_PERP-liquidationSnapshot-2024-01-27.csv"
    csv_path.write_text(
        "time,side,order_type,time_in_force,original_quantity,price,average_price,order_status,last_fill_quantity,accumulated_fill_quantity\n"
        "1706313600000,BUY,LIMIT,IOC,3,3480.69,3447.31,FILLED,3,3\n"
    )
    zip_path = tmp_path / "ETHUSD_PERP_liquidationSnapshot_2024-01-27.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.write(csv_path, arcname=csv_path.name)

    results = [
        SnapshotDownloadResult(
            status="downloaded",
            symbol="ETHUSD_PERP",
            date_token="2024-01-27",
            path=str(zip_path),
            url="https://example.test/file.zip",
        )
    ]

    df = parse_downloaded_snapshot_files(results, dataset="liquidationSnapshot", asset_root="ETHUSD")

    assert len(df) == 1
    assert df.loc[0, "orig_qty"] == 3
    assert df.loc[0, "avg_price"] == 3447.31
    assert df.loc[0, "last_fill_qty"] == 3
    assert df.loc[0, "filled_qty"] == 3
    assert df.loc[0, "event_notional"] > 10000
