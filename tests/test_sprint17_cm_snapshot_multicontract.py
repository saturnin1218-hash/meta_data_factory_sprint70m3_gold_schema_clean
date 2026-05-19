from meta_data_factory.cli import build_parser
from meta_data_factory.sources.binance.cm_snapshot_multicontract import (
    SnapshotContract,
    aggregate_multicontract_snapshot,
    build_snapshot_items,
)
import pandas as pd


def test_cli_exposes_cm_snapshot_multicontract_command() -> None:
    parser = build_parser()
    args = parser.parse_args([
        'cm-snapshot-multi-contract',
        '--asset-root', 'ETHUSD',
        '--dataset', 'liquidationSnapshot',
        '--start', '2024-01-01',
        '--end', '2024-01-31',
        '--out-dir', 'out_dir',
    ])
    assert args.command == 'cm-snapshot-multi-contract'
    assert args.asset_root == 'ETHUSD'
    assert args.dataset == 'liquidationSnapshot'


def test_build_snapshot_items_daily_spans_contracts_and_dates() -> None:
    contracts = [
        SnapshotContract(dataset='liquidationSnapshot', granularity='daily', symbol='ETHUSD_PERP', asset_root='ETHUSD', is_perp=True, expiry_date=None, prefix='x/'),
        SnapshotContract(dataset='liquidationSnapshot', granularity='daily', symbol='ETHUSD_240628', asset_root='ETHUSD', is_perp=False, expiry_date='2024-06-28', prefix='y/'),
    ]
    items = build_snapshot_items(contracts, start='2024-01-01', end='2024-01-02')
    assert len(items) == 4
    assert items[0].key.endswith('ETHUSD_PERP-liquidationSnapshot-2024-01-01.zip')
    assert items[-1].key.endswith('ETHUSD_240628-liquidationSnapshot-2024-01-02.zip')


def test_aggregate_multicontract_snapshot_produces_perp_and_delivery_metrics() -> None:
    df = pd.DataFrame({
        'timestamp': pd.to_datetime([
            '2024-01-01T00:10:00Z',
            '2024-01-01T00:20:00Z',
            '2024-01-01T01:05:00Z',
        ], utc=True),
        'side': ['BUY', 'SELL', 'SELL'],
        '_contract_is_perp': [True, False, True],
        '_contract_symbol': ['ETHUSD_PERP', 'ETHUSD_240628', 'ETHUSD_PERP'],
        'event_notional': [1000.0, 500.0, 250.0],
    })
    agg = aggregate_multicontract_snapshot(df, bar_size='1h')
    assert len(agg) == 2
    first = agg.iloc[0]
    assert first['liq_event_count_total'] == 2
    assert first['liq_event_count_perp'] == 1
    assert first['liq_event_count_delivery'] == 1
    assert first['liq_notional_total'] == 1500.0
    assert first['liq_notional_perp'] == 1000.0
    assert first['liq_notional_delivery'] == 500.0
