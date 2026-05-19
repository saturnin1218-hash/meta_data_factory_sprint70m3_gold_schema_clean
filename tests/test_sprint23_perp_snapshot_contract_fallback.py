from __future__ import annotations

from meta_data_factory.sources.binance.cm_snapshot_multicontract import discover_cm_snapshot_contracts


def test_discover_perp_snapshot_contracts_falls_back_to_canonical_perp(monkeypatch):
    monkeypatch.setattr(
        'meta_data_factory.sources.binance.cm_snapshot_multicontract._list_s3_prefix',
        lambda prefix, session=None, timeout=30.0: ([], []),
    )

    contracts = discover_cm_snapshot_contracts(
        asset_root='ETHUSD',
        dataset='PERPliquidationSnapshot',
        granularity='daily',
    )

    assert len(contracts) == 1
    assert contracts[0].symbol == 'ETHUSD_PERP'
    assert contracts[0].is_perp is True
