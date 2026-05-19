from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Optional

import pandas as pd


@dataclass(frozen=True)
class PITConfig:
    enabled: bool = True
    as_of_time: Optional[str] = None
    metrics_publication_lag: str = '0s'
    funding_publication_lag: str = '0s'

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_optional_timestamp(value: str | None) -> pd.Timestamp | None:
    if value in (None, ''):
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize('UTC')
    else:
        ts = ts.tz_convert('UTC')
    return ts


def prepare_pit_source(right: pd.DataFrame, *, source_name: str, publication_lag: str | None, pit_as_of: pd.Timestamp | None) -> pd.DataFrame:
    out = right.copy()
    out['timestamp'] = pd.to_datetime(out['timestamp'], utc=True, errors='coerce')
    lag = pd.Timedelta(publication_lag or '0s')
    out[f'_{source_name}_published_at'] = out['timestamp'] + lag
    if pit_as_of is not None:
        out = out.loc[out[f'_{source_name}_published_at'] <= pit_as_of].copy()
    return out
