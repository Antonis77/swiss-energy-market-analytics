from datetime import datetime, timedelta
import pdb
from uuid import uuid4

import pandas as pd

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)


PRODUCTION_TYPE_CODES = {
    "Hydro Pumped Storage": "B10",
    "Hydro Run-of-river and pondage": "B11",
    "Hydro Water Reservoir": "B12",
    "Nuclear": "B14",
    "Solar": "B16",
    "Wind Onshore": "B19",
}


def _create_event(
    timestamp: pd.Timestamp,
    value: float,
    dataset: str,
    country: str,
    ingested_at: datetime,
    resolution_minutes: int,
    production_type: str | None = None,
    country_from: str | None = None,
    country_to: str | None = None,
) -> MeasurementEvent:

    interval_start = timestamp.to_pydatetime()

    interval_end = interval_start + timedelta(
        minutes=resolution_minutes
    )

    return MeasurementEvent(
        schema_version=1,
        event_id=str(uuid4()),
        source="entsoe",
        dataset=dataset,
        country=country,
        production_type=production_type,
        country_from=country_from,
        country_to=country_to,
        interval_start_utc=interval_start,
        interval_end_utc=interval_end,
        resolution_minutes=resolution_minutes,
        value_mw=float(value),
        ingested_at_utc=ingested_at,
    )


def normalize_load(
    data: pd.DataFrame,
    country: str,
    ingested_at: datetime,
    resolution_minutes: int = 60,
) -> list[MeasurementEvent]:

    events = []
    
    for timestamp, value in data["Actual Load"].items():

        if pd.isna(value):
            continue

        events.append(
            _create_event(
                timestamp=timestamp,
                value=value,
                dataset="actual_load",
                country=country,
                ingested_at=ingested_at,
                resolution_minutes=resolution_minutes,
            )
        )

    return events


def normalize_generation(
    data: pd.DataFrame,
    country: str,
    ingested_at: datetime,
    resolution_minutes: int = 60,
) -> list[MeasurementEvent]:

    events = []

    for column in data.columns:

        production_type = PRODUCTION_TYPE_CODES[column]

        for timestamp, value in data[column].items():

            if pd.isna(value):
                continue

            events.append(
                _create_event(
                    timestamp=timestamp,
                    value=value,
                    dataset="actual_generation",
                    country=country,
                    ingested_at=ingested_at,
                    resolution_minutes=resolution_minutes,
                    production_type=production_type,
                )
            )

    return events


def normalize_flows(
    data: pd.Series,
    country: str,
    country_from: str,
    country_to: str,
    ingested_at: datetime,
    resolution_minutes: int = 60,
) -> list[MeasurementEvent]:

    events = []

    for timestamp, value in data.items():

        if pd.isna(value):
            continue

        events.append(
            _create_event(
                timestamp=timestamp,
                value=value,
                dataset="physical_flow",
                country=country,
                ingested_at=ingested_at,
                resolution_minutes=resolution_minutes,
                country_from=country_from,
                country_to=country_to,
            )
        )

    return events