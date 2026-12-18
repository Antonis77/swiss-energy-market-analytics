import json
from dataclasses import asdict
from datetime import datetime

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)


def serialize_event(event: MeasurementEvent) -> str:

    payload = asdict(event)

    for field in (
        "interval_start_utc",
        "interval_end_utc",
        "ingested_at_utc",
    ):
        payload[field] = payload[field].isoformat()

    return json.dumps(payload, allow_nan=False)


def deserialize_event(payload: str) -> MeasurementEvent:

    data = json.loads(payload)

    for field in (
        "interval_start_utc",
        "interval_end_utc",
        "ingested_at_utc",
    ):
        data[field] = datetime.fromisoformat(data[field])

    return MeasurementEvent(**data)