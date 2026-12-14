import json
from dataclasses import asdict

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