from datetime import datetime, UTC
from uuid import uuid4

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)


def main():
    event = MeasurementEvent(
        schema_version=1,
        event_id=str(uuid4()),
        source="entsoe",
        dataset="actual_load",
        country="CH",
        production_type=None,
        country_from=None,
        country_to=None,
        interval_start_utc=datetime(
            2026, 12, 10, 0, 0, tzinfo=UTC
        ),
        interval_end_utc=datetime(
            2026, 12, 10, 1, 0, tzinfo=UTC
        ),
        resolution_minutes=60,
        value_mw=7603.65625,
        ingested_at_utc=datetime.now(UTC),
    )

    print(event)
    print("\nDataset:", event.dataset)
    print("Value:", event.value_mw)
    print("Event ID:", event.event_id)


if __name__ == "__main__":
    main()