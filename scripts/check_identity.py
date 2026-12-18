from dataclasses import replace
from datetime import datetime, UTC
from uuid import uuid4

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)
from swiss_energy_market_analytics.identity import (
    measurement_key,
)


event1 = MeasurementEvent(
    schema_version=1,
    event_id=str(uuid4()),
    source="entsoe",
    dataset="actual_load",
    country="CH",
    production_type=None,
    country_from=None,
    country_to=None,
    interval_start_utc=datetime(2026, 12, 14, 1, tzinfo=UTC),
    interval_end_utc=datetime(2026, 12, 14, 2, tzinfo=UTC),
    resolution_minutes=60,
    value_mw=8127.67,
    ingested_at_utc=datetime.now(UTC),
)

event2 = replace(
    event1,
    event_id=str(uuid4()),
    ingested_at_utc=datetime.now(UTC),
)

event3 = replace(
    event1,
    event_id=str(uuid4()),
    value_mw=8150.0,
    ingested_at_utc=datetime.now(UTC),
)

print("Business key:")
print(measurement_key(event1))

print("\nSame event IDs:")
print(event1.event_id == event2.event_id)

print("\nSame business key (duplicate):")
print(measurement_key(event1) == measurement_key(event2))

print("\nSame business key (revision):")
print(measurement_key(event1) == measurement_key(event3))

from swiss_energy_market_analytics.tracking import (
    MeasurementTracker,
)

tracker = MeasurementTracker()

print("\nMeasurement classification:")

print("Event 1:", tracker.observe(event1))
print("Event 2:", tracker.observe(event2))
print("Event 3:", tracker.observe(event3))

print(
    "Unique measurements:",
    tracker.unique_measurements,
)