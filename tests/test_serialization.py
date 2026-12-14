import json
from datetime import datetime, UTC
from dataclasses import replace

import pytest

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)
from swiss_energy_market_analytics.serialization import (
    serialize_event,
)


@pytest.fixture
def sample_event():

    return MeasurementEvent(
        schema_version=1,
        event_id="test-event-001",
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
        value_mw=7500.0,
        ingested_at_utc=datetime(
            2026, 12, 11, tzinfo=UTC
        ),
    )


def test_serialize_event(sample_event):

    payload = serialize_event(sample_event)

    assert isinstance(payload, str)

    data = json.loads(payload)

    assert data["schema_version"] == 1
    assert data["event_id"] == "test-event-001"
    assert data["source"] == "entsoe"
    assert data["dataset"] == "actual_load"
    assert data["country"] == "CH"
    assert data["value_mw"] == 7500.0
    assert data["resolution_minutes"] == 60

    assert data["production_type"] is None
    assert data["country_from"] is None
    assert data["country_to"] is None



def test_serialize_timestamps(sample_event):

    data = json.loads(serialize_event(sample_event))

    assert data["interval_start_utc"] == (
        "2026-12-10T00:00:00+00:00"
    )

    assert data["interval_end_utc"] == (
        "2026-12-10T01:00:00+00:00"
    )

    assert data["ingested_at_utc"] == (
        "2026-12-11T00:00:00+00:00"
    )



@pytest.mark.parametrize(
    "invalid_value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_serialize_invalid_value(
    sample_event,
    invalid_value,
):

    event = replace(
        sample_event,
        value_mw=invalid_value,
    )

    with pytest.raises(ValueError):
        serialize_event(event)