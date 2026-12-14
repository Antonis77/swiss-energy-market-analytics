from datetime import datetime, UTC
from uuid import UUID

import pandas as pd
import pytest

from swiss_energy_market_analytics.normalization import (
    normalize_load,
    normalize_generation,
    normalize_flows,
)


def test_normalize_load():

    data = pd.DataFrame(
        {"Actual Load": [7500.0, 7800.0]},
        index=pd.date_range(
            "2026-12-10",
            periods=2,
            freq="h",
            tz="UTC",
        ),
    )

    ingested_at = datetime(2026, 12, 11, tzinfo=UTC)

    events = normalize_load(
        data=data,
        country="CH",
        ingested_at=ingested_at,
    )

    assert len(events) == 2

    event = events[0]

    assert event.schema_version == 1
    assert event.source == "entsoe"
    assert event.dataset == "actual_load"
    assert event.country == "CH"
    assert event.value_mw == 7500.0
    assert event.resolution_minutes == 60

    assert event.production_type is None
    assert event.country_from is None
    assert event.country_to is None

    assert event.interval_start_utc == datetime(
        2026, 12, 10, 0, 0, tzinfo=UTC
    )

    assert event.interval_end_utc == datetime(
        2026, 12, 10, 1, 0, tzinfo=UTC
    )

    assert event.ingested_at_utc == ingested_at


def test_normalize_load_missing_values():

    data = pd.DataFrame(
        {"Actual Load": [7500.0, float("nan"), 0.0]},
        index=pd.date_range(
            "2026-12-10",
            periods=3,
            freq="h",
            tz="UTC",
        ),
    )

    events = normalize_load(
        data=data,
        country="CH",
        ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
    )

    assert len(events) == 2
    assert events[0].value_mw == 7500.0
    assert events[1].value_mw == 0.0
    assert events[1].interval_start_utc.hour == 2


def test_normalize_generation():

    data = pd.DataFrame(
        {
            "Nuclear": [2900.0, 2950.0],
            "Solar": [0.0, 120.0],
        },
        index=pd.date_range(
            "2026-12-10",
            periods=2,
            freq="h",
            tz="UTC",
        ),
    )

    events = normalize_generation(
        data=data,
        country="CH",
        ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
    )

    assert len(events) == 4

    assert all(
        event.dataset == "actual_generation"
        for event in events
    )

    measurements = {
        (event.production_type, event.interval_start_utc.hour):
        event.value_mw
        for event in events
    }

    assert measurements[("B14", 0)] == 2900.0
    assert measurements[("B14", 1)] == 2950.0
    assert measurements[("B16", 0)] == 0.0
    assert measurements[("B16", 1)] == 120.0


def test_normalize_flows():

    data = pd.Series(
        [1500.0, 1600.0],
        index=pd.date_range(
            "2026-12-10",
            periods=2,
            freq="h",
            tz="UTC",
        ),
    )

    events = normalize_flows(
        data=data,
        country="CH",
        country_from="FR",
        country_to="CH",
        ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
    )

    assert len(events) == 2

    event = events[0]

    assert event.dataset == "physical_flow"
    assert event.country == "CH"
    assert event.country_from == "FR"
    assert event.country_to == "CH"
    assert event.production_type is None
    assert event.value_mw == 1500.0


def test_normalize_load_empty():

    data = pd.DataFrame(
        {"Actual Load": []},
        index=pd.DatetimeIndex([], tz="UTC"),
    )

    events = normalize_load(
        data=data,
        country="CH",
        ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
    )

    assert events == []


def test_normalize_generation_unknown_type():

    data = pd.DataFrame(
        {"Unknown Production": [100.0]},
        index=pd.date_range(
            "2026-12-10",
            periods=1,
            freq="h",
            tz="UTC",
        ),
    )

    with pytest.raises(KeyError):

        normalize_generation(
            data=data,
            country="CH",
            ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
        )


def test_event_ids():

    data = pd.DataFrame(
        {"Actual Load": [7500.0, 7500.0]},
        index=pd.date_range(
            "2026-12-10",
            periods=2,
            freq="h",
            tz="UTC",
        ),
    )

    events = normalize_load(
        data=data,
        country="CH",
        ingested_at=datetime(2026, 12, 11, tzinfo=UTC),
    )

    event_ids = [event.event_id for event in events]

    assert len(set(event_ids)) == len(events)

    assert all(
        UUID(event_id).version == 4
        for event_id in event_ids
    )