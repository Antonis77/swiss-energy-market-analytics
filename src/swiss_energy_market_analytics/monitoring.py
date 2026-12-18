from collections import defaultdict
from datetime import datetime

from swiss_energy_market_analytics.identity import (
    measurement_key,
)

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)
from swiss_energy_market_analytics.identity import (
    series_key,
)


def group_by_series(
    events: list[MeasurementEvent],
) -> dict[tuple, list[MeasurementEvent]]:

    groups = defaultdict(list)

    for event in events:
        key = series_key(event)
        groups[key].append(event)

    return dict(groups)


def calculate_series_metrics(
    events: list[MeasurementEvent],
    window_start: datetime,
    window_end: datetime,
    observed_at: datetime,
) -> dict:

    resolution = events[0].resolution_minutes

    expected_intervals = int(
        (window_end - window_start).total_seconds()
        / (resolution * 60)
    )

    unique_intervals = len({
        measurement_key(event)
        for event in events
    })

    latest_interval_end = max(
        event.interval_end_utc
        for event in events
    )

    freshness_minutes = (
        observed_at - latest_interval_end
    ).total_seconds() / 60

    completeness_pct = (
        unique_intervals / expected_intervals * 100
    )

    return {
        "received_events": len(events),
        "unique_intervals": unique_intervals,
        "expected_intervals": expected_intervals,
        "missing_intervals": (
            expected_intervals - unique_intervals
        ),
        "completeness_pct": completeness_pct,
        "latest_interval_end": latest_interval_end,
        "freshness_minutes": freshness_minutes,
    }