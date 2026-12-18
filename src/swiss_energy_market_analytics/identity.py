from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)


def measurement_key(event: MeasurementEvent) -> tuple:

    return (
        event.source,
        event.dataset,
        event.country,
        event.production_type,
        event.country_from,
        event.country_to,
        event.interval_start_utc,
        event.resolution_minutes,
    )


def series_key(event: MeasurementEvent) -> tuple:

    return (
        event.source,
        event.dataset,
        event.country,
        event.production_type,
        event.country_from,
        event.country_to,
        event.resolution_minutes,
    )

