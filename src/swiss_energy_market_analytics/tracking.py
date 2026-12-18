from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)
from swiss_energy_market_analytics.identity import (
    measurement_key,
)


class MeasurementTracker:

    def __init__(self):
        self._observed: dict[tuple, float] = {}

    def observe(self, event: MeasurementEvent) -> str:

        key = measurement_key(event)

        if key not in self._observed:
            classification = "new"

        elif self._observed[key] == event.value_mw:
            classification = "duplicate"

        else:
            classification = "revised"

        self._observed[key] = event.value_mw

        return classification

    @property
    def unique_measurements(self) -> int:
        return len(self._observed)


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