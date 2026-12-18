from datetime import datetime, UTC

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.models import (
    MeasurementEvent,
    IngestionResult,
)
from swiss_energy_market_analytics.normalization import (
    normalize_load,
    normalize_generation,
    normalize_flows,
)


def collect_measurements(
    client: EntsoeClient,
    start: pd.Timestamp,
    end: pd.Timestamp,
) -> IngestionResult:

    events: list[MeasurementEvent] = []
    errors: dict[str, str] = {}

    # Actual load
    try:
        load = client.fetch_load("CH", start, end)

        events.extend(
            normalize_load(
                data=load,
                country="CH",
                ingested_at=datetime.now(UTC),
            )
        )

    except Exception as exc:
        errors["actual_load"] = type(exc).__name__

    # Actual generation
    try:
        generation = client.fetch_generation("CH", start, end)

        events.extend(
            normalize_generation(
                data=generation,
                country="CH",
                ingested_at=datetime.now(UTC),
            )
        )

    except Exception as exc:
        errors["actual_generation"] = type(exc).__name__

    # Cross-border flows
    try:
        flows = client.fetch_crossborder_flows(
            "FR", "CH", start, end
        )

        events.extend(
            normalize_flows(
                data=flows,
                country="CH",
                country_from="FR",
                country_to="CH",
                ingested_at=datetime.now(UTC),
            )
        )

    except Exception as exc:
        errors["physical_flow"] = type(exc).__name__

    return IngestionResult(
        events=events,
        errors=errors,
    )