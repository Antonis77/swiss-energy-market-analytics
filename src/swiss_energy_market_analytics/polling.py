from collections import Counter
from datetime import datetime, UTC
from pathlib import Path
from time import perf_counter

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.ingestion import collect_measurements
from swiss_energy_market_analytics.monitoring import (
    group_by_series,
    calculate_series_metrics,
)
from swiss_energy_market_analytics.storage import (
    append_events,
    append_metrics,
)
from swiss_energy_market_analytics.tracking import MeasurementTracker


def run_polling_cycle(
    client: EntsoeClient,
    tracker: MeasurementTracker,
    output_dir: Path,
    window_hours: int = 12,
) -> dict:

    started_at = perf_counter()

    # 1. Determine retrieval window
    window_end = pd.Timestamp.now(tz="UTC").floor("h")
    window_start = window_end - pd.Timedelta(hours=window_hours)

    # 2. Collect measurements
    ingestion_result = collect_measurements(
    client=client,
    start=window_start,
    end=window_end,
)

    events = ingestion_result.events
    errors = ingestion_result.errors

    # 3. Persist measurement events
    append_events(
        events=events,
        path=output_dir / "measurement_events.jsonl",
    )

    # 4. Classify observations
    counts = Counter()

    for event in events:
        classification = tracker.observe(event)
        counts[classification] += 1

    # 5. Group events by series
    groups = group_by_series(events)

    # 6. Calculate monitoring metrics
    rows = []

    for key, series_events in groups.items():

        observed_at = max(
            event.ingested_at_utc for event in series_events
        )

        metrics = calculate_series_metrics(
            events=series_events,
            window_start=window_start,
            window_end=window_end,
            observed_at=observed_at,
        )

        row = {
            "observed_at_utc": observed_at.isoformat(),
            "window_start_utc": window_start.isoformat(),
            "window_end_utc": window_end.isoformat(),
            "source": key[0],
            "dataset": key[1],
            "country": key[2],
            "production_type": key[3],
            "country_from": key[4],
            "country_to": key[5],
            "resolution_minutes": key[6],
            **metrics,
        }

        rows.append(row)

    # 7. Persist monitoring metrics
    append_metrics(
        rows=rows,
        path=output_dir / "series_metrics.csv",
    )

    # 8. Return execution summary
    return {
    "completed_at_utc": datetime.now(UTC).isoformat(),
    "window_start_utc": window_start.isoformat(),
    "window_end_utc": window_end.isoformat(),
    "received_events": len(events),
    "new_events": counts["new"],
    "duplicate_events": counts["duplicate"],
    "revised_events": counts["revised"],
    "unique_measurements": tracker.unique_measurements,
    "series_count": len(groups),
    "failed_requests": len(errors),
    "errors": errors,
    "duration_seconds": round(perf_counter() - started_at, 2),
}