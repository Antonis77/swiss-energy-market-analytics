from pathlib import Path
from datetime import datetime, UTC

from swiss_energy_market_analytics.monitoring import (
    calculate_series_metrics,
)

from swiss_energy_market_analytics.storage import (
    read_events,
)
from swiss_energy_market_analytics.monitoring import (
    group_by_series,
)

from swiss_energy_market_analytics.storage import (
    append_metrics,
)


path = Path(
    "data/monitoring/measurement_events.jsonl"
)

events = list(read_events(path))

groups = group_by_series(events)

print("Total series:", len(groups))

window_start = datetime(2026, 12, 14, 1, tzinfo=UTC)
window_end = datetime(2026, 12, 14, 13, tzinfo=UTC)

rows = []
for key, series_events in groups.items():

    observed_at = max(
        event.ingested_at_utc
        for event in series_events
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

    print(key)

    for name, value in metrics.items():

        if isinstance(value, float):
            value = round(value, 2)

        print(f"  {name}: {value}")

    print()

output_path = Path(
    "data/monitoring/series_metrics.csv"
)

written = append_metrics(
    rows=rows,
    path=output_path,
)

print("Monitoring rows written:", written)