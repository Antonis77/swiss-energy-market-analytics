from collections import Counter
from time import perf_counter
from unittest import result

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import (
    EntsoeClient,
)
from swiss_energy_market_analytics.ingestion import (
    collect_measurements,
)

from pathlib import Path

from swiss_energy_market_analytics.storage import (
    append_events,
)


def main():

    client = EntsoeClient()

    end = pd.Timestamp.now(tz="UTC").floor("h")
    start = end - pd.Timedelta(hours=12)

    print("Window start:", start)
    print("Window end:", end)

    timer = perf_counter()

    result = collect_measurements(
    client=client,
    start=start,
    end=end,
)

    events = result.events

    print("Ingestion errors:", result.errors)

    elapsed = perf_counter() - timer

    print("\nTotal events:", len(events))

    print("\nEvents per dataset:")
    print(Counter(event.dataset for event in events))

    print(f"\nCollection duration: {elapsed:.2f} seconds")

    if events:
        print("\nLatest measurement interval end:")
        print(max(
            event.interval_end_utc
            for event in events
        ))

        output_path = Path(
        "data/monitoring/measurement_events.jsonl"
    )

    written = append_events(
        events=events,
        path=output_path,
    )

    print("\nEvents written:", written)
    print("Output file:", output_path)


if __name__ == "__main__":
    main()