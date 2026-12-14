from datetime import datetime, UTC

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import (
    EntsoeClient,
)

from swiss_energy_market_analytics.normalization import (
    normalize_load,
    normalize_generation,
    normalize_flows,
)


def main():
    client = EntsoeClient()

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    load = client.fetch_load("CH", start, end)

    ingested_at = datetime.now(UTC)
    
    events = normalize_load(
        data=load,
        country="CH",
        ingested_at=ingested_at,
    )

    print("Input records:", len(load))
    print("Generated events:", len(events))

    print("\nFirst event:")
    print(events[0])

    print("\nLast event:")
    print(events[-1])

    generation = client.fetch_generation(
        "CH", start, end
    )

    generation_events = normalize_generation(
        data=generation,
        country="CH",
        ingested_at=datetime.now(UTC),
    )

    print("\nGeneration normalization")
    print("Input shape:", generation.shape)
    print("Generated events:", len(generation_events))

    print("\nFirst event:")
    print(generation_events[0])

    print("\nEvents per production type:")

    from collections import Counter

    print(Counter(
        event.production_type
        for event in generation_events
    ))

    flows = client.fetch_crossborder_flows(
        "FR", "CH", start, end
    )

    flow_events = normalize_flows(
        data=flows,
        country="CH",
        country_from="FR",
        country_to="CH",
        ingested_at=datetime.now(UTC),
    )

    print("\nFlow normalization")
    print("Input shape:", flows.shape)
    print("Generated events:", len(flow_events))

    print("\nFirst event:")
    print(flow_events[0])

    print("\nTotal events:")
    print(
        len(events)
        + len(generation_events)
        + len(flow_events)
    )





if __name__ == "__main__":
    main()