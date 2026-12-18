from time import perf_counter

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.ingestion import collect_measurements
from swiss_energy_market_analytics.eventhub_producer import EventHubProducer


def main():
    started_at = perf_counter()

    end = pd.Timestamp.now(tz="UTC").floor("h")
    start = end - pd.Timedelta(hours=12)

    client = EntsoeClient()

    result = collect_measurements(
        client=client,
        start=start,
        end=end,
    )

    print("Window start:", start)
    print("Window end:", end)
    print("Collected events:", len(result.events))
    print("Ingestion errors:", result.errors)

    producer = EventHubProducer()

    try:
        published_count = producer.publish(result.events)
        print("Published events:", published_count)
    finally:
        producer.close()

    print("Duration:", round(perf_counter() - started_at, 2))


if __name__ == "__main__":
    main()