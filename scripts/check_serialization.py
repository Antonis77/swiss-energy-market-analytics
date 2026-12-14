import json
from datetime import datetime, UTC

import pandas as pd

from swiss_energy_market_analytics.entsoe_client import (
    EntsoeClient,
)
from swiss_energy_market_analytics.normalization import (
    normalize_load,
)
from swiss_energy_market_analytics.serialization import (
    serialize_event,
)


def main():
    client = EntsoeClient()

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    data = client.fetch_load("CH", start, end)

    events = normalize_load(
        data=data,
        country="CH",
        ingested_at=datetime.now(UTC),
    )

    payload = serialize_event(events[0])

    print("Serialized type:", type(payload))

    print("\nJSON payload:")
    print(json.dumps(json.loads(payload), indent=4))

    print("\nPayload size:", len(payload.encode("utf-8")), "bytes")


if __name__ == "__main__":
    main()