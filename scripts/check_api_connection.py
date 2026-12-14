import pandas as pd

from swiss_energy_market_analytics.entsoe_client import (
    EntsoeClient,
)


def main():
    client = EntsoeClient()

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    load = client.fetch_load("CH", start, end)

    generation = client.fetch_generation(
        "CH", start, end
    )

    flows = client.fetch_crossborder_flows(
        "FR", "CH", start, end
    )

    for name, data in [
        ("Load", load),
        ("Generation", generation),
        ("Flows", flows),
    ]:
        print(f"\n{name}")
        print(data.head(3))
        print("Shape:", data.shape)
        print("Timezone:", data.index.tz)


if __name__ == "__main__":
    main()