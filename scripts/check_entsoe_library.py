import pandas as pd
from entsoe import EntsoePandasClient

from swiss_energy_market_analytics.config import (
    ENTSOE_API_TOKEN,
)


def main():
    client = EntsoePandasClient(
        api_key=ENTSOE_API_TOKEN
    )

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    data = client.query_crossborder_flows(
    country_code_from="FR",
    country_code_to="CH",
    start=start,
    end=end,
)

    print(data)

    print("\nObject type:", type(data))
    print("\nShape:", data.shape)
    print("\nIndex timezone:", data.index.tz)

    if isinstance(data, pd.DataFrame):
        print("\nData types:")
        print(data.dtypes)

        print("\nColumns:")
        print(data.columns)
    else:
        print("\nData type:", data.dtype)
        print("\nSeries name:", data.name)

    print("\nMissing values:")
    print(data.isna().sum())


if __name__ == "__main__":
    main()