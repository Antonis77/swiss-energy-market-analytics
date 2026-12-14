import pandas as pd
from entsoe import EntsoePandasClient

from swiss_energy_market_analytics.config import (
    ENTSOE_API_TOKEN,
)


class EntsoeClient:

    def __init__(
        self,
        api_token: str = ENTSOE_API_TOKEN,
    ):
        self.client = EntsoePandasClient(
            api_key=api_token
        )

    def fetch_load(
        self,
        country: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:

        data = self.client.query_load(
            country_code=country,
            start=start,
            end=end,
        )

        return data.tz_convert("UTC")

    def fetch_generation(
        self,
        country: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:

        data = self.client.query_generation(
            country_code=country,
            start=start,
            end=end,
        )

        return data.tz_convert("UTC")

    def fetch_crossborder_flows(
        self,
        country_from: str,
        country_to: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.Series:

        data = self.client.query_crossborder_flows(
            country_code_from=country_from,
            country_code_to=country_to,
            start=start,
            end=end,
        )

        return data.tz_convert("UTC")