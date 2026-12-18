from unittest.mock import Mock

import pandas as pd

from swiss_energy_market_analytics.ingestion import (
    collect_measurements,
)


def test_collect_measurements_partial_failure():

    client = Mock()

    start = pd.Timestamp("2026-12-14 08:00", tz="UTC")
    end = pd.Timestamp("2026-12-14 09:00", tz="UTC")

    index = pd.DatetimeIndex([start])

    # Successful load request
    client.fetch_load.return_value = pd.DataFrame(
        {"Actual Load": [7500.0]},
        index=index,
    )

    # Failed generation request
    client.fetch_generation.side_effect = TimeoutError(
        "Simulated API timeout"
    )

    # Successful cross-border flow request
    client.fetch_crossborder_flows.return_value = pd.Series(
        [1500.0],
        index=index,
    )

    result = collect_measurements(
        client=client,
        start=start,
        end=end,
    )

    assert len(result.events) == 2

    assert result.errors == {
        "actual_generation": "TimeoutError"
    }

    assert {event.dataset for event in result.events} == {
        "actual_load",
        "physical_flow",
    }

    client.fetch_crossborder_flows.assert_called_once_with(
        "FR", "CH", start, end
    )