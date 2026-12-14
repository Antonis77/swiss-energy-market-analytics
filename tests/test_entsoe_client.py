from unittest.mock import patch

import pandas as pd
import pytest


@pytest.fixture
def mock_client(monkeypatch):

    monkeypatch.setenv("ENTSOE_API_TOKEN", "test-token")

    from swiss_energy_market_analytics.entsoe_client import (
        EntsoeClient,
    )

    with patch(
        "swiss_energy_market_analytics.entsoe_client.EntsoePandasClient"
    ) as mock_class:

        client = EntsoeClient(api_token="test-token")

        yield client, mock_class.return_value


def test_fetch_load(mock_client):

    client, mock_api = mock_client

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    mock_api.query_load.return_value = pd.DataFrame(
        {"Actual Load": [7500.0, 7800.0]},
        index=pd.date_range(
            "2026-12-10 01:00",
            periods=2,
            freq="h",
            tz="Europe/Zurich",
        ),
    )

    result = client.fetch_load("CH", start, end)

    assert len(result) == 2
    assert str(result.index.tz) == "UTC"
    assert result.index[0] == start
    assert result.iloc[0]["Actual Load"] == 7500.0

    mock_api.query_load.assert_called_once_with(
        country_code="CH",
        start=start,
        end=end,
    )


def test_fetch_generation(mock_client):

    client, mock_api = mock_client

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    mock_api.query_generation.return_value = pd.DataFrame(
        {
            "Nuclear": [2900.0, 2950.0],
            "Solar": [0.0, 120.0],
        },
        index=pd.date_range(
            "2026-12-10 01:00",
            periods=2,
            freq="h",
            tz="Europe/Zurich",
        ),
    )

    result = client.fetch_generation("CH", start, end)

    assert result.shape == (2, 2)
    assert str(result.index.tz) == "UTC"
    assert result.index[0] == start
    assert result.iloc[0]["Nuclear"] == 2900.0
    assert result.iloc[0]["Solar"] == 0.0

    mock_api.query_generation.assert_called_once_with(
        country_code="CH",
        start=start,
        end=end,
    )


def test_fetch_crossborder_flows(mock_client):

    client, mock_api = mock_client

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    mock_api.query_crossborder_flows.return_value = pd.Series(
        [1500.0, 1600.0],
        index=pd.date_range(
            "2026-12-10 01:00",
            periods=2,
            freq="h",
            tz="Europe/Paris",
        ),
    )

    result = client.fetch_crossborder_flows(
        "FR", "CH", start, end
    )

    assert isinstance(result, pd.Series)
    assert len(result) == 2
    assert str(result.index.tz) == "UTC"
    assert result.index[0] == start
    assert result.iloc[0] == 1500.0

    mock_api.query_crossborder_flows.assert_called_once_with(
        country_code_from="FR",
        country_code_to="CH",
        start=start,
        end=end,
    )


def test_fetch_load_api_failure(mock_client):

    client, mock_api = mock_client

    start = pd.Timestamp("2026-12-10", tz="UTC")
    end = pd.Timestamp("2026-12-11", tz="UTC")

    mock_api.query_load.side_effect = TimeoutError(
        "Simulated API timeout"
    )

    with pytest.raises(TimeoutError):
        client.fetch_load("CH", start, end)