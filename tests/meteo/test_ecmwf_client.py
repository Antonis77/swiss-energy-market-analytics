from datetime import datetime, timezone

import pytest

from swiss_energy_market_analytics.meteo.ecmwf_client import ECMWFClient


@pytest.mark.parametrize("hour", [0, 12])
def test_valid_forecast_time(hour):
    forecast_time = datetime(
        2026, 12, 23, hour, tzinfo=timezone.utc
    )

    ECMWFClient._validate_forecast_time(forecast_time)


@pytest.mark.parametrize("hour", [3, 6, 18])
def test_invalid_forecast_time(hour):
    forecast_time = datetime(
        2026, 12, 23, hour, tzinfo=timezone.utc
    )

    with pytest.raises(ValueError, match="00 or 12 UTC"):
        ECMWFClient._validate_forecast_time(forecast_time)


def test_naive_forecast_time():
    forecast_time = datetime(2026, 12, 23, 0)

    with pytest.raises(ValueError, match="timezone-aware"):
        ECMWFClient._validate_forecast_time(forecast_time)


def test_invalid_forecast_minute():
    forecast_time = datetime(
        2026, 12, 23, 0, 30, tzinfo=timezone.utc
    )

    with pytest.raises(ValueError, match="00 or 12 UTC"):
        ECMWFClient._validate_forecast_time(forecast_time)