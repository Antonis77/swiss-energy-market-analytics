import logging
from datetime import datetime, timezone

from swiss_energy_market_analytics.meteo.ecmwf_client import ECMWFClient
from swiss_energy_market_analytics.meteo.storage import MeteoStorage
from swiss_energy_market_analytics.meteo.ingestion import ingest_forecast

logging.basicConfig(level=logging.INFO)
logging.getLogger("azure").setLevel(logging.WARNING)

ecmwf_client = ECMWFClient()

storage = MeteoStorage(
    account_name="stswissenergydev"
)

forecast_time = datetime(
    2026, 12, 22, 12, tzinfo=timezone.utc
)

blob_name = ingest_forecast(
    forecast_time=forecast_time,
    ecmwf_client=ecmwf_client,
    storage=storage,
)

print(f"Blob name: {blob_name}")