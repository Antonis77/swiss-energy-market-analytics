import logging
from time import perf_counter
from datetime import datetime, timedelta, timezone
import os

import azure.functions as func
import pandas as pd

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.ingestion import collect_measurements
from swiss_energy_market_analytics.eventhub_producer import EventHubProducer
from azure.identity import AzureCliCredential, ManagedIdentityCredential
from swiss_energy_market_analytics.config import APP_ENVIRONMENT
from swiss_energy_market_analytics.meteo.ecmwf_client import ECMWFClient
from swiss_energy_market_analytics.meteo.storage import MeteoStorage
from swiss_energy_market_analytics.meteo.ingestion import ingest_forecast

app = func.FunctionApp()


@app.timer_trigger(
    schedule="0 */15 * * * *",
    arg_name="timer",
    run_on_startup=False,
    use_monitor=True,
)
def ingest_measurements(timer: func.TimerRequest) -> None:
    started_at = perf_counter()

    if timer.past_due:
        logging.warning("Ingestion trigger is past due")

    end = pd.Timestamp.now(tz="UTC").floor("h")
    start = end - pd.Timedelta(hours=12)

    logging.info("Ingestion window: %s to %s", start, end)

    client = EntsoeClient()

    result = collect_measurements(
        client=client,
        start=start,
        end=end,
    )

    logging.info("Collected events: %s", len(result.events))

    if result.errors:
        logging.warning("Ingestion errors: %s", result.errors)

    if APP_ENVIRONMENT == "local":
        credential = AzureCliCredential()
    elif APP_ENVIRONMENT == "azure":
        credential = ManagedIdentityCredential()
    else:
        raise ValueError("Unsupported application environment")

    producer = EventHubProducer(credential=credential)

    try:
        published_count = producer.publish(result.events)
        logging.info("Published events: %s", published_count)
    finally:
        producer.close()

    logging.info(
        "Ingestion duration: %.2f seconds",
        perf_counter() - started_at,
    )

    if result.errors:
        raise RuntimeError("One or more ingestion requests failed")


def get_forecast_time(now: datetime) -> datetime:
    now = now.astimezone(timezone.utc)

    if now.hour >= 20:
        return now.replace(
            hour=12, minute=0, second=0, microsecond=0
        )

    if now.hour >= 8:
        return now.replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    return (now - timedelta(days=1)).replace(
        hour=12, minute=0, second=0, microsecond=0
    )


@app.timer_trigger(
    schedule="0 0 8,20 * * *",
    arg_name="timer",
    run_on_startup=False,
    use_monitor=True,
)
def ingest_meteo(timer: func.TimerRequest) -> None:

    if timer.past_due:
        logging.warning("Meteo ingestion timer is past due")

    forecast_time = get_forecast_time(datetime.now(timezone.utc))

    account_name = os.environ["ENERGY_STORAGE_ACCOUNT"]
    environment = os.getenv("APP_ENVIRONMENT", "local")

    credential = (
        ManagedIdentityCredential()
        if environment == "azure"
        else AzureCliCredential()
    )

    try:
        ecmwf_client = ECMWFClient()

        storage = MeteoStorage(
            account_name=account_name,
            credential=credential,
        )

        try:
            blob_name = ingest_forecast(
                forecast_time=forecast_time,
                ecmwf_client=ecmwf_client,
                storage=storage,
            )

            logging.info(f"Meteo ingestion successful: {blob_name}")

        finally:
            storage.client.close()

    finally:
        credential.close()

