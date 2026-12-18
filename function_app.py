import logging
from time import perf_counter

import azure.functions as func
import pandas as pd

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.ingestion import collect_measurements
from swiss_energy_market_analytics.eventhub_producer import EventHubProducer
from azure.identity import AzureCliCredential, ManagedIdentityCredential
from swiss_energy_market_analytics.config import APP_ENVIRONMENT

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

