import logging
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from .ecmwf_client import ECMWFClient
from .storage import MeteoStorage

logger = logging.getLogger(__name__)


def ingest_forecast(
    forecast_time: datetime,
    ecmwf_client: ECMWFClient,
    storage: MeteoStorage,
) -> str:

    start = perf_counter()

    logger.info(f"Starting meteo ingestion: {forecast_time}")

    filename = ecmwf_client.get_filename(forecast_time)

    if storage.exists(filename):
        blob_name = f"{storage.PREFIX}/{filename}"

        logger.info(f"Forecast already ingested: {blob_name}")

        return blob_name

    with TemporaryDirectory() as temp_dir:

        file_path = ecmwf_client.download(
            forecast_time=forecast_time,
            output_dir=Path(temp_dir),
        )

        blob_name = storage.upload(file_path)

    duration = perf_counter() - start

    logger.info(
        f"Meteo ingestion completed: {blob_name}, "
        f"duration={duration:.2f}s"
    )

    return blob_name