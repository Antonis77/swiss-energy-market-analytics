import logging
from datetime import datetime, timezone
from pathlib import Path

from ecmwf.opendata import Client

logger = logging.getLogger(__name__)


class ECMWFClient:

    MODEL = "ifs"
    RESOLUTION = "0p25"
    PARAMETERS = ("2t", "10u", "10v", "msl", "ssrd")
    STEPS = tuple(range(0, 25, 3))

    def __init__(self, source: str = "azure"):
        self.client = Client(
            source=source,
            model=self.MODEL,
            resol=self.RESOLUTION,
            maximum_retries=3,
            retry_after=30,
            use_server_retry_after=False,
        )

    def download(
        self,
        forecast_time: datetime,
        output_dir: Path,
    ) -> Path:

        self._validate_forecast_time(forecast_time)

        forecast_time = forecast_time.astimezone(timezone.utc)

        output_dir.mkdir(parents=True, exist_ok=True)

        filename = self.get_filename(forecast_time)

        output_path = output_dir / filename

        if output_path.exists() and output_path.stat().st_size > 0:
            logger.info(f"Forecast already exists: {output_path}")
            return output_path

        temporary_path = output_path.with_suffix(".part")

        logger.info(f"Downloading forecast: {forecast_time}")

        try:
            self.client.retrieve(
                date=forecast_time.strftime("%Y%m%d"),
                time=forecast_time.hour,
                type="fc",
                step=list(self.STEPS),
                param=list(self.PARAMETERS),
                target=str(temporary_path),
            )

            if temporary_path.stat().st_size == 0:
                raise RuntimeError("Downloaded GRIB file is empty")

            temporary_path.replace(output_path)

        except Exception:
            temporary_path.unlink(missing_ok=True)

            logger.exception(
                f"Forecast download failed: {forecast_time}"
            )

            raise

        logger.info(
            f"Forecast downloaded: {output_path}, "
            f"size={output_path.stat().st_size / 1024**2:.2f} MiB"
        )

        return output_path

    def get_filename(self, forecast_time: datetime) -> str:
        self._validate_forecast_time(forecast_time)
        forecast_time = forecast_time.astimezone(timezone.utc)

        return (
            f"{self.MODEL}_{self.RESOLUTION}_"
            f"{forecast_time:%Y%m%d_%H%M}.grib2"
        )

    @staticmethod
    def _validate_forecast_time(forecast_time: datetime) -> None:

        if forecast_time.utcoffset() is None:
            raise ValueError("Forecast time must be timezone-aware")

        forecast_time = forecast_time.astimezone(timezone.utc)

        if (
            forecast_time.hour not in (0, 12)
            or forecast_time.minute != 0
            or forecast_time.second != 0
            or forecast_time.microsecond != 0
        ):
            raise ValueError("Forecast time must be 00 or 12 UTC")