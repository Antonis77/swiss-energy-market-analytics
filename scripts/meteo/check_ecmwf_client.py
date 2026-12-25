import logging
from datetime import datetime, timezone
from pathlib import Path

from swiss_energy_market_analytics.meteo.ecmwf_client import ECMWFClient


logging.basicConfig(level=logging.INFO)

client = ECMWFClient()

forecast_time = datetime(
    2026, 12, 23, 0, tzinfo=timezone.utc
)

output_path = client.download(
    forecast_time=forecast_time,
    output_dir=Path("data/meteo/raw/ecmwf"),
)

print(f"File: {output_path}")
print(f"Size: {output_path.stat().st_size / 1024**2:.2f} MiB")