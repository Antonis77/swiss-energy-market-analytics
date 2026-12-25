import logging
from pathlib import Path

from swiss_energy_market_analytics.meteo.storage import MeteoStorage

logging.basicConfig(level=logging.INFO)
logging.getLogger("azure").setLevel(logging.WARNING)

storage = MeteoStorage(
    account_name="stswissenergydev"
)

file_path = Path(
    "data/meteo/raw/ecmwf/ifs_0p25_20261223_0000.grib2"
)

blob_name = storage.upload(file_path)

print(f"Blob name: {blob_name}")