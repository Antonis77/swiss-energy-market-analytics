from pathlib import Path

from ecmwf.opendata import Client

output_dir = Path("data/meteo/raw/ecmwf")
output_dir.mkdir(parents=True, exist_ok=True)

client = Client(
    source="azure",
    model="ifs",
    resol="0p25",
)

temporary_path = output_dir / "download.grib2"

result = client.retrieve(
    type="fc",
    time=12,
    step=list(range(0, 25, 3)),
    param=[
        "2t",
        "10u",
        "10v",
        "msl",
        "ssrd",
    ],
    target=str(temporary_path),
)

forecast_time = result.datetime

output_path = output_dir / (
    f"ifs_0p25_{forecast_time:%Y%m%d_%H%M}.grib2"
)

temporary_path.replace(output_path)

print(f"Forecast initialization: {forecast_time}")
print(f"File created: {output_path}")
print(f"File size: {output_path.stat().st_size / 1024**2:.2f} MB")