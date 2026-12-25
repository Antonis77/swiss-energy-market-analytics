from pathlib import Path
import xarray as xr
import numpy as np

file_path = Path("data/meteo/ecmwf_sample.grib2")

ds_temperature = xr.open_dataset(
    file_path,
    engine="cfgrib",
    backend_kwargs={
        "filter_by_keys": {
            "typeOfLevel": "heightAboveGround",
            "level": 2,
        },
        "indexpath": "",
    },
)

ds_wind = xr.open_dataset(
    file_path,
    engine="cfgrib",
    backend_kwargs={
        "filter_by_keys": {
            "typeOfLevel": "heightAboveGround",
            "level": 10,
        },
        "indexpath": "",
    },
)

ds_pressure = xr.open_dataset(
    file_path,
    engine="cfgrib",
    backend_kwargs={
        "filter_by_keys": {
            "typeOfLevel": "meanSea",
        },
        "indexpath": "",
    },
)

ds_temperature = ds_temperature.rename(
    {"heightAboveGround": "height_temperature"}
)

ds_wind = ds_wind.rename(
    {"heightAboveGround": "height_wind"}
)

ds = xr.merge(
    [ds_temperature, ds_wind, ds_pressure],
    join="exact",
    compat="no_conflicts",
)

print(f"\nCombined dataset:\n{ds}")

ds_swiss = ds.sel(
    latitude=slice(48.0, 45.5),
    longitude=slice(5.5, 11.0),
)

print(f"Swiss dataset:\n{ds_swiss}")
print(f"\nOriginal dimensions: {dict(ds.sizes)}")
print(f"Regional dimensions: {dict(ds_swiss.sizes)}")

ds_swiss["temperature_c"] = ds_swiss["t2m"] - 273.15

ds_swiss["temperature_c"].attrs = {
    "units": "degC",
    "long_name": "2 metre air temperature",
}



ds_swiss["wind_speed"] = np.sqrt(
    ds_swiss["u10"] ** 2 + ds_swiss["v10"] ** 2
)

ds_swiss["wind_speed"].attrs = {
    "units": "m/s",
    "long_name": "10 metre wind speed",
}

ds_swiss["wind_direction"] = (
    180 + np.degrees(
        np.arctan2(ds_swiss["u10"], ds_swiss["v10"])
    )
) % 360

ds_swiss["wind_direction"] = ds_swiss["wind_direction"].where(
    ds_swiss["wind_speed"] > 0
)

ds_swiss["wind_direction"].attrs = {
    "units": "degree",
    "long_name": "10 metre meteorological wind direction",
}

print(f"{ds_swiss}")

for variable in [
    "temperature_c",
    "pressure_hpa",
    "wind_speed",
    "wind_direction",
]:
    da = ds_swiss[variable]

    print(
        f"{variable}: "
        f"min={da.min().item():.2f}, "
        f"max={da.max().item():.2f}, "
        f"mean={da.mean().item():.2f}"
    )