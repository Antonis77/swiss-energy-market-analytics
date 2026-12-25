import numpy as np
import pandas as pd
import xarray as xr
from pathlib import Path

# Define coordinates
times = pd.date_range("2026-12-21", periods=4, freq="h")
latitudes = [46.5, 47.0, 47.5]
longitudes = [7.5, 8.0, 8.5, 9.0]

# Generate synthetic temperature values in Celsius
rng = np.random.default_rng(42)
values = rng.uniform(-5, 10, size=(4, 3, 4))

# Create a labelled multidimensional array
temperature = xr.DataArray(
    data=values,
    dims=["time", "latitude", "longitude"],
    coords={
        "time": times,
        "latitude": latitudes,
        "longitude": longitudes,
    },
    name="temperature",
    attrs={
        "units": "degC",
        "long_name": "2 metre air temperature",
    },
)

u10 = xr.DataArray(
    data=rng.uniform(-10, 10, size=(4, 3, 4)),
    dims=temperature.dims,
    coords=temperature.coords,
    name="u10",
    attrs={"units": "m/s", "long_name": "10m eastward wind"},
)

v10 = xr.DataArray(
    data=rng.uniform(-10, 10, size=(4, 3, 4)),
    dims=temperature.dims,
    coords=temperature.coords,
    name="v10",
    attrs={"units": "m/s", "long_name": "10m northward wind"},
)

#print(temperature)

# print("\nSelection by position:")
# print(temperature.isel(time=0, latitude=1, longitude=2))

# print("\nSelection by coordinates:")
# print(
#     temperature.sel(
#         time="2026-12-21T00:00:00",
#         latitude=47.0,
#         longitude=8.5,
#     )
# )

point_temperature = temperature.sel(
    latitude=47.0,
    longitude=8.5,
)

# print(point_temperature)

temperature_map = temperature.isel(time=0)

#print(temperature_map)

zurich_nearest = temperature.sel(
    latitude=47.3769,
    longitude=8.5417,
    method="nearest",
)

# print(zurich_nearest)

zurich_interpolated = temperature.interp(
    latitude=47.3769,
    longitude=8.5417,
    method="linear",
)

# print(zurich_interpolated)

region = temperature.sel(
    latitude=slice(47.0, 47.5),
    longitude=slice(8.0, 9.0),
)

# print(region)

spatial_mean = temperature.mean(
    dim=["latitude", "longitude"]
)

# print(f"spatial mean: {spatial_mean}")

temporal_mean = temperature.mean(dim="time")

# print(f"temporal mean: {temporal_mean}")

overall_mean = temperature.mean()

# print(f"overall mean: {overall_mean}")

# print(f"maximum temperature: {temperature.max(dim='time')}")
# print(f"minimum temperature: {temperature.min(dim='time')}")
# print(f"standard deviation: {temperature.std(dim='time')}")
# print(f"sum of temperatures: {temperature.sum(dim='time')}")

ds = xr.Dataset(
    {
        "temperature": temperature,
        "u10": u10,
        "v10": v10,
    },
    attrs={"source": "Synthetic meteorological data"},
)
#print(f"Dataset:\n{ds}")
# print(f"Dimensions: {ds.sizes}")
# print(f"Coordinates:\n{ds.coords}")
# print(f"Variables:\n{ds.data_vars}")
# print(f"Attributes: {ds.attrs}")

ds["wind_speed"] = np.sqrt(ds["u10"]**2 + ds["v10"]**2)

ds["wind_speed"].attrs = {
    "units": "m/s",
    "long_name": "10m wind speed",
}

# print(f"Updated dataset:\n{ds}")

ds["elevation"] = xr.DataArray(
    data=rng.uniform(400, 2000, size=(3, 4)),
    dims=["latitude", "longitude"],
    coords={
        "latitude": latitudes,
        "longitude": longitudes,
    },
    attrs={"units": "m"},
)

# #print(f"{ds}")

ds["temperature_sea_level"] = (
    ds["temperature"] + 0.0065 * ds["elevation"]
)

#print(f"{ds['temperature_sea_level']}")

a = xr.DataArray(
    [10, 20, 30],
    dims=["latitude"],
    coords={"latitude": [46.0, 46.5, 47.0]},
)

b = xr.DataArray(
    [1, 2, 3],
    dims=["latitude"],
    coords={"latitude": [46.5, 47.0, 47.5]},
)

# print(f"Addition:\n{a + b}")

freezing = ds["temperature"].where(ds["temperature"] < 0)

#print(f"Freezing temperatures:\n{freezing}")

positive_temperature = ds["temperature"].where(
    ds["temperature"] > 0,
    other=0,
)

#print(f"Positive temperatures:\n{positive_temperature}")

cold_windy = ds["temperature"].where(
    (ds["temperature"] < 0)
    & (ds["wind_speed"] > 5)
)

#print(f"Cold and windy conditions:\n{cold_windy}")

mountain_temperature = ds["temperature"].where(
    ds["elevation"] > 1000
)

#print(f"Mountain temperatures:\n{mountain_temperature}")

mountain_mean = mountain_temperature.mean(
    dim=["latitude", "longitude"],
    skipna=True,
)

#print(f"Mountain mean temperature:\n{mountain_mean}")

freezing_hours = (ds["temperature"] < 0).sum(dim="time")

freezing_hours.name = "freezing_hours"
freezing_hours.attrs = {
    "units": "h",
    "long_name": "Number of hours below freezing",
}

#print(f"Freezing hours:\n{freezing_hours}")

temperature_2h = ds["temperature"].resample(time="2h").mean()

#print(f"Two-hour mean temperature:\n{temperature_2h}")

ds_2h = ds.resample(time="2h").mean()

#print(f"Resampled dataset:\n{ds_2h}")

hourly_profile = ds["temperature"].groupby("time.hour").mean()

#print(f"Hourly temperature profile:\n{hourly_profile}")

ds["temperature"].groupby("time.month").mean()
#print(f"Monthly temperature profile:\n{ds['temperature'].groupby('time.month').mean()}")

ds["temperature"].groupby("time.dayofweek").mean()
#print(f"Weekly temperature profile:\n{ds['temperature'].groupby('time.dayofweek').mean()}")

ds["temperature"].groupby("time.season").mean()
#print(f"Seasonal temperature profile:\n{ds['temperature'].groupby('time.season').mean()}")

ds_temperature = ds[["temperature"]]
ds_wind = ds[["u10", "v10", "wind_speed"]]

ds_merged = xr.merge([ds_temperature, ds_wind])

#print(f"Merged dataset:\n{ds_merged}")
#print(f"original dataset:\n{ds}")

ds_first = ds.isel(time=slice(0, 2))
ds_second = ds.isel(time=slice(2, 4))

ds_combined = xr.concat(
    [ds_first, ds_second],
    dim="time",
    data_vars="minimal",
)

#print(f"First dataset dimensions: {ds_first.sizes}")
#print(f"Second dataset dimensions: {ds_second.sizes}")
#print(f"Combined dataset dimensions: {ds_combined.sizes}")
#print(f"Combined dataset:\n{ds_combined}")

df_temperature = ds["temperature"].to_dataframe()

#print(f"Temperature DataFrame:\n{df_temperature.head(10)}")
#print(f"Shape: {df_temperature.shape}")
#print(f"Index: {df_temperature.index.names}")

df_weather = ds.to_dataframe().reset_index()

#print(f"Weather DataFrame:\n{df_weather.head(10)}")
#print(f"Shape: {df_weather.shape}")

ds_restored = (
    df_weather
    .set_index(["time", "latitude", "longitude"])
    .to_xarray()
)

#print(f"Restored dataset:\n{ds_restored}")

output_path = Path("data/meteo/synthetic_weather.nc")
output_path.parent.mkdir(parents=True, exist_ok=True)

ds.to_netcdf(
    output_path,
    engine="netcdf4",
)

#print(f"File created: {output_path}")
#print(f"File size: {output_path.stat().st_size:,} bytes")

with xr.open_dataset(output_path, engine="netcdf4") as ds_loaded:
    print(f"Loaded dataset:\n{ds_loaded}")
    print(f"Global attributes: {ds_loaded.attrs}")
    print(f"Temperature attributes: {ds_loaded['temperature'].attrs}")
    print(f"Elevation dimensions: {ds_loaded['elevation'].dims}")
    print(f"Datasets equal: {ds.equals(ds_loaded)}")
    print(f"Datasets identical: {ds.identical(ds_loaded)}")