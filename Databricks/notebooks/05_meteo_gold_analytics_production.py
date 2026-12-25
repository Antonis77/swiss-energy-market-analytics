# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Meteo Gold analytics (production)
# MAGIC
# MAGIC Generate the latest ECMWF IFS temperature, wind speed and solar irradiance contour maps from the validated Silver Delta table.
# MAGIC
# MAGIC - Source: `swiss_energy.silver.meteo_forecasts`.
# MAGIC - Output: `/Volumes/swiss_energy/gold/meteo_maps` (existing external volume).
# MAGIC - Expected output: 26 PNGs covering lead times 0–24 hours at three-hour intervals; solar irradiance is omitted at lead time zero.
# MAGIC - Each forecast replaces the previous maps using consistent filenames. No Gold Delta table is created.
# MAGIC - Forecast data: ECMWF Open Data (CC BY 4.0). International borders: Natural Earth.
# MAGIC
# MAGIC **Environment:** Use Databricks Serverless environment version **6**, as in the successful Gold development notebook. Configure `xarray==2024.3.0` and `cartopy==0.23.0` in the Environment panel; these dependencies are also recorded in the IPYNB metadata. The Python source export requires manual environment configuration. Cartopy may download Natural Earth boundary data on first use.
# MAGIC
# MAGIC **Job:** Run after the meteo Silver task succeeds, with one concurrent job run. All maps are rendered locally before any existing output is replaced. Publishing the individual PNGs is not a single atomic transaction; a storage failure during publishing can still leave mixed versions. No public publishing is configured.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports and configuration
# MAGIC
# MAGIC Import all dependencies explicitly so the notebook works in a fresh job session. Use a non-interactive Matplotlib backend and work with UTC timestamps.

# COMMAND ----------

from pathlib import Path
from tempfile import TemporaryDirectory
from shutil import copyfile

import numpy as np
import pandas as pd
import xarray as xr
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import cartopy.crs as ccrs
import cartopy.feature as cfeature

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

silver_table = "swiss_energy.silver.meteo_forecasts"
maps_path = Path("/Volumes/swiss_energy/gold/meteo_maps")

expected_lead_times = list(range(0, 25, 3))
expected_latitudes = np.arange(45.5, 48.0 + 0.25, 0.25)
expected_longitudes = np.arange(5.5, 11.0 + 0.25, 0.25)
expected_rows = (
    len(expected_lead_times)
    * len(expected_latitudes)
    * len(expected_longitudes)
)

if not maps_path.is_dir():
    raise FileNotFoundError(f"Gold maps volume is unavailable: {maps_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Select latest ECMWF forecast
# MAGIC
# MAGIC Restrict the source to the expected model and resolution, then select the most recent forecast initialization. A missing forecast fails the job without touching existing maps.

# COMMAND ----------

silver_df = (
    spark.table(silver_table)
    .filter(
        (F.col("source") == "ecmwf")
        & (F.col("model") == "ifs")
        & (F.col("resolution") == "0p25")
    )
)

latest_forecast = (
    silver_df
    .agg(F.max("forecast_time_utc").alias("latest_forecast"))
    .first()["latest_forecast"]
)

if latest_forecast is None:
    raise ValueError("No ECMWF IFS forecast found in Silver")

latest_df = silver_df.filter(
    F.col("forecast_time_utc") == latest_forecast
)

print(f"Latest forecast initialization (UTC): {latest_forecast}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Derive wind speed and solar irradiance
# MAGIC
# MAGIC Wind speed is the magnitude of the 10 m U/V vector. Solar energy accumulated from initialization is differenced across consecutive three-hour lead times and divided by 10,800 seconds. The result is the mean downward shortwave irradiance over the preceding interval; at lead zero there is no preceding interval.

# COMMAND ----------

meteo_df = latest_df.withColumn(
    "wind_speed_ms",
    F.sqrt(F.col("u10_ms") ** 2 + F.col("v10_ms") ** 2)
)

solar_window = (
    Window
    .partitionBy(
        "source",
        "model",
        "resolution",
        "forecast_time_utc",
        "latitude",
        "longitude"
    )
    .orderBy("lead_time_hours")
)

radiation_difference = (
    F.col("solar_radiation_accumulated_jm2")
    - F.col("previous_radiation_jm2")
)

meteo_df = (
    meteo_df
    .withColumn(
        "previous_radiation_jm2",
        F.lag("solar_radiation_accumulated_jm2").over(solar_window)
    )
    .withColumn(
        "previous_lead_time",
        F.lag("lead_time_hours").over(solar_window)
    )
    .withColumn(
        "solar_irradiance_wm2",
        F.when(
            (F.col("lead_time_hours") - F.col("previous_lead_time") == 3)
            & (radiation_difference >= -43200)
            & ~F.isnan(radiation_difference),
            F.greatest(radiation_difference, F.lit(0.0)) / 10800
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate and reconstruct the Xarray grid
# MAGIC
# MAGIC Collect the small latest forecast to pandas. Require exactly the expected grid and lead times, with no duplicate keys and consistent valid times. Reject missing or non-finite required map values (solar at lead zero is intentionally absent). Use the actual valid timestamps from Silver as a one-dimensional Xarray coordinate.

# COMMAND ----------

meteo_pd = meteo_df.select(
    "lead_time_hours",
    "latitude",
    "longitude",
    "valid_time_utc",
    "temperature_c",
    "wind_speed_ms",
    "solar_irradiance_wm2"
).toPandas()

grid_keys = ["lead_time_hours", "latitude", "longitude"]

expected_index = pd.MultiIndex.from_product(
    [expected_lead_times, expected_latitudes, expected_longitudes],
    names=grid_keys
)

actual_index = pd.MultiIndex.from_frame(meteo_pd[grid_keys])

if (
    len(meteo_pd) != expected_rows
    or not actual_index.is_unique
    or not expected_index.difference(actual_index).empty
    or not actual_index.difference(expected_index).empty
):
    raise ValueError(
        f"Incomplete or invalid forecast grid: "
        f"expected {expected_rows} rows, got {len(meteo_pd)}"
    )

meteo_pd["valid_time_utc"] = pd.to_datetime(
    meteo_pd["valid_time_utc"], utc=True
)

expected_valid_time = (
    pd.to_datetime(latest_forecast, utc=True)
    + pd.to_timedelta(meteo_pd["lead_time_hours"], unit="h")
)

if not (meteo_pd["valid_time_utc"] == expected_valid_time).all():
    raise ValueError("Forecast valid times are inconsistent")

for variable in ["temperature_c", "wind_speed_ms", "solar_irradiance_wm2"]:
    values = meteo_pd
    if variable == "solar_irradiance_wm2":
        values = values[values["lead_time_hours"] > 0]
    if not np.isfinite(values[variable].to_numpy(dtype=float)).all():
        raise ValueError(f"Missing or non-finite values in {variable}")

valid_times = (
    meteo_pd[["lead_time_hours", "valid_time_utc"]]
    .drop_duplicates()
    .set_index("lead_time_hours")
    .loc[expected_lead_times, "valid_time_utc"]
    .dt.tz_localize(None)
    .to_numpy(dtype="datetime64[ns]")
)

ds_meteo = (
    meteo_pd
    .drop(columns="valid_time_utc")
    .set_index(grid_keys)
    .sort_index()
    .to_xarray()
    .assign_coords(valid_time=("lead_time_hours", valid_times))
)

print(f"Validated grid: {dict(ds_meteo.sizes)}")
print(f"Forecast rows: {len(meteo_pd)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Define contour plotting function
# MAGIC
# MAGIC Use the same map extent, political boundaries, titles and colour maps as the development notebook. Return the figure rather than displaying it, so the automated job can save it to disk.

# COMMAND ----------

def plot_meteo(
    ds,
    variable,
    lead_time,
    title,
    unit,
    cmap
):
    data = ds[variable].sel(lead_time_hours=lead_time)
    valid_time = pd.Timestamp(data.valid_time.values)

    fig, ax = plt.subplots(
        figsize=(12, 7),
        subplot_kw={"projection": ccrs.PlateCarree()}
    )

    data.plot.contourf(
        ax=ax,
        x="longitude",
        y="latitude",
        transform=ccrs.PlateCarree(),
        levels=20,
        cmap=cmap,
        cbar_kwargs={"label": unit}
    )

    ax.add_feature(
        cfeature.BORDERS.with_scale("10m"),
        edgecolor="black",
        linewidth=1.2
    )

    ax.set_extent(
        [5.5, 11.0, 45.5, 48.0],
        crs=ccrs.PlateCarree()
    )

    ax.set_title(
        f"{title}\n"
        f"{valid_time:%d %b %Y, %H:%M} UTC | Lead time: +{lead_time}h",
        fontsize=13,
        fontweight="bold"
    )

    return fig

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Render and publish all 26 maps
# MAGIC
# MAGIC First generate every PNG in a temporary directory. Only after all plots render successfully, copy the complete set to the existing Gold volume using the same filenames as before. Close figures after each render to release memory. No new Azure resources or Unity Catalog volumes are created.

# COMMAND ----------

plot_specs = [
    ("temperature_c", "2 m Temperature Forecast", "°C", "coolwarm"),
    ("wind_speed_ms", "10 m Wind Speed Forecast", "m/s", "viridis"),
    ("solar_irradiance_wm2", "Solar Irradiance — 3-hour Mean", "W/m²", "YlOrRd")
]

expected_map_names = [
    f"{variable}_{lead_time:02d}h.png"
    for variable, _, _, _ in plot_specs
    for lead_time in expected_lead_times
    if not (variable == "solar_irradiance_wm2" and lead_time == 0)
]

with TemporaryDirectory(prefix="meteo_maps_") as temp_dir:
    staging_path = Path(temp_dir)

    for variable, title, unit, cmap in plot_specs:
        for lead_time in expected_lead_times:

            if variable == "solar_irradiance_wm2" and lead_time == 0:
                continue

            fig = plot_meteo(
                ds_meteo, variable, lead_time, title, unit, cmap
            )
            filename = f"{variable}_{lead_time:02d}h.png"

            try:
                fig.savefig(
                    staging_path / filename,
                    dpi=150,
                    bbox_inches="tight"
                )
            finally:
                plt.close(fig)

    # Check the entire forecast has rendered before overwriting existing maps.
    for filename in expected_map_names:
        staged_file = staging_path / filename
        if not staged_file.is_file() or staged_file.stat().st_size == 0:
            raise RuntimeError(f"Map rendering failed: {filename}")

    for filename in expected_map_names:
        copyfile(staging_path / filename, maps_path / filename)
        print(f"Saved: {filename}")

# Confirm each expected file exists and is non-empty.
for filename in expected_map_names:
    output_file = maps_path / filename
    if not output_file.is_file() or output_file.stat().st_size == 0:
        raise RuntimeError(f"Map publication failed: {filename}")

print(f"Total maps published: {len(expected_map_names)}")
print(f"Forecast initialization (UTC): {latest_forecast}")