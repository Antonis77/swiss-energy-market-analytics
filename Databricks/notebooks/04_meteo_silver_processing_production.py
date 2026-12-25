# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Meteo Silver processing (production)
# MAGIC
# MAGIC Incremental batch processing of ECMWF IFS GRIB2 forecasts from the Bronze Unity Catalog volume into the Silver Delta table.
# MAGIC
# MAGIC - Input: `/Volumes/swiss_energy/bronze/meteo`
# MAGIC - Output: `swiss_energy.silver.meteo_forecasts`
# MAGIC - Control table: `swiss_energy.bronze.meteo_processing_log`
# MAGIC
# MAGIC The pipeline processes only new, changed or previously failed files. It preserves forecast initialization, lead time and valid time, extracts a Switzerland bounding box and upserts validated grid-point forecasts. The source files remain unchanged. ECMWF Open Data, CC BY 4.0.
# MAGIC
# MAGIC **Job configuration:** Use Databricks Serverless environment version 2 and configure the following Python dependencies in the Environment panel (also recorded in the IPYNB metadata):
# MAGIC
# MAGIC - `xarray==2024.3.0`
# MAGIC - `cfgrib==0.9.15.1`
# MAGIC - `eccodes==2.43.0`
# MAGIC
# MAGIC Environment version 2 was required in the development session to avoid the native OpenSSL FIPS self-test failure. No package installation or Python restart occurs inside this scheduled notebook. If importing the Python source file, configure the environment manually before the first run.
# MAGIC
# MAGIC Allow only one concurrent run and avoid running the development notebook at the same time. The Silver MERGE and processing-log MERGE are separate Delta transactions; the Silver upsert is idempotent when the source is unchanged.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports and configuration
# MAGIC
# MAGIC Load the required libraries, set the source and target paths, and use UTC timestamps. Print the installed library versions for job diagnostics.

# COMMAND ----------

from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
from importlib.metadata import version

import pandas as pd
import xarray as xr
import cfgrib
import eccodes

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    IntegerType, DoubleType, LongType
)
from delta.tables import DeltaTable

meteo_path = Path("/Volumes/swiss_energy/bronze/meteo")
table_name = "swiss_energy.silver.meteo_forecasts"
log_table_name = "swiss_energy.bronze.meteo_processing_log"

spark.conf.set("spark.sql.session.timeZone", "UTC")

for package in ["xarray", "cfgrib", "eccodes"]:
    print(f"{package}: {version(package)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver and processing-log schemas
# MAGIC
# MAGIC Define the existing schemas, the forecast business key and the meteorological value columns used to detect revisions.

# COMMAND ----------

meteo_schema = StructType([
    StructField("source", StringType(), False),
    StructField("model", StringType(), False),
    StructField("resolution", StringType(), False),
    StructField("forecast_time_utc", TimestampType(), False),
    StructField("valid_time_utc", TimestampType(), False),
    StructField("lead_time_hours", IntegerType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("temperature_c", DoubleType(), True),
    StructField("u10_ms", DoubleType(), True),
    StructField("v10_ms", DoubleType(), True),
    StructField("pressure_hpa", DoubleType(), True),
    StructField("solar_radiation_accumulated_jm2", DoubleType(), True),
    StructField("source_file", StringType(), False),
    StructField("processed_at_utc", TimestampType(), False)
])

business_key = [
    "source",
    "model",
    "resolution",
    "forecast_time_utc",
    "lead_time_hours",
    "latitude",
    "longitude"
]

meteo_columns = [
    "temperature_c",
    "u10_ms",
    "v10_ms",
    "pressure_hpa",
    "solar_radiation_accumulated_jm2"
]

log_schema = StructType([
    StructField("source_file", StringType(), False),
    StructField("file_size_bytes", LongType(), False),
    StructField("file_modified_at_utc", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("processed_at_utc", TimestampType(), False),
    StructField("row_count", LongType(), True),
    StructField("duration_seconds", DoubleType(), False),
    StructField("error_message", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. GRIB decoding and Xarray transformations
# MAGIC
# MAGIC Filter incompatible GRIB groups by level, select the Swiss bounding box, merge compatible coordinates and load the result before closing the underlying datasets. Convert Kelvin to Celsius and Pa to hPa; leave wind components and accumulated solar radiation in their original physical units.

# COMMAND ----------

def open_grib_dataset(
    file_path: Path,
    type_of_level: str,
    level: int | None = None
) -> xr.Dataset:

    filter_by_keys = {
        "typeOfLevel": type_of_level
    }

    if level is not None:
        filter_by_keys["level"] = level

    return xr.open_dataset(
        str(file_path),
        engine="cfgrib",
        backend_kwargs={
            "filter_by_keys": filter_by_keys,
            "indexpath": ""
        }
    )


def extract_swiss_region(
    ds: xr.Dataset,
    latitude: slice = slice(48.0, 45.5),
    longitude: slice = slice(5.5, 11.0)
) -> xr.Dataset:
    return ds.sel(
        latitude=latitude,
        longitude=longitude
    )


def transform_meteo_variables(ds: xr.Dataset) -> xr.Dataset:
    ds = ds.rename({
        "t2m": "temperature_c",
        "u10": "u10_ms",
        "v10": "v10_ms",
        "msl": "pressure_hpa",
        "ssrd": "solar_radiation_accumulated_jm2"
    })

    ds["temperature_c"] = ds["temperature_c"] - 273.15
    ds["pressure_hpa"] = ds["pressure_hpa"] / 100

    ds["temperature_c"].attrs["units"] = "degC"
    ds["pressure_hpa"].attrs["units"] = "hPa"

    return ds


def process_grib_file(file_path: Path) -> xr.Dataset:

    with (
        open_grib_dataset(file_path, "heightAboveGround", 2) as ds_temperature,
        open_grib_dataset(file_path, "heightAboveGround", 10) as ds_wind,
        open_grib_dataset(file_path, "meanSea") as ds_pressure,
        open_grib_dataset(file_path, "surface") as ds_solar
    ):

        ds_temperature = extract_swiss_region(ds_temperature)
        ds_wind = extract_swiss_region(ds_wind)
        ds_pressure = extract_swiss_region(ds_pressure)
        ds_solar = extract_swiss_region(ds_solar)

        ds_temperature = ds_temperature.rename(
            {"heightAboveGround": "temperature_height"}
        )

        ds_wind = ds_wind.rename(
            {"heightAboveGround": "wind_height"}
        )

        ds_meteo = xr.merge(
            [
                ds_temperature,
                ds_wind,
                ds_pressure,
                ds_solar
            ],
            join="exact",
            compat="no_conflicts"
        )

        ds_meteo = transform_meteo_variables(ds_meteo)

        ds_meteo.load()

    return ds_meteo

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tabular conversion
# MAGIC
# MAGIC Flatten the regional Xarray Dataset into pandas rows, derive forecast lead times, attach source metadata, normalize timestamps and create a Spark DataFrame using the explicit Silver schema.

# COMMAND ----------

def meteo_to_pandas(
    ds: xr.Dataset,
    file_path: Path
) -> pd.DataFrame:

    df = ds.to_dataframe().reset_index()

    df = df.rename(columns={
        "time": "forecast_time_utc",
        "valid_time": "valid_time_utc"
    })

    df["lead_time_hours"] = (
        df["step"].dt.total_seconds() / 3600
    ).astype(int)

    df["source"] = "ecmwf"
    df["model"] = "ifs"
    df["resolution"] = "0p25"
    df["source_file"] = file_path.name
    df["processed_at_utc"] = pd.Timestamp.now(tz="UTC")

    for column in [
        "forecast_time_utc",
        "valid_time_utc",
        "processed_at_utc"
    ]:
        df[column] = pd.to_datetime(df[column], utc=True)

    return df[meteo_schema.fieldNames()]

def meteo_to_spark(df: pd.DataFrame) -> DataFrame:

    return spark.createDataFrame(
        df,
        schema=meteo_schema
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Data validation
# MAGIC
# MAGIC Validate coordinate ranges, lead times, timestamp consistency, meteorological ranges and duplicated business keys before persisting data. These existing checks are intentionally preserved; they do not enforce full grid completeness or reject all NULL physical values.

# COMMAND ----------

validation_rules = {
    "invalid_latitude":
        ~F.col("latitude").between(45.5, 48.0),

    "invalid_longitude":
        ~F.col("longitude").between(5.5, 11.0),

    "invalid_lead_time":
        ~F.col("lead_time_hours").isin(list(range(0, 25, 3))),

    "inconsistent_valid_time":
        (
            F.col("valid_time_utc").cast("long")
            - F.col("forecast_time_utc").cast("long")
        ) != F.col("lead_time_hours") * 3600,

    "invalid_temperature":
        ~F.col("temperature_c").between(-60, 60),

    "invalid_u10":
        ~F.col("u10_ms").between(-100, 100),

    "invalid_v10":
        ~F.col("v10_ms").between(-100, 100),

    "invalid_pressure":
        ~F.col("pressure_hpa").between(850, 1100),

    "invalid_solar_radiation":
        (F.col("solar_radiation_accumulated_jm2") < 0)
        | F.isnan("solar_radiation_accumulated_jm2")
}


def validate_meteo(sdf: DataFrame) -> None:

    validation_results = sdf.agg(
        *[
            F.count(
                F.when(condition, 1)
            ).alias(rule_name)
            for rule_name, condition in validation_rules.items()
        ]
    ).first().asDict()

    failed_rules = {
        name: count
        for name, count in validation_results.items()
        if count > 0
    }

    # Count key groups that have more than one row.
    duplicate_count = (
        sdf.groupBy(*business_key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if failed_rules or duplicate_count > 0:
        raise ValueError(
            f"Meteo validation failed: "
            f"violations={failed_rules}, "
            f"duplicate_keys={duplicate_count}"
        )

    print(f"Meteo validation passed successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Initialize the Delta tables
# MAGIC
# MAGIC Create empty managed tables only when missing. Existing data is preserved; no schema migration or overwrite is attempted.

# COMMAND ----------

(
    spark.createDataFrame([], schema=meteo_schema)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(table_name)
)

(
    spark.createDataFrame([], schema=log_schema)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(log_table_name)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Silver MERGE and file-level workflow
# MAGIC
# MAGIC Match on the complete business key and update only when a meteorological value changes. The null-safe equality operator handles null comparisons. New keys are inserted; no records are deleted. Return the processed source row count for the control log.

# COMMAND ----------

merge_condition = " AND ".join(
    f"target.{column} = source.{column}"
    for column in business_key
)


update_condition = " OR ".join(
    f"NOT (target.{column} <=> source.{column})"
    for column in meteo_columns
)


def merge_meteo(sdf: DataFrame) -> None:

    delta_table = DeltaTable.forName(spark, table_name)

    (
        delta_table.alias("target")
        .merge(
            sdf.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll(
            condition=update_condition
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"Meteo MERGE completed successfully")


def process_meteo_forecast(file_path: Path) -> int:

    start = perf_counter()

    print(f"Processing: {file_path.name}")

    ds = process_grib_file(file_path)
    df = meteo_to_pandas(ds, file_path)
    sdf = meteo_to_spark(df)

    validate_meteo(sdf)
    merge_meteo(sdf)

    row_count = len(df)
    duration = perf_counter() - start

    print(f"Processed rows: {row_count}")
    print(f"Duration: {duration:.2f} seconds")

    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Incremental file discovery
# MAGIC
# MAGIC Use filename, size, last-modified timestamp and previous processing status to decide whether a file must be processed. An unavailable source directory fails the job rather than reporting zero files. A valid directory containing no pending files is a successful no-op.

# COMMAND ----------

def get_file_metadata(file_path: Path) -> dict:

    stats = file_path.stat()

    return {
        "source_file": file_path.name,
        "file_size_bytes": stats.st_size,
        "file_modified_at_utc": datetime.fromtimestamp(
            stats.st_mtime,
            tz=timezone.utc
        )
    }


def get_processing_state() -> dict:

    records = spark.table(log_table_name).collect()

    return {
        row["source_file"]: row.asDict()
        for row in records
    }


def requires_processing(
    metadata: dict,
    processing_state: dict
) -> bool:

    previous = processing_state.get(metadata["source_file"])

    if previous is None:
        return True

    if previous["status"] != "SUCCESS":
        return True

    if previous["file_size_bytes"] != metadata["file_size_bytes"]:
        return True

    previous_modified = pd.to_datetime(
        previous["file_modified_at_utc"],
        utc=True
    )

    current_modified = pd.to_datetime(
        metadata["file_modified_at_utc"],
        utc=True
    )

    if previous_modified != current_modified:
        return True

    return False


def discover_pending_files(directory: Path) -> list[Path]:

    if not directory.is_dir():
        raise FileNotFoundError(f"Bronze meteo directory unavailable: {directory}")

    processing_state = get_processing_state()

    pending_files = []

    for file_path in sorted(directory.iterdir()):

        if not file_path.name.endswith(".grib2") or not file_path.is_file():
            continue

        metadata = get_file_metadata(file_path)

        if requires_processing(metadata, processing_state):
            pending_files.append(file_path)

    return pending_files

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Processing-log upsert
# MAGIC
# MAGIC Store SUCCESS or FAILED with the file metadata, duration and source row count or error message. A failed file remains eligible for retry. The log contains the latest status per filename, not an append-only audit history.

# COMMAND ----------

def register_processing_result(
    metadata: dict,
    status: str,
    duration_seconds: float,
    row_count: int | None = None,
    error_message: str | None = None
) -> None:

    record = {
        **metadata,
        "status": status,
        "processed_at_utc": datetime.now(timezone.utc),
        "row_count": row_count,
        "duration_seconds": duration_seconds,
        "error_message": error_message
    }

    sdf_log = spark.createDataFrame(
        [record],
        schema=log_schema
    )

    delta_log = DeltaTable.forName(spark, log_table_name)

    (
        delta_log.alias("target")
        .merge(
            sdf_log.alias("source"),
            "target.source_file = source.source_file"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Incremental batch execution
# MAGIC
# MAGIC Process pending files, continue after individual file failures and record each outcome. If any file fails, raise an exception after the batch so Lakeflow marks the run as failed. A failed log write is not suppressed.

# COMMAND ----------

def run_meteo_pipeline(directory: Path) -> None:

    pending_files = discover_pending_files(directory)

    print(f"Pending files: {len(pending_files)}")

    failed_files = []

    for file_path in pending_files:

        start = perf_counter()
        metadata = get_file_metadata(file_path)

        try:
            row_count = process_meteo_forecast(file_path)

        except Exception as exc:
            register_processing_result(
                metadata=metadata,
                status="FAILED",
                duration_seconds=perf_counter() - start,
                error_message=str(exc)
            )

            failed_files.append(file_path.name)

            print(f"Processing failed: {file_path.name}: {exc}")

        else:
            register_processing_result(
                metadata=metadata,
                status="SUCCESS",
                duration_seconds=perf_counter() - start,
                row_count=row_count
            )

    print(f"Successful files: {len(pending_files) - len(failed_files)}")
    print(f"Failed files: {len(failed_files)}")

    if failed_files:
        raise RuntimeError(f"Failed files: {failed_files}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Run the pipeline
# MAGIC
# MAGIC Execute the scheduled workflow. If all files are already processed and unchanged, the run finishes successfully with zero pending files.

# COMMAND ----------

run_meteo_pipeline(meteo_path)