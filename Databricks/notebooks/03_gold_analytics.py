# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Swiss Energy Market Analytics
# MAGIC
# MAGIC Transform validated Silver measurements into dimensional
# MAGIC fact tables, shared dimensions and analytical datasets
# MAGIC for Power BI reporting.
# MAGIC
# MAGIC The Gold layer uses batch processing to ensure that
# MAGIC historical measurement revisions are reflected in the
# MAGIC analytical datasets.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

silver_df = spark.table("swiss_energy.silver.measurements")

monitoring_window_hours = 24
run_timestamp_utc = datetime.now(timezone.utc)

if silver_df.limit(1).count() == 0:
    raise RuntimeError("Silver measurements are empty; refusing Gold refresh")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production type dimension
# MAGIC
# MAGIC Create a reference table mapping ENTSO-E production type
# MAGIC codes to human-readable technology names, energy source
# MAGIC categories and renewable energy classifications.
# MAGIC
# MAGIC This dimension supports filtering, grouping and labelling
# MAGIC of electricity generation measurements in Power BI.

# COMMAND ----------

production_types = [
    ("B10", "Hydro Pumped Storage", "Hydro", None),
    ("B11", "Hydro Run-of-river", "Hydro", True),
    ("B12", "Hydro Water Reservoir", "Hydro", True),
    ("B14", "Nuclear", "Nuclear", False),
    ("B16", "Solar", "Solar", True),
    ("B19", "Wind Onshore", "Wind", True)
]

production_type_schema = StructType([
    StructField("production_type", StringType(), False),
    StructField("production_name", StringType(), False),
    StructField("energy_category", StringType(), False),
    StructField("is_renewable", BooleanType(), True)
])

dim_production_type_df = spark.createDataFrame(
    production_types,
    schema=production_type_schema
)

# COMMAND ----------

(
    dim_production_type_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.dim_production_type")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Country dimension
# MAGIC
# MAGIC Create a geographical reference table containing Switzerland
# MAGIC and its neighbouring countries.
# MAGIC
# MAGIC The dimension provides country codes, names and geographical
# MAGIC coordinates for Power BI maps and cross-border electricity
# MAGIC flow analysis.
# MAGIC
# MAGIC Coordinates are approximate country reference points, not interconnectors.

# COMMAND ----------

countries = [
    ("CH", "Switzerland", 46.82, 8.23),
    ("FR", "France", 46.60, 2.21),
    ("DE", "Germany", 51.17, 10.45),
    ("AT", "Austria", 47.52, 14.55),
    ("IT", "Italy", 41.87, 12.57),
    ("LI", "Liechtenstein", 47.16, 9.55)
]

country_schema = StructType([
    StructField("country_code", StringType(), False),
    StructField("country_name", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False)
])

dim_country_df = spark.createDataFrame(
    countries,
    schema=country_schema
)

(
    dim_country_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.dim_country")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Datetime dimension
# MAGIC
# MAGIC Generate a continuous hourly time dimension covering the
# MAGIC measurement period available in Silver.
# MAGIC
# MAGIC UTC timestamps serve as unique keys, while Swiss local
# MAGIC timestamps and calendar attributes support time-based
# MAGIC filtering and aggregation in Power BI.
# MAGIC
# MAGIC Timezone conversion accounts for daylight saving transitions.

# COMMAND ----------

date_bounds_df = silver_df.agg(
    F.min("interval_start_utc").alias("start_utc"),
    F.max("interval_start_utc").alias("end_utc")
)

datetime_df = date_bounds_df.select(
    F.explode(
        F.sequence(
            F.col("start_utc"),
            F.col("end_utc"),
            F.expr("INTERVAL 1 HOUR")
        )
    ).alias("datetime_utc")
)

# COMMAND ----------

dim_datetime_df = (
    datetime_df
    .withColumn(
        "datetime_local",
        F.from_utc_timestamp("datetime_utc", "Europe/Zurich")
    )
    .withColumn("date_local", F.to_date("datetime_local"))
    .withColumn("year", F.year("datetime_local"))
    .withColumn("quarter", F.quarter("datetime_local"))
    .withColumn("month", F.month("datetime_local"))
    .withColumn("month_name", F.date_format("datetime_local", "MMMM"))
    .withColumn("day", F.dayofmonth("datetime_local"))
    .withColumn("day_name", F.date_format("datetime_local", "EEEE"))
    .withColumn("hour", F.hour("datetime_local"))
    .withColumn("is_weekend", F.dayofweek("datetime_local").isin(1, 7))
)

# COMMAND ----------

(
    dim_datetime_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.dim_datetime")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Electricity generation fact table
# MAGIC
# MAGIC Extract electricity generation measurements from Silver
# MAGIC and prepare a fact table at hourly, country and production
# MAGIC technology granularity.
# MAGIC
# MAGIC The table references the datetime, country and production
# MAGIC type dimensions and provides power (MW) and energy (MWh)
# MAGIC measurements for analytical reporting.

# COMMAND ----------

fact_generation_df = (
    silver_df
    .filter(F.col("dataset") == "actual_generation")
    .select(
        F.col("interval_start_utc").alias("datetime_utc"),
        F.col("country").alias("country_code"),
        F.col("production_type"),
        F.col("value_mw").alias("generation_mw"),
        F.col("resolution_minutes")
    )
    .withColumn(
        "generation_mwh",
        F.col("generation_mw") * F.col("resolution_minutes") / 60
    )
)

# COMMAND ----------

(
    fact_generation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.fact_generation")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Electricity load fact table
# MAGIC
# MAGIC Extract electricity load measurements from Silver.
# MAGIC
# MAGIC The fact table contains hourly electricity demand per
# MAGIC country, expressed as average power (MW) and consumed
# MAGIC energy (MWh).
# MAGIC
# MAGIC The table references the datetime and country dimensions.

# COMMAND ----------

fact_load_df = (
    silver_df
    .filter(F.col("dataset") == "actual_load")
    .select(
        F.col("interval_start_utc").alias("datetime_utc"),
        F.col("country").alias("country_code"),
        F.col("value_mw").alias("load_mw"),
        F.col("resolution_minutes")
    )
    .withColumn(
        "load_mwh",
        F.col("load_mw") * F.col("resolution_minutes") / 60
    )
)

# COMMAND ----------

(
    fact_load_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.fact_load")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cross-border electricity flow fact table
# MAGIC
# MAGIC Extract physical electricity flow measurements from Silver.
# MAGIC
# MAGIC The fact table contains hourly electricity flows between
# MAGIC origin and destination countries, expressed in MW and MWh.
# MAGIC
# MAGIC The table references the datetime dimension and uses the
# MAGIC country dimension in two roles: origin and destination.

# COMMAND ----------

fact_cross_border_df = (
    silver_df
    .filter(F.col("dataset") == "physical_flow")
    .select(
        F.col("interval_start_utc").alias("datetime_utc"),
        F.col("country_from"),
        F.col("country_to"),
        F.col("value_mw").alias("flow_mw"),
        F.col("resolution_minutes")
    )
    .withColumn(
        "flow_mwh",
        F.col("flow_mw") * F.col("resolution_minutes") / 60
    )
)

# COMMAND ----------

(
    fact_cross_border_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.fact_cross_border")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Latest energy snapshot
# MAGIC
# MAGIC Identify the most recent hourly interval for which all
# MAGIC expected measurement series are available.
# MAGIC
# MAGIC This ensures that the live energy monitoring dashboard
# MAGIC displays temporally consistent measurements.

# COMMAND ----------

expected_series = [
    ("actual_load", None, None, None),
    ("actual_generation", "B10", None, None),
    ("actual_generation", "B11", None, None),
    ("actual_generation", "B12", None, None),
    ("actual_generation", "B14", None, None),
    ("actual_generation", "B16", None, None),
    ("actual_generation", "B19", None, None),
    ("physical_flow", None, "FR", "CH")
]

series_columns = [
    "dataset",
    "production_type",
    "country_from",
    "country_to"
]

expected_series_df = spark.createDataFrame(
    expected_series,
    series_columns
)

# COMMAND ----------

expected_series_count = len(expected_series)

join_condition = (
    (F.col("s.dataset") == F.col("e.dataset"))
    & F.col("s.production_type").eqNullSafe(F.col("e.production_type"))
    & F.col("s.country_from").eqNullSafe(F.col("e.country_from"))
    & F.col("s.country_to").eqNullSafe(F.col("e.country_to"))
)

expected_measurements_df = (
    silver_df
    .filter(
        (F.col("country") == "CH")
        & (F.col("resolution_minutes") == 60)
    )
    .alias("s")
    .join(
        expected_series_df.alias("e"),
        join_condition,
        "inner"
    )
    .select("s.*")
)

interval_completeness_df = (
    expected_measurements_df
    .groupBy("interval_start_utc")
    .agg(
        F.countDistinct(
            F.struct(*series_columns)
        ).alias("available_series")
    )
)

latest_complete_interval_df = (
    interval_completeness_df
    .filter(F.col("available_series") == expected_series_count)
    .agg(
        F.max("interval_start_utc").alias("latest_complete_interval")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Construct the latest complete snapshot
# MAGIC
# MAGIC Select all expected measurements belonging to the latest
# MAGIC complete hourly interval.
# MAGIC
# MAGIC Include measurement timestamps, power values, ingestion
# MAGIC timestamps and data freshness for live dashboard reporting.

# COMMAND ----------

latest_energy_snapshot_df = (
    expected_measurements_df
    .join(
        latest_complete_interval_df,
        F.col("interval_start_utc") == F.col("latest_complete_interval"),
        "inner"
    )
    .select(
        F.col("interval_start_utc").alias("datetime_utc"),
        "interval_end_utc",
        "dataset",
        F.col("country").alias("country_code"),
        "production_type",
        "country_from",
        "country_to",
        "value_mw",
        "ingested_at_utc"
    )
    .withColumn(
        "snapshot_created_at_utc",
        F.lit(run_timestamp_utc).cast("timestamp")
    )
    .withColumn(
        "data_age_minutes",
        (
            F.unix_timestamp("snapshot_created_at_utc")
            - F.unix_timestamp("interval_end_utc")
        ) / 60
    )
)

# COMMAND ----------

(
    latest_energy_snapshot_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.latest_energy_snapshot")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality metrics
# MAGIC
# MAGIC Calculate data completeness, freshness, duplicate events
# MAGIC and measurement revisions for each expected measurement
# MAGIC series.
# MAGIC
# MAGIC Use a rolling 24-hour monitoring window and combine
# MAGIC validated Silver measurements with Bronze ingestion history.

# COMMAND ----------

monitoring_window_df = (
    spark.range(1)
    .select(
        F.lit(run_timestamp_utc).cast("timestamp").alias("evaluated_at_utc")
    )
    .withColumn(
        "window_end_utc",
        F.date_trunc("hour", F.col("evaluated_at_utc"))
    )
    .withColumn(
        "window_start_utc",
        F.col("window_end_utc")
        - F.expr(f"INTERVAL {monitoring_window_hours} HOURS")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Measurement completeness and freshness
# MAGIC
# MAGIC Calculate the number of available and missing hourly
# MAGIC measurements for each expected series within the
# MAGIC monitoring window.
# MAGIC
# MAGIC Use a left join to retain expected series even when
# MAGIC no measurements are available.
# MAGIC
# MAGIC Calculate freshness relative to the end of the latest
# MAGIC available measurement interval.

# COMMAND ----------

silver_quality_df = (
    expected_measurements_df
    .crossJoin(monitoring_window_df)
    .filter(
        (F.col("interval_start_utc") >= F.col("window_start_utc"))
        & (F.col("interval_start_utc") < F.col("window_end_utc"))
    )
    .groupBy(*series_columns)
    .agg(
        F.countDistinct("interval_start_utc").alias("available_intervals"),
        F.max("interval_end_utc").alias("latest_interval_end_utc")
    )
)

# COMMAND ----------

quality_join_condition = (
    (F.col("e.dataset") == F.col("q.dataset"))
    & F.col("e.production_type").eqNullSafe(F.col("q.production_type"))
    & F.col("e.country_from").eqNullSafe(F.col("q.country_from"))
    & F.col("e.country_to").eqNullSafe(F.col("q.country_to"))
)

silver_metrics_df = (
    expected_series_df.alias("e")
    .join(
        silver_quality_df.alias("q"),
        quality_join_condition,
        "left"
    )
    .select(
        "e.*",
        "q.available_intervals",
        "q.latest_interval_end_utc"
    )
    .fillna(0, subset=["available_intervals"])
    .crossJoin(monitoring_window_df)
    .withColumn(
        "expected_intervals",
        F.lit(monitoring_window_hours)
    )
    .withColumn(
        "missing_intervals",
        F.col("expected_intervals") - F.col("available_intervals")
    )
    .withColumn(
        "completeness_pct",
        F.round(
            100 * F.col("available_intervals") / F.col("expected_intervals"),
            2
        )
    )
    .withColumn(
        "freshness_minutes",
        F.round(
            (
                F.unix_timestamp("evaluated_at_utc")
                - F.unix_timestamp("latest_interval_end_utc")
            ) / 60,
            2
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze event classification
# MAGIC
# MAGIC Parse Bronze measurement events and classify each event
# MAGIC as new, duplicate or revised.
# MAGIC
# MAGIC Use a Spark window function to compare each measurement
# MAGIC value with its previous reported value, partitioned by
# MAGIC the measurement business key.

# COMMAND ----------

bronze_df = spark.table(
    "swiss_energy.bronze.measurement_events"
)

quality_event_schema = """
    schema_version INT,
    event_id STRING,
    source STRING,
    dataset STRING,
    country STRING,
    production_type STRING,
    country_from STRING,
    country_to STRING,
    interval_start_utc TIMESTAMP,
    interval_end_utc TIMESTAMP,
    resolution_minutes INT,
    value_mw DOUBLE,
    ingested_at_utc TIMESTAMP
"""

bronze_events_df = (
    bronze_df
    .withColumn(
        "event",
        F.from_json("payload", quality_event_schema)
    )
    .select("event.*")
    .filter(
        (F.col("schema_version") == 1)
        & (F.col("source") == "entsoe")
        & (F.col("country") == "CH")
        & (F.col("resolution_minutes") == 60)
        & F.col("interval_start_utc").isNotNull()
        & F.col("ingested_at_utc").isNotNull()
        & F.col("event_id").isNotNull()
        & F.col("value_mw").isNotNull()
        & ~F.isnan("value_mw")
    )
)

# COMMAND ----------

measurement_key = [
    "source",
    "dataset",
    "country",
    "production_type",
    "country_from",
    "country_to",
    "interval_start_utc",
    "resolution_minutes"
]

event_window = (
    Window
    .partitionBy(*measurement_key)
    .orderBy("ingested_at_utc", "event_id")
)

classified_events_df = (
    bronze_events_df
    .withColumn(
        "previous_value_mw",
        F.lag("value_mw").over(event_window)
    )
    .withColumn(
        "event_status",
        F.when(
            F.col("previous_value_mw").isNull(), "new"
        )
        .when(
            F.col("value_mw") == F.col("previous_value_mw"),
            "duplicate"
        )
        .otherwise("revised")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze ingestion metrics
# MAGIC
# MAGIC Aggregate classified Bronze events per expected measurement
# MAGIC series within the rolling 24-hour ingestion window.
# MAGIC
# MAGIC Calculate received, new, duplicate and revised event counts,
# MAGIC along with the duplicate percentage.

# COMMAND ----------

bronze_metrics_df = (
    classified_events_df
    .crossJoin(monitoring_window_df)
    .filter(
        (F.col("ingested_at_utc") >=
         F.col("evaluated_at_utc") - F.expr(f"INTERVAL {monitoring_window_hours} HOURS"))
        & (F.col("ingested_at_utc") < F.col("evaluated_at_utc"))
    )
    .groupBy(*series_columns)
    .agg(
        F.count("*").alias("received_events"),
        F.sum(
            F.when(F.col("event_status") == "new", 1)
            .otherwise(0)
        ).alias("new_events"),
        F.sum(
            F.when(F.col("event_status") == "duplicate", 1)
            .otherwise(0)
        ).alias("duplicate_events"),
        F.sum(
            F.when(F.col("event_status") == "revised", 1)
            .otherwise(0)
        ).alias("revised_events")
    )
    .withColumn(
        "duplicate_pct",
        F.round(
            100 * F.col("duplicate_events")
            / F.col("received_events"),
            2
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Consolidated data quality metrics
# MAGIC
# MAGIC Combine Silver completeness and freshness metrics with
# MAGIC Bronze ingestion, duplication and revision metrics.
# MAGIC
# MAGIC Retain all expected measurement series, including those
# MAGIC with no recent ingestion activity.
# MAGIC
# MAGIC Persist the consolidated metrics as a Gold Delta table
# MAGIC for Power BI monitoring.

# COMMAND ----------

bronze_quality_join = (
    (F.col("s.dataset") == F.col("b.dataset"))
    & F.col("s.production_type").eqNullSafe(F.col("b.production_type"))
    & F.col("s.country_from").eqNullSafe(F.col("b.country_from"))
    & F.col("s.country_to").eqNullSafe(F.col("b.country_to"))
)

data_quality_metrics_df = (
    silver_metrics_df.alias("s")
    .join(
        bronze_metrics_df.alias("b"),
        bronze_quality_join,
        "left"
    )
    .select(
        "s.*",
        "b.received_events",
        "b.new_events",
        "b.duplicate_events",
        "b.revised_events",
        "b.duplicate_pct"
    )
    .fillna(
        0,
        subset=[
            "received_events",
            "new_events",
            "duplicate_events",
            "revised_events"
        ]
    )
)

# COMMAND ----------

(
    data_quality_metrics_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("swiss_energy.gold.data_quality_metrics")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automated validation
# MAGIC
# MAGIC Check table counts, key uniqueness (including non-null keys), referential integrity and measurement reconciliation. Fail the job if a critical check fails. An empty latest snapshot is permitted when no complete interval exists. These checks run after the individual table writes; they do not roll back earlier writes.

# COMMAND ----------

gold_tables = [
    "dim_datetime",
    "dim_country",
    "dim_production_type",
    "fact_generation",
    "fact_load",
    "fact_cross_border",
    "latest_energy_snapshot",
    "data_quality_metrics"
]

table_counts = [
    (
        table_name,
        spark.table(f"swiss_energy.gold.{table_name}").count()
    )
    for table_name in gold_tables
]

counts = dict(table_counts)
for name, count in table_counts:
    print(f"{name}: {count} records")
if counts["dim_country"] != len(countries) or counts["dim_production_type"] != len(production_types):
    raise RuntimeError("Unexpected reference dimension counts")
if counts["data_quality_metrics"] != expected_series_count:
    raise RuntimeError("Unexpected quality metric count")
if counts["latest_energy_snapshot"] not in (0, expected_series_count):
    raise RuntimeError("Unexpected snapshot count")
if counts["latest_energy_snapshot"] == 0:
    print("WARNING: no complete measurement interval")
if sum(counts[n] for n in ("fact_generation", "fact_load", "fact_cross_border")) != silver_df.count():
    raise RuntimeError("Fact counts do not reconcile with Silver")

# COMMAND ----------

table_keys = {
    "dim_datetime": ["datetime_utc"],
    "dim_country": ["country_code"],
    "dim_production_type": ["production_type"],
    "fact_generation": [
        "datetime_utc", "country_code", "production_type"
    ],
    "fact_load": [
        "datetime_utc", "country_code"
    ],
    "fact_cross_border": [
        "datetime_utc", "country_from", "country_to"
    ]
}

validation_results = []

for table_name, key_columns in table_keys.items():

    df = spark.table(f"swiss_energy.gold.{table_name}")

    duplicate_keys = (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_condition = F.lit(False)
    for key in key_columns:
        null_condition = null_condition | F.col(key).isNull()
    if df.filter(null_condition).limit(1).count():
        raise RuntimeError(f"NULL key in {table_name}")

    validation_results.append(
        (
            table_name,
            duplicate_keys,
            "PASS" if duplicate_keys == 0 else "FAIL"
        )
    )

for result in validation_results:
    print(result)
if any(result[-1] == "FAIL" for result in validation_results):
    raise RuntimeError("Gold key uniqueness validation failed")

# COMMAND ----------

relationships = [
    ("fact_generation", "datetime_utc", "dim_datetime", "datetime_utc"),
    ("fact_generation", "country_code", "dim_country", "country_code"),
    ("fact_generation", "production_type", "dim_production_type", "production_type"),
    ("fact_load", "datetime_utc", "dim_datetime", "datetime_utc"),
    ("fact_load", "country_code", "dim_country", "country_code"),
    ("fact_cross_border", "datetime_utc", "dim_datetime", "datetime_utc"),
    ("fact_cross_border", "country_from", "dim_country", "country_code"),
    ("fact_cross_border", "country_to", "dim_country", "country_code")
]

integrity_results = []

for fact, fk, dimension, pk in relationships:

    fact_df = spark.table(f"swiss_energy.gold.{fact}")
    dim_df = spark.table(f"swiss_energy.gold.{dimension}")

    orphan_records = (
        fact_df.join(
            dim_df,
            fact_df[fk] == dim_df[pk],
            "left_anti"
        )
        .count()
    )

    integrity_results.append(
        (
            fact,
            fk,
            dimension,
            orphan_records,
            "PASS" if orphan_records == 0 else "FAIL"
        )
    )

for result in integrity_results:
    print(result)
if any(result[-1] == "FAIL" for result in integrity_results):
    raise RuntimeError("Referential integrity validation failed")

# COMMAND ----------

reconciliation_config = [
    ("actual_generation", "fact_generation", "generation_mw"),
    ("actual_load", "fact_load", "load_mw"),
    ("physical_flow", "fact_cross_border", "flow_mw")
]

reconciliation_results = []

for dataset, table_name, value_column in reconciliation_config:

    silver_comparison_df = (
        silver_df
        .filter(F.col("dataset") == dataset)
        .select(
            F.col("interval_start_utc").alias("datetime_utc"),
            "production_type",
            "country_from",
            "country_to",
            F.col("value_mw")
        )
    )

    gold_comparison_df = spark.table(
        f"swiss_energy.gold.{table_name}"
    )

    for column in ["production_type", "country_from", "country_to"]:
        if column not in gold_comparison_df.columns:
            gold_comparison_df = gold_comparison_df.withColumn(
                column, F.lit(None).cast("string")
            )

    gold_comparison_df = gold_comparison_df.select(
        "datetime_utc",
        "production_type",
        "country_from",
        "country_to",
        F.col(value_column).alias("value_mw")
    )

    missing_records = silver_comparison_df.exceptAll(
        gold_comparison_df
    ).count()

    unexpected_records = gold_comparison_df.exceptAll(
        silver_comparison_df
    ).count()

    reconciliation_results.append(
        (
            table_name,
            missing_records,
            unexpected_records,
            "PASS" if missing_records == 0
            and unexpected_records == 0 else "FAIL"
        )
    )

for result in reconciliation_results:
    print(result)
if any(result[-1] == "FAIL" for result in reconciliation_results):
    raise RuntimeError("Measurement reconciliation validation failed")

# COMMAND ----------

print("Gold refresh and validation completed successfully")