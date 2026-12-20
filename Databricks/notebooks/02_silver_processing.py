# Databricks notebook source
# MAGIC %md
# MAGIC # Silver processing — validated measurements
# MAGIC Run the processing cells in order. Preserve existing checkpoints. The final verification cell is optional.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define event schema
# MAGIC Import PySpark utilities and declare the expected JSON fields and types.
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)
from pyspark.sql.window import Window

event_schema = StructType([
    StructField("schema_version", IntegerType()),
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("dataset", StringType()),
    StructField("country", StringType()),
    StructField("production_type", StringType()),
    StructField("country_from", StringType()),
    StructField("country_to", StringType()),
    StructField("interval_start_utc", TimestampType()),
    StructField("interval_end_utc", TimestampType()),
    StructField("resolution_minutes", IntegerType()),
    StructField("value_mw", DoubleType()),
    StructField("ingested_at_utc", TimestampType())
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse Bronze events
# MAGIC Deserialize JSON into typed columns and retain transport metadata.
# MAGIC

# COMMAND ----------

def parse_events(bronze_df):
    return (
        bronze_df
        .withColumn("event", F.from_json("payload", event_schema))
        .select(
            "event.*",
            "topic",
            "partition",
            "offset",
            "event_timestamp",
            "processed_at_utc"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate measurements
# MAGIC Apply common and dataset-specific rules. Invalid records are excluded from Silver but remain in Bronze.
# MAGIC

# COMMAND ----------

def validate_events(parsed_df):
    common_valid = (
        (F.col("schema_version") == 1)
        & F.col("event_id").isNotNull()
        & (F.col("source") == "entsoe")
        & F.col("dataset").isin(
            "actual_load",
            "actual_generation",
            "physical_flow"
        )
        & (F.col("country") == "CH")
        & F.col("interval_start_utc").isNotNull()
        & F.col("interval_end_utc").isNotNull()
        & (F.col("interval_end_utc") > F.col("interval_start_utc"))
        & (F.col("resolution_minutes") == 60)
        & F.col("value_mw").isNotNull()
        & ~F.isnan("value_mw")
        & F.col("ingested_at_utc").isNotNull()
    )

    dataset_valid = (
        F.when(
            F.col("dataset") == "actual_load",
            F.col("production_type").isNull()
            & F.col("country_from").isNull()
            & F.col("country_to").isNull()
        )
        .when(
            F.col("dataset") == "actual_generation",
            F.col("production_type").isNotNull()
            & F.col("country_from").isNull()
            & F.col("country_to").isNull()
        )
        .when(
            F.col("dataset") == "physical_flow",
            F.col("production_type").isNull()
            & F.col("country_from").isNotNull()
            & F.col("country_to").isNotNull()
            & (F.col("country_from") != F.col("country_to"))
        )
        .otherwise(False)
    )

    return parsed_df.withColumn(
        "is_valid",
        F.coalesce(common_valid & dataset_valid, F.lit(False))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define the measurement business key
# MAGIC Identify a measurement independently of ingestion time and event ID. Nullable dimensions distinguish dataset types.
# MAGIC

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicate each microbatch
# MAGIC Keep the newest valid event per business key using ingestion time and a deterministic event ID tie-breaker.
# MAGIC

# COMMAND ----------

def deduplicate_events(validated_df):
    measurement_window = (
        Window
        .partitionBy(*measurement_key)
        .orderBy(
            F.col("ingested_at_utc").desc(),
            F.col("event_id").desc()
        )
    )

    return (
        validated_df
        .filter(F.col("is_valid"))
        .withColumn(
            "row_number",
            F.row_number().over(measurement_window)
        )
        .filter(F.col("row_number") == 1)
        .drop("row_number", "is_valid")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into Silver
# MAGIC Use null-safe comparisons for nullable key fields. Insert new measurements and update existing ones only when the incoming event is newer. The target table must already exist.
# MAGIC

# COMMAND ----------

def merge_measurements(silver_df):
    silver_df.createOrReplaceTempView("incoming_measurements")

    return silver_df.sparkSession.sql("""
        MERGE INTO swiss_energy.silver.measurements AS target
        USING incoming_measurements AS source
        ON  target.source = source.source
        AND target.dataset = source.dataset
        AND target.country = source.country
        AND target.production_type <=> source.production_type
        AND target.country_from <=> source.country_from
        AND target.country_to <=> source.country_to
        AND target.interval_start_utc = source.interval_start_utc
        AND target.resolution_minutes = source.resolution_minutes

        WHEN MATCHED AND (
            source.ingested_at_utc > target.ingested_at_utc
            OR (
                source.ingested_at_utc = target.ingested_at_utc
                AND source.event_id > target.event_id
            )
        )
        THEN UPDATE SET *

        WHEN NOT MATCHED
        THEN INSERT *
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process a microbatch
# MAGIC Parse, validate, deduplicate and merge each bounded streaming microbatch. Replaying the same events is safe under the merge ordering rule.
# MAGIC

# COMMAND ----------

def process_batch(batch_df, batch_id):
    parsed_df = parse_events(batch_df)
    validated_df = validate_events(parsed_df)
    silver_df = deduplicate_events(validated_df)

    print(f"Processing batch: {batch_id}")

    merge_measurements(silver_df).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure streaming checkpoint
# MAGIC Ensure the Silver external volume exists and retain a stable checkpoint path independent of Bronze ingestion.
# MAGIC

# COMMAND ----------

spark.sql("""
    CREATE EXTERNAL VOLUME IF NOT EXISTS
        swiss_energy.silver.checkpoints
    LOCATION
        'abfss://silver@stswissenergydev.dfs.core.windows.net/checkpoints'
""")

silver_checkpoint_path = (
    "/Volumes/swiss_energy/silver/checkpoints/measurement_processing"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute incremental Silver processing
# MAGIC Read appended Bronze Delta records and apply the microbatch callback. AvailableNow processes available input and terminates.
# MAGIC

# COMMAND ----------

bronze_stream_df = (
    spark.readStream
    .table("swiss_energy.bronze.measurement_events")
)

silver_query = (
    bronze_stream_df.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .option("checkpointLocation", silver_checkpoint_path)
    .trigger(availableNow=True)
    .start()
)

silver_query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional uniqueness verification
# MAGIC Check that each business key appears at most once in Silver. This scans the table and is intended for verification.
# MAGIC

# COMMAND ----------

silver_df = spark.table("swiss_energy.silver.measurements")

duplicates_df = (
    silver_df
    .groupBy(*measurement_key)
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate measurement keys:", duplicates_df.count())