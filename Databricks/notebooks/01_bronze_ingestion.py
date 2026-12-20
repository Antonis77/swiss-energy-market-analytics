# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion — Event Hubs to Delta
# MAGIC Run the processing cells in order. Preserve existing checkpoints. The final verification cell is optional.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure Event Hubs connection
# MAGIC Retrieve the Listen-only connection string from Databricks Secrets and configure the Kafka-compatible endpoint. Earliest offsets apply only when no checkpoint exists.
# MAGIC

# COMMAND ----------

connection_string = dbutils.secrets.get(
    scope="swiss-energy-dev",
    key="eventhub-connection-string"
)

kafka_options = {
    "kafka.bootstrap.servers": "ehns-swiss-energy-dev.servicebus.windows.net:9093",
    "subscribe": "energy-measurements",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        'username="$ConnectionString" '
        f'password="{connection_string}";'
    ),
    "startingOffsets": "earliest"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the event stream
# MAGIC Create a streaming DataFrame using the Spark Kafka connector. Event Hubs exposes Kafka-compatible topics, partitions and offsets.
# MAGIC

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)

raw_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare Bronze records
# MAGIC Preserve the original JSON payload and transport metadata. Add a processing timestamp without parsing or deduplicating measurements.
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

bronze_stream = raw_stream.select(
    F.col("value").cast("string").alias("payload"),
    F.col("topic"),
    F.col("partition"),
    F.col("offset"),
    F.col("timestamp").alias("event_timestamp"),
    F.current_timestamp().alias("processed_at_utc")
)

bronze_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Provision checkpoint volume
# MAGIC Ensure the external Unity Catalog volume exists in the Bronze ADLS container.
# MAGIC

# COMMAND ----------

spark.sql("""
    CREATE EXTERNAL VOLUME IF NOT EXISTS
        swiss_energy.bronze.checkpoints
    LOCATION
        'abfss://bronze@stswissenergydev.dfs.core.windows.net/checkpoints'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure checkpoint path
# MAGIC Use a stable checkpoint directory to retain source offsets and streaming progress across executions.
# MAGIC

# COMMAND ----------

checkpoint_path = (
    "/Volumes/swiss_energy/bronze/checkpoints/eventhub_ingestion"
)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Persist events to Delta
# MAGIC Append available events to the managed Bronze Delta table and wait for the triggered stream to finish.
# MAGIC

# COMMAND ----------

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable("swiss_energy.bronze.measurement_events")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional verification
# MAGIC Inspect partition counts and offset uniqueness. This scans the Bronze table; remove from scheduled execution if not needed.
# MAGIC

# COMMAND ----------

bronze_df = spark.table(
    "swiss_energy.bronze.measurement_events"
)

bronze_df.groupBy("partition").agg(
    F.count("*").alias("event_count"),
    F.min("offset").alias("min_offset"),
    F.max("offset").alias("max_offset"),
    F.countDistinct("offset").alias("unique_offsets")
).orderBy("partition").show()
