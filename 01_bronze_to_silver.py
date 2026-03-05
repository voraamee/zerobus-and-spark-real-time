# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Start Bronze -> Silver Stream (Real-Time Mode)
# MAGIC
# MAGIC **Pitch Point:** "Same Structured Streaming API -- one config change enables real-time mode. No code rewrite needed."
# MAGIC
# MAGIC This notebook starts the streaming pipeline that reads from `iot_sensor_raw`
# MAGIC and writes enriched data to `iot_enriched`.
# MAGIC
# MAGIC **Run this BEFORE notebook 03 (Zerobus Ingest).** The stream will be waiting for data
# MAGIC and will process it in real time the moment Zerobus pushes records into bronze.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enable Spark Real-Time Mode

# COMMAND ----------

# Delta persistence uses fast micro-batch (1s trigger) for reliable writes.
# Real-time mode with display() is shown in notebook 04.
print("Bronze -> Silver: Fast micro-batch (1s trigger) for Delta persistence")

# COMMAND ----------

CATALOG = "main"
SCHEMA = "iotdata"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# Anomaly thresholds
TEMP_HIGH = 85.0
TEMP_LOW = -10.0
PRESSURE_HIGH = 120.0
PRESSURE_LOW = 5.0
HUMIDITY_HIGH = 95.0
HUMIDITY_LOW = 5.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Device Metadata for Enrichment

# COMMAND ----------

from pyspark.sql import functions as F

df_metadata = spark.read.table("device_metadata")
print(f"Device metadata: {df_metadata.count()} devices")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver Table

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS iot_enriched (
  device_id STRING,
  sensor_type STRING,
  reading DOUBLE,
  event_timestamp TIMESTAMP,
  location STRING,
  device_model STRING,
  is_valid BOOLEAN,
  quality_score DOUBLE,
  is_anomaly BOOLEAN,
  anomaly_reason STRING,
  firmware_version STRING,
  maintenance_interval_days INT,
  processed_at TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Pipeline: Bronze -> Silver
# MAGIC The stream starts now and **waits for data**. When notebook 03 pushes data via Zerobus,
# MAGIC you'll see it flow through here in real time.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

# Read bronze stream -- will pick up new rows as Zerobus ingests them
df_bronze = (
    spark.readStream
    .table("iot_sensor_raw")
)

# Data validation: flag nulls and out-of-range readings
df_validated = df_bronze.withColumn(
    "is_valid",
    F.when(
        F.col("device_id").isNull() | F.col("reading").isNull() | F.col("sensor_type").isNull(),
        F.lit(False)
    ).otherwise(F.lit(True))
).withColumn(
    "quality_score",
    F.when(F.col("is_valid") == False, F.lit(0.0))
    .when(
        ((F.col("sensor_type") == "temperature") & ((F.col("reading") < -20) | (F.col("reading") > 120))) |
        ((F.col("sensor_type") == "pressure") & ((F.col("reading") < 0) | (F.col("reading") > 200))) |
        ((F.col("sensor_type") == "humidity") & ((F.col("reading") < 0) | (F.col("reading") > 100))),
        F.lit(0.5)
    )
    .otherwise(F.lit(1.0))
)

# Anomaly detection
df_anomaly = df_validated.withColumn(
    "is_anomaly",
    F.when(
        ((F.col("sensor_type") == "temperature") & ((F.col("reading") > TEMP_HIGH) | (F.col("reading") < TEMP_LOW))) |
        ((F.col("sensor_type") == "pressure") & ((F.col("reading") > PRESSURE_HIGH) | (F.col("reading") < PRESSURE_LOW))) |
        ((F.col("sensor_type") == "humidity") & ((F.col("reading") > HUMIDITY_HIGH) | (F.col("reading") < HUMIDITY_LOW))),
        F.lit(True)
    ).otherwise(F.lit(False))
).withColumn(
    "anomaly_reason",
    F.when(
        (F.col("sensor_type") == "temperature") & (F.col("reading") > TEMP_HIGH),
        F.lit("HIGH_TEMPERATURE")
    ).when(
        (F.col("sensor_type") == "temperature") & (F.col("reading") < TEMP_LOW),
        F.lit("LOW_TEMPERATURE")
    ).when(
        (F.col("sensor_type") == "pressure") & (F.col("reading") > PRESSURE_HIGH),
        F.lit("HIGH_PRESSURE")
    ).when(
        (F.col("sensor_type") == "pressure") & (F.col("reading") < PRESSURE_LOW),
        F.lit("LOW_PRESSURE")
    ).when(
        (F.col("sensor_type") == "humidity") & (F.col("reading") > HUMIDITY_HIGH),
        F.lit("HIGH_HUMIDITY")
    ).when(
        (F.col("sensor_type") == "humidity") & (F.col("reading") < HUMIDITY_LOW),
        F.lit("LOW_HUMIDITY")
    ).otherwise(F.lit(None))
)

# Enrichment: join with device metadata
df_enriched = df_anomaly.join(
    F.broadcast(df_metadata.select("device_id", "firmware_version", "maintenance_interval_days")),
    on="device_id",
    how="left"
).withColumn("processed_at", F.current_timestamp())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Start the Stream
# MAGIC The stream is now **live and listening**. Proceed to notebook 02 to start gold streams,
# MAGIC then notebook 03 to inject data via Zerobus.

# COMMAND ----------

query = (
    df_enriched.writeStream
    .outputMode("append")
    .option("checkpointLocation", f"/tmp/checkpoints/{SCHEMA}/bronze_to_silver")
    .trigger(processingTime="1 second")
    .queryName("bronze_to_silver_realtime")
    .toTable(f"{CATALOG}.{SCHEMA}.iot_enriched")
)

print(f"Stream started: {query.name} (id: {query.id})")
print("Stream is WAITING for data in iot_sensor_raw...")
print("-> Run notebook 02 (silver->gold), then notebook 03 (Zerobus ingest) to see data flow!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Live Display
# MAGIC This will show enriched records appearing in real time as Zerobus feeds bronze.

# COMMAND ----------

display(
    spark.readStream.table("iot_enriched")
)
