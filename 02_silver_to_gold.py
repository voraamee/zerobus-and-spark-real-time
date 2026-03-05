# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Start Silver -> Gold Streams (Real-Time Mode)
# MAGIC
# MAGIC **Pitch Point:** "One engine from ingestion to business aggregates -- no Flink needed."
# MAGIC
# MAGIC Starts 3 streaming queries that read from `iot_enriched` and write to gold tables:
# MAGIC - `device_health_1min` -- per-device health scores (1-min tumbling window)
# MAGIC - `location_summary_5min` -- per-location summary (5-min window)
# MAGIC - `iot_alerts` -- anomaly alerts with severity
# MAGIC
# MAGIC **Run this BEFORE notebook 03 (Zerobus Ingest).** These streams will be waiting
# MAGIC and will process silver data in real time as it arrives from the bronze->silver stream.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enable Real-Time Mode

# COMMAND ----------

# Delta persistence uses fast micro-batch (1s trigger) for reliable writes.
# Real-time mode with display() is shown in notebook 04.
print("Silver -> Gold: Fast micro-batch (1s trigger) for Delta persistence")

CATALOG = "main"
SCHEMA = "iotdata"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Gold Tables

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS device_health_1min (
  device_id STRING,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  sensor_type STRING,
  avg_reading DOUBLE,
  max_reading DOUBLE,
  min_reading DOUBLE,
  stddev_reading DOUBLE,
  reading_count LONG,
  anomaly_count LONG,
  anomaly_rate DOUBLE,
  health_score DOUBLE
)
USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS location_summary_5min (
  location STRING,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  total_readings LONG,
  total_anomalies LONG,
  anomaly_rate DOUBLE,
  avg_temperature DOUBLE,
  avg_pressure DOUBLE,
  avg_humidity DOUBLE,
  device_count LONG
)
USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS iot_alerts (
  alert_id STRING,
  device_id STRING,
  sensor_type STRING,
  reading DOUBLE,
  anomaly_reason STRING,
  severity STRING,
  location STRING,
  event_timestamp TIMESTAMP,
  alert_timestamp TIMESTAMP
)
USING DELTA
""")

print("Gold tables created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream 1: Device Health Scores (1-min window)

# COMMAND ----------

from pyspark.sql import functions as F

df_silver = spark.readStream.table("iot_enriched")

df_device_health = (
    df_silver
    .withWatermark("event_timestamp", "2 minutes")
    .groupBy(
        F.window("event_timestamp", "1 minute"),
        "device_id",
        "sensor_type"
    )
    .agg(
        F.round(F.avg("reading"), 2).alias("avg_reading"),
        F.round(F.max("reading"), 2).alias("max_reading"),
        F.round(F.min("reading"), 2).alias("min_reading"),
        F.round(F.stddev("reading"), 2).alias("stddev_reading"),
        F.count("*").alias("reading_count"),
        F.sum(F.when(F.col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
    )
    .withColumn("anomaly_rate", F.round(F.col("anomaly_count") / F.col("reading_count"), 4))
    .withColumn("health_score", F.round(F.lit(1.0) - F.col("anomaly_rate"), 4))
    .select(
        "device_id",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "sensor_type", "avg_reading", "max_reading", "min_reading",
        "stddev_reading", "reading_count", "anomaly_count", "anomaly_rate", "health_score"
    )
)

query_health = (
    df_device_health.writeStream
    .outputMode("append")
    .option("checkpointLocation", f"/tmp/checkpoints/{SCHEMA}/device_health_1min")
    .trigger(processingTime="1 second")
    .queryName("device_health_realtime")
    .toTable(f"{CATALOG}.{SCHEMA}.device_health_1min")
)

print(f"Stream started: {query_health.name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream 2: Location Summary (5-min window)

# COMMAND ----------

df_silver2 = spark.readStream.table("iot_enriched")

df_location = (
    df_silver2
    .withWatermark("event_timestamp", "10 minutes")
    .groupBy(
        F.window("event_timestamp", "5 minutes"),
        "location"
    )
    .agg(
        F.count("*").alias("total_readings"),
        F.sum(F.when(F.col("is_anomaly"), 1).otherwise(0)).alias("total_anomalies"),
        F.round(F.avg(F.when(F.col("sensor_type") == "temperature", F.col("reading"))), 2).alias("avg_temperature"),
        F.round(F.avg(F.when(F.col("sensor_type") == "pressure", F.col("reading"))), 2).alias("avg_pressure"),
        F.round(F.avg(F.when(F.col("sensor_type") == "humidity", F.col("reading"))), 2).alias("avg_humidity"),
        F.approx_count_distinct("device_id").alias("device_count"),
    )
    .withColumn("anomaly_rate", F.round(F.col("total_anomalies") / F.col("total_readings"), 4))
    .select(
        "location",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "total_readings", "total_anomalies", "anomaly_rate",
        "avg_temperature", "avg_pressure", "avg_humidity", "device_count"
    )
)

query_location = (
    df_location.writeStream
    .outputMode("append")
    .option("checkpointLocation", f"/tmp/checkpoints/{SCHEMA}/location_summary_5min")
    .trigger(processingTime="1 second")
    .queryName("location_summary_realtime")
    .toTable(f"{CATALOG}.{SCHEMA}.location_summary_5min")
)

print(f"Stream started: {query_location.name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream 3: Alert Generation

# COMMAND ----------

df_silver3 = spark.readStream.table("iot_enriched")

df_alerts = (
    df_silver3
    .filter(F.col("is_anomaly") == True)
    .withColumn("alert_id", F.expr("uuid()"))
    .withColumn("severity",
        F.when(
            ((F.col("sensor_type") == "temperature") & (F.col("reading") > 95)) |
            ((F.col("sensor_type") == "pressure") & (F.col("reading") > 140)),
            F.lit("CRITICAL")
        ).when(
            ((F.col("sensor_type") == "temperature") & (F.col("reading") > 85)) |
            ((F.col("sensor_type") == "pressure") & (F.col("reading") > 120)) |
            ((F.col("sensor_type") == "humidity") & (F.col("reading") > 95)),
            F.lit("WARNING")
        ).otherwise(F.lit("INFO"))
    )
    .withColumn("alert_timestamp", F.current_timestamp())
    .select("alert_id", "device_id", "sensor_type", "reading",
            "anomaly_reason", "severity", "location",
            "event_timestamp", "alert_timestamp")
)

query_alerts = (
    df_alerts.writeStream
    .outputMode("append")
    .option("checkpointLocation", f"/tmp/checkpoints/{SCHEMA}/iot_alerts")
    .trigger(processingTime="1 second")
    .queryName("iot_alerts_realtime")
    .toTable(f"{CATALOG}.{SCHEMA}.iot_alerts")
)

print(f"Stream started: {query_alerts.name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## All Gold Streams Running
# MAGIC
# MAGIC All 3 gold streams are now **live and waiting** for data from silver.
# MAGIC
# MAGIC **Next step:** Run notebook 03 (Zerobus Ingest) to push data and watch it cascade:
# MAGIC
# MAGIC `Zerobus -> iot_sensor_raw -> iot_enriched -> gold tables`

# COMMAND ----------

for q in spark.streams.active:
    print(f"  {q.name}: {q.status['message']}")

print("\n-> Now run notebook 03 to inject data via Zerobus!")
