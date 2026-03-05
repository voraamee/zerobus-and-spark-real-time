# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup: Spark Real-Time Mode Streaming Demo
# MAGIC Creates schema and tables for the IoT sensor streaming pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catalog & Schema Setup

# COMMAND ----------

CATALOG = "main"
SCHEMA = "ameevora"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")

print(f"Catalog: {CATALOG}")
print(f"Schema: {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Bronze Streaming Table

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS iot_sensor_raw (
  device_id STRING,
  sensor_type STRING,
  reading DOUBLE,
  event_timestamp TIMESTAMP,
  location STRING,
  device_model STRING
)
USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print("Created iot_sensor_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Device Metadata (Static Lookup)

# COMMAND ----------

from pyspark.sql import Row
from datetime import date

metadata = [
    Row(device_id=f"SENSOR-{i:04d}", location=loc, device_model=model,
        install_date=date(2024, 1, 1), firmware_version="v2.3.1",
        maintenance_interval_days=90)
    for i, (loc, model) in enumerate([
        ("Plant-A-Floor1", "TempMaster-3000"),
        ("Plant-A-Floor2", "PressureMax-500"),
        ("Plant-A-Floor1", "HumidiSense-200"),
        ("Plant-B-Floor1", "TempMaster-3000"),
        ("Plant-B-Floor2", "PressureMax-500"),
        ("Plant-B-Floor1", "HumidiSense-200"),
        ("Plant-C-Floor1", "TempMaster-3000"),
        ("Plant-C-Floor2", "PressureMax-500"),
        ("Plant-C-Floor1", "HumidiSense-200"),
        ("Plant-C-Floor2", "TempMaster-3000"),
    ], start=1)
]

df_meta = spark.createDataFrame(metadata)
df_meta.write.mode("overwrite").saveAsTable("device_metadata")

print("Created device_metadata with", df_meta.count(), "devices")
display(df_meta)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Anomaly Detection Thresholds

# COMMAND ----------

# Thresholds used across notebooks
TEMP_HIGH = 85.0        # Fahrenheit
TEMP_LOW = -10.0        # Fahrenheit
PRESSURE_HIGH = 120.0   # PSI
PRESSURE_LOW = 5.0      # PSI
HUMIDITY_HIGH = 95.0    # Percent
HUMIDITY_LOW = 5.0      # Percent

print("Anomaly thresholds:")
print(f"  Temperature: {TEMP_LOW}F - {TEMP_HIGH}F")
print(f"  Pressure:    {PRESSURE_LOW} - {PRESSURE_HIGH} PSI")
print(f"  Humidity:    {HUMIDITY_LOW}% - {HUMIDITY_HIGH}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cluster Requirements Checklist
# MAGIC
# MAGIC Before running the real-time mode notebooks, ensure your cluster meets these requirements:
# MAGIC
# MAGIC | Requirement | Value |
# MAGIC |---|---|
# MAGIC | DBR Version | **16.4 LTS** or higher |
# MAGIC | Cluster Mode | **Dedicated (Single User)** |
# MAGIC | Autoscaling | **Disabled** (fixed 2-4 workers) |
# MAGIC | Photon | **Disabled** |
# MAGIC | Instance Type | i3.xlarge or similar (memory-optimized) |

# COMMAND ----------

# Verify tables
print("\n--- Verification ---")
tables = spark.sql("SHOW TABLES").collect()
for t in tables:
    print(f"  {SCHEMA}.{t.tableName}")

print("\nSetup complete! Proceed to notebook 01.")
