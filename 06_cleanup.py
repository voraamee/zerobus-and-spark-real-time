# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Cleanup
# MAGIC Stops all streaming queries and drops demo tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stop All Active Streams

# COMMAND ----------

active = spark.streams.active
print(f"Active streams: {len(active)}")

for q in active:
    print(f"  Stopping: {q.name or q.id}")
    q.stop()

print("All streams stopped.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop Demo Tables

# COMMAND ----------

CATALOG = "main"
SCHEMA = "ameevora"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

tables_to_drop = [
    "iot_alerts",
    "location_summary_5min",
    "device_health_1min",
    "iot_enriched",
    "iot_sensor_raw",
    "device_metadata",
]

for table in tables_to_drop:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        print(f"  Dropped {table}")
    except Exception as e:
        print(f"  Skipped {table}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean Up Checkpoints

# COMMAND ----------

checkpoint_dirs = [
    f"/tmp/checkpoints/{SCHEMA}/bronze_to_silver",
    f"/tmp/checkpoints/{SCHEMA}/device_health_1min",
    f"/tmp/checkpoints/{SCHEMA}/location_summary_5min",
    f"/tmp/checkpoints/{SCHEMA}/iot_alerts",
]

for cp in checkpoint_dirs:
    try:
        dbutils.fs.rm(cp, recurse=True)
        print(f"  Removed checkpoint: {cp}")
    except Exception:
        print(f"  Skipped (not found): {cp}")

# COMMAND ----------

print("\nCleanup complete! All demo resources removed.")
