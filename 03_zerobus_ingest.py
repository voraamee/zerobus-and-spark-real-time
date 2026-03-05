# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Zerobus Ingestion: Push Data & Watch It Cascade
# MAGIC
# MAGIC **Pitch Point:** "Zerobus provides high-throughput, low-latency ingestion directly into Delta -- no Kafka cluster needed."
# MAGIC
# MAGIC **IMPORTANT: Run notebooks 01 and 02 FIRST** to start the streaming pipelines.
# MAGIC Then run this notebook to push IoT sensor data via Zerobus and watch it flow
# MAGIC in real time through the entire medallion architecture:
# MAGIC
# MAGIC ```
# MAGIC Zerobus -> iot_sensor_raw -> iot_enriched -> gold tables
# MAGIC ```
# MAGIC
# MAGIC **Demo moment:** Switch back to notebooks 01/02 display() cells to see data appearing live!

# COMMAND ----------

# MAGIC %pip install "databricks-zerobus-ingest-sdk==0.2.0" nest_asyncio --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import asyncio
import random
import time
import uuid

from zerobus.sdk.aio import ZerobusSdk
from zerobus.sdk.shared import RecordType, StreamConfigurationOptions, TableProperties

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("num_records", "1000", "Total sensor records")
dbutils.widgets.text("num_devices", "50", "Number of sensors")

NUM_RECORDS = int(dbutils.widgets.get("num_records"))
NUM_DEVICES = int(dbutils.widgets.get("num_devices"))

# Zerobus configuration from Databricks secrets
INGEST_URL = dbutils.secrets.get(scope="zerobus", key="ingest_url")
WORKSPACE_URL = dbutils.secrets.get(scope="zerobus", key="workspace_url")
CLIENT_ID = dbutils.secrets.get(scope="zerobus", key="client_id")
CLIENT_SECRET = dbutils.secrets.get(scope="zerobus", key="client_secret")

CATALOG = "main"
SCHEMA = "iotdata"
TABLE_NAME = f"{CATALOG}.{SCHEMA}.iot_sensor_raw"

print(f"Zerobus endpoint: {INGEST_URL}")
print(f"Workspace: {WORKSPACE_URL}")
print(f"Target table: {TABLE_NAME}")
print(f"Records: {NUM_RECORDS}, Devices: {NUM_DEVICES}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Streams Are Running
# MAGIC Confirm that notebooks 01 and 02 have started their streaming queries.

# COMMAND ----------

active_streams = [q.name for q in spark.streams.active]
print(f"Active streams: {active_streams}")

expected = ["bronze_to_silver_realtime", "device_health_realtime", "location_summary_realtime", "iot_alerts_realtime"]
missing = [s for s in expected if s not in active_streams]
if missing:
    print(f"\nWARNING: Missing streams: {missing}")
    print("Make sure notebooks 01 and 02 are running first!")
else:
    print("\nAll medallion streams are running. Data will cascade in real time!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## IoT Sensor Record Generator

# COMMAND ----------

LOCATIONS = ["Plant-A-Floor1", "Plant-A-Floor2", "Plant-B-Floor1", "Plant-B-Floor2",
             "Plant-C-Floor1", "Plant-C-Floor2"]
SENSOR_TYPES = ["temperature", "pressure", "humidity"]
DEVICE_MODELS = ["TempMaster-3000", "PressureMax-500", "HumidiSense-200"]

# Ingestion phases: (name, record_count, anomaly_boost, delay_between_records)
# This creates a non-uniform pattern with bursts, pauses, spikes, and dips
INGESTION_PHASES = [
    ("Warm-up (steady)",        100, 0.0,  0.02),   # slow trickle
    ("Burst 1 (normal)",        150, 0.0,  0.001),  # fast burst
    ("Pause",                     0, 0.0,  2.0),    # 2-second gap
    ("Spike (anomaly storm)",   100, 0.50, 0.005),  # high anomaly rate
    ("Dip (low volume)",         50, 0.0,  0.10),   # slow drip
    ("Burst 2 (mixed)",         200, 0.15, 0.001),  # fast with some anomalies
    ("Pause",                     0, 0.0,  1.5),    # gap
    ("Spike (critical event)",   50, 0.80, 0.003),  # almost all anomalies
    ("Recovery (normal)",       150, 0.02, 0.01),   # back to normal
    ("Final burst",             200, 0.05, 0.001),  # fast finish
]

def generate_sensor_record(device_index: int, anomaly_boost: float = 0.0) -> dict:
    """Generate a simulated IoT sensor reading with controllable anomaly rate."""
    sensor_type = SENSOR_TYPES[device_index % 3]
    device_model = DEVICE_MODELS[device_index % 3]

    force_anomaly = random.random() < anomaly_boost

    if sensor_type == "temperature":
        if force_anomaly or random.random() < 0.08:
            # Spike or dip
            reading = random.choice([random.uniform(86, 105), random.uniform(-15, -5)])
        else:
            reading = random.gauss(70, 8)
    elif sensor_type == "pressure":
        if force_anomaly or random.random() < 0.06:
            reading = random.choice([random.uniform(121, 150), random.uniform(0, 4)])
        else:
            reading = random.gauss(70, 15)
    else:  # humidity
        if force_anomaly or random.random() < 0.05:
            reading = random.choice([random.uniform(96, 100), random.uniform(0, 4)])
        else:
            reading = random.gauss(50, 12)

    return {
        "device_id": f"SENSOR-{device_index:04d}",
        "sensor_type": sensor_type,
        "reading": round(reading, 2),
        "event_timestamp": int(time.time() * 1000000),  # epoch microseconds for TIMESTAMP column
        "location": LOCATIONS[device_index % len(LOCATIONS)],
        "device_model": device_model,
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest via Zerobus
# MAGIC
# MAGIC **Demo moment:** After running this cell, switch to the `display()` cells in
# MAGIC notebooks 01 and 02 to watch data appear in silver and gold in real time!

# COMMAND ----------

table_properties = TableProperties(TABLE_NAME)

import logging
logging.basicConfig(level=logging.DEBUG)
logging.getLogger("zerobus").setLevel(logging.DEBUG)

async def ingest():
    print(f"Connecting to Zerobus...")
    print(f"  Ingest URL: {INGEST_URL}")
    print(f"  Workspace:  {WORKSPACE_URL}")
    print(f"  Client ID:  {CLIENT_ID[:8]}...")
    print(f"  Table:      {TABLE_NAME}")

    sdk = ZerobusSdk(INGEST_URL, WORKSPACE_URL)

    options = StreamConfigurationOptions(
        record_type=RecordType.JSON,
        max_inflight_records=50000,
        recovery=True,
        ack_callback=lambda r: print(f"  ACK offset: {r.durability_ack_up_to_offset}")
    )

    try:
        stream = await sdk.create_stream(CLIENT_ID, CLIENT_SECRET, table_properties, options)
        print(f"Stream created successfully!")
    except Exception as e:
        print(f"ERROR creating stream: {type(e).__name__}: {e}")
        raise

    batch_id = f"batch_{uuid.uuid4().hex[:8]}"
    print(f"Batch ID: {batch_id}")
    start_time = time.time()
    total_sent = 0

    futures = []

    try:
        for phase_name, count, anomaly_boost, delay in INGESTION_PHASES:
            if count == 0:
                # Pause phase
                print(f"\n  [{phase_name}] pausing {delay}s...")
                await asyncio.sleep(delay)
                continue

            phase_start = time.time()
            print(f"\n  [{phase_name}] sending {count} records (anomaly rate: {anomaly_boost:.0%}, delay: {delay}s)...")

            for i in range(count):
                device_index = 1 + ((total_sent + i) % NUM_DEVICES)
                record = generate_sensor_record(device_index, anomaly_boost)
                future = await stream.ingest_record(record)
                futures.append(future)

                if delay > 0.001:
                    await asyncio.sleep(delay)

            total_sent += count
            phase_elapsed = time.time() - phase_start
            phase_rate = count / phase_elapsed if phase_elapsed > 0 else 0
            print(f"    -> {count} records in {phase_elapsed:.1f}s ({phase_rate:.0f} rec/s) | total: {total_sent}")

        await stream.flush()
        await asyncio.gather(*futures)

        elapsed = time.time() - start_time
        throughput = total_sent / elapsed

        print(f"\n{'='*50}")
        print(f"Ingested {total_sent} records in {elapsed:.1f}s ({throughput:.0f} records/sec avg)")
        print(f"Devices: SENSOR-0001 to SENSOR-{NUM_DEVICES:04d}")
        print(f"Phases: {len([p for p in INGESTION_PHASES if p[1] > 0])} data phases + {len([p for p in INGESTION_PHASES if p[1] == 0])} pauses")

    finally:
        await stream.close()

import nest_asyncio
nest_asyncio.apply()
asyncio.run(ingest())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Data Cascaded Through All Layers
# MAGIC Give the streams a few seconds to process, then check counts at each layer.

# COMMAND ----------

import time
time.sleep(10)  # let streams process

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

print("=== Data Flow Verification ===\n")

bronze_count = spark.sql("SELECT COUNT(*) as cnt FROM iot_sensor_raw").collect()[0].cnt
print(f"Bronze (iot_sensor_raw):       {bronze_count} rows")

silver_count = spark.sql("SELECT COUNT(*) as cnt FROM iot_enriched").collect()[0].cnt
print(f"Silver (iot_enriched):         {silver_count} rows")

gold_health = spark.sql("SELECT COUNT(*) as cnt FROM device_health_1min").collect()[0].cnt
gold_location = spark.sql("SELECT COUNT(*) as cnt FROM location_summary_5min").collect()[0].cnt
gold_alerts = spark.sql("SELECT COUNT(*) as cnt FROM iot_alerts").collect()[0].cnt
print(f"Gold (device_health_1min):     {gold_health} rows")
print(f"Gold (location_summary_5min):  {gold_location} rows")
print(f"Gold (iot_alerts):             {gold_alerts} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: Anomaly Distribution

# COMMAND ----------

display(spark.sql("""
SELECT sensor_type,
       COUNT(*) as total,
       SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) as anomalies,
       ROUND(SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as anomaly_pct
FROM iot_enriched
GROUP BY sensor_type
ORDER BY sensor_type
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: Alerts by Severity

# COMMAND ----------

display(spark.sql("""
SELECT severity, COUNT(*) as count
FROM iot_alerts
GROUP BY severity
ORDER BY CASE severity WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END
"""))
