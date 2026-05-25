"""
RideGuard AI — Real-Time Fraud Detection Engine
================================================
Pipeline:
  Kafka (ride_requests)
    → PySpark Structured Streaming
    → Isolation Forest anomaly scoring   (AI Layer)
    → Clean events  → PostgreSQL bronze.ride_events
    → Dirty events  → PostgreSQL bronze.dead_letter_queue  (DLQ / Data Hospital)
    → Surge signal  → PostgreSQL silver.surge_zones
"""

import json
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, udf, window, count, lit, current_timestamp, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType, TimestampType
)
import numpy as np

# ── Spark Session ─────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("RideGuard-FraudEngine")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.postgresql:postgresql:42.7.3")
    .config("spark.sql.shuffle.partitions", "4")   # low for laptop
    .config("spark.driver.memory", "1g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PG_URL  = "jdbc:postgresql://postgres:5432/rideguard_db"
PG_PROPS = {"user": "rideguard", "password": "rideguard123", "driver": "org.postgresql.Driver"}

# ── Schema ────────────────────────────────────────────────────────────────
SCHEMA = StructType([
    StructField("event_id",    StringType()),
    StructField("timestamp",   StringType()),
    StructField("device_id",   StringType()),
    StructField("user_id",     StringType()),
    StructField("latitude",    DoubleType()),
    StructField("longitude",   DoubleType()),
    StructField("pickup_zone", StringType()),
    StructField("is_bot",      BooleanType()),
    StructField("event_type",  StringType()),
])

# ── AI: Isolation Forest (trained on normal coords variance) ─────────────
from sklearn.ensemble import IsolationForest
import pandas as pd

# Seed the model with "known-good" variance range for Pune
rng = np.random.default_rng(42)
normal_lats = rng.normal(18.52, 0.05, 2000)
normal_lngs = rng.normal(73.86, 0.05, 2000)
normal_data  = pd.DataFrame({"lat": normal_lats, "lng": normal_lngs})

iso_forest = IsolationForest(contamination=0.25, random_state=42)
iso_forest.fit(normal_data)

def is_anomalous(lat: float, lng: float) -> bool:
    """Returns True if the GPS coordinate looks fraudulent."""
    if lat is None or lng is None:
        return True
    score = iso_forest.decision_function([[lat, lng]])[0]
    return bool(score < -0.05)

is_anomalous_udf = udf(is_anomalous, BooleanType())

# ── Streaming read from Kafka ─────────────────────────────────────────────
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "ride_requests")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    raw_stream
    .selectExpr("CAST(value AS STRING) as json_str", "timestamp as kafka_ts")
    .select(from_json(col("json_str"), SCHEMA).alias("d"), col("kafka_ts"))
    .select("d.*", "kafka_ts")
    .withColumn("event_ts", to_timestamp(col("timestamp")))
    .withColumn("ai_flagged", is_anomalous_udf(col("latitude"), col("longitude")))
    .withColumn("is_fraud", col("ai_flagged") | col("is_bot"))
)

# ── Micro-batch writer ─────────────────────────────────────────────────────
def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    clean = batch_df.filter(~col("is_fraud"))
    dirty = batch_df.filter( col("is_fraud"))

    # Bronze: all clean events
    if not clean.isEmpty():
        (clean.drop("kafka_ts", "ai_flagged", "event_ts")
              .withColumn("ingested_at", current_timestamp())
              .write.jdbc(PG_URL, "bronze.ride_events", mode="append", properties=PG_PROPS))

    # DLQ / Data Hospital
    if not dirty.isEmpty():
        (dirty.drop("kafka_ts", "ai_flagged", "event_ts")
              .withColumn("flagged_at", current_timestamp())
              .write.jdbc(PG_URL, "bronze.dead_letter_queue", mode="append", properties=PG_PROPS))

    # Silver: surge signal per zone (last 5-min window in this batch)
    zone_counts = (
        clean.groupBy("pickup_zone")
             .agg(count("*").alias("real_demand"))
             .withColumn("surge_multiplier",
                         (col("real_demand") / lit(10)).cast("double"))
             .withColumn("snapshot_at", current_timestamp())
    )
    if not zone_counts.isEmpty():
        (zone_counts
         .write.jdbc(PG_URL, "silver.surge_zones", mode="append", properties=PG_PROPS))

    total   = batch_df.count()
    cleaned = clean.count() if not clean.isEmpty() else 0
    blocked = dirty.count() if not dirty.isEmpty() else 0
    print(f"  Batch {batch_id}: {total} events | ✅ {cleaned} clean | 🚫 {blocked} blocked")


query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/rideguard_checkpoint")
    .trigger(processingTime="10 seconds")
    .start()
)

print("🛡️  RideGuard Fraud Engine running … (Ctrl+C to stop)")
query.awaitTermination()
