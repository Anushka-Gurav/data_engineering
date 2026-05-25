"""
RideGuard AI — Batch CSV Loader
================================
Loads the seed CSV into PostgreSQL bronze tables WITHOUT Kafka/Spark.
Useful for testing the dashboard and dbt models standalone.

Usage (from project root):
    pip install pandas psycopg2-binary scikit-learn numpy
    python scripts/load_csv_to_postgres.py
"""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from sklearn.ensemble import IsolationForest
import numpy as np
from datetime import datetime

CSV_PATH = "data/ride_events_seed.csv"

conn = psycopg2.connect(
    host="localhost", port=5432,
    user="rideguard", password="rideguard123",
    dbname="rideguard_db"
)
cur  = conn.cursor()

print("📥 Loading CSV …")
df = pd.read_csv(CSV_PATH)

# ── AI Anomaly Detection ─────────────────────────────────────────────────
rng = np.random.default_rng(42)
normal_lats = rng.normal(18.52, 0.05, 2000)
normal_lngs = rng.normal(73.86, 0.05, 2000)
iso = IsolationForest(contamination=0.25, random_state=42)
iso.fit(np.column_stack([normal_lats, normal_lngs]))

scores = iso.decision_function(df[["latitude", "longitude"]].values)
df["ai_flagged"] = scores < -0.05
df["is_fraud"]   = df["is_bot"] | df["ai_flagged"]

clean = df[~df["is_fraud"]].copy()
dirty = df[ df["is_fraud"]].copy()

now = datetime.utcnow().isoformat()

# ── Insert clean events ───────────────────────────────────────────────────
cols = ["event_id","timestamp","device_id","user_id","latitude","longitude",
        "pickup_zone","is_bot","event_type"]
execute_values(cur,
    f"INSERT INTO bronze.ride_events ({','.join(cols)}, ingested_at) VALUES %s",
    [(*row, now) for row in clean[cols].itertuples(index=False, name=None)],
    page_size=500,
)
print(f"✅ Inserted {len(clean):,} clean events → bronze.ride_events")

# ── Insert DLQ ───────────────────────────────────────────────────────────
execute_values(cur,
    f"INSERT INTO bronze.dead_letter_queue ({','.join(cols)}, flagged_at) VALUES %s",
    [(*row, now) for row in dirty[cols].itertuples(index=False, name=None)],
    page_size=500,
)
print(f"🚫 Inserted {len(dirty):,} fraudulent events → bronze.dead_letter_queue")

# ── Compute + insert surge zones ──────────────────────────────────────────
surge = (clean.groupby("pickup_zone")
               .size()
               .reset_index(name="real_demand"))
surge["surge_multiplier"] = (surge["real_demand"] / 500).clip(upper=4.0)
surge["snapshot_at"] = now

execute_values(cur,
    "INSERT INTO silver.surge_zones (pickup_zone,real_demand,surge_multiplier,snapshot_at) VALUES %s",
    list(surge.itertuples(index=False, name=None)),
    page_size=100,
)
print(f"📊 Inserted {len(surge)} surge zone records → silver.surge_zones")

conn.commit()
cur.close()
conn.close()
print("\n🎉 Done! Open dashboard at http://localhost:8501")
