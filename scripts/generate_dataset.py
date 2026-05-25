"""
RideGuard AI — Synthetic Dataset Generator
==========================================
Run this ONCE to create a realistic seed dataset in ./data/
No external download required — generates 50,000 ride events locally.

Usage:
    pip install pandas numpy faker
    python scripts/generate_dataset.py
"""

import random
import uuid
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from faker import Faker

fake = Faker("en_IN")
rng  = np.random.default_rng(42)

HOTSPOTS = {
    "Koregaon_Park": (18.5362, 73.8942),
    "Hinjewadi":     (18.5912, 73.7389),
    "Shivajinagar":  (18.5308, 73.8475),
    "Hadapsar":      (18.5018, 73.9260),
    "Kothrud":       (18.5074, 73.8077),
}

DEVICE_POOL = [str(uuid.uuid4()) for _ in range(500)]
BOT_DEVICES = [f"bot-device-{i:03d}" for i in range(20)]

N = 50_000
records = []

base_time = datetime(2026, 1, 1, 6, 0, 0)

for i in range(N):
    zone = random.choice(list(HOTSPOTS))
    lat, lng = HOTSPOTS[zone]
    is_bot = random.random() < 0.28      # 28 % fraudulent

    if is_bot:
        device_id = random.choice(BOT_DEVICES)
        lat += rng.uniform(-0.0005, 0.0005)
        lng += rng.uniform(-0.0005, 0.0005)
    else:
        device_id = random.choice(DEVICE_POOL)
        lat += rng.normal(0, 0.01)
        lng += rng.normal(0, 0.01)

    ts = base_time + timedelta(seconds=i * 1.8 + rng.uniform(0, 1))

    records.append({
        "event_id":    str(uuid.uuid4()),
        "timestamp":   ts.isoformat(),
        "device_id":   device_id,
        "user_id":     str(uuid.uuid4()),
        "latitude":    round(lat, 6),
        "longitude":   round(lng, 6),
        "pickup_zone": zone,
        "is_bot":      is_bot,
        "event_type":  "ride_request",
    })

df = pd.DataFrame(records)
df.to_csv("data/ride_events_seed.csv", index=False)

print(f"✅ Generated {len(df):,} events → data/ride_events_seed.csv")
print(f"   Real rides : {(~df['is_bot']).sum():,}")
print(f"   Bot events : {df['is_bot'].sum():,}  ({df['is_bot'].mean()*100:.1f}%)")
print(f"   Zones      : {df['pickup_zone'].value_counts().to_dict()}")
