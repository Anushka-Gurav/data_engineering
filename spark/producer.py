"""
RideGuard AI — Kafka Producer
Simulates a realistic mix of:
  • Genuine ride requests  (~70 %)
  • Bot / GPS-spoofed requests (~30 %)  ← the "Ghost Surge" attackers
"""

import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker("en_IN")

# ── Pune hotspot coordinates ──────────────────────────────────────────────
HOTSPOTS = {
    "Koregaon_Park":   (18.5362, 73.8942),
    "Hinjewadi":       (18.5912, 73.7389),
    "Shivajinagar":    (18.5308, 73.8475),
    "Hadapsar":        (18.5018, 73.9260),
    "Kothrud":         (18.5074, 73.8077),
}

DEVICE_POOL = [str(uuid.uuid4()) for _ in range(200)]   # real devices
BOT_DEVICES  = [str(uuid.uuid4())[:8] + "-0000-0000-0000-" + "b0t" * 4
                for _ in range(10)]                       # 10 bot device IDs

def real_request(hotspot_name, base_lat, base_lng) -> dict:
    """Authentic human ride request with realistic GPS jitter."""
    return {
        "event_id":    str(uuid.uuid4()),
        "timestamp":   datetime.utcnow().isoformat(),
        "device_id":   random.choice(DEVICE_POOL),
        "user_id":     str(uuid.uuid4()),
        "latitude":    round(base_lat  + random.uniform(-0.01, 0.01), 6),
        "longitude":   round(base_lng + random.uniform(-0.01, 0.01), 6),
        "pickup_zone": hotspot_name,
        "is_bot":      False,                  # ground truth label
        "event_type":  "ride_request",
    }


def bot_request(hotspot_name, base_lat, base_lng) -> dict:
    """GPS-spoofed bot request: same device, impossible jumps, cluster coords."""
    bot_device = random.choice(BOT_DEVICES)
    # Bots cluster tightly — tiny variance to fake "50 people at one spot"
    return {
        "event_id":    str(uuid.uuid4()),
        "timestamp":   datetime.utcnow().isoformat(),
        "device_id":   bot_device,
        "user_id":     str(uuid.uuid4()),      # random user each time
        "latitude":    round(base_lat  + random.uniform(-0.0005, 0.0005), 6),
        "longitude":   round(base_lng + random.uniform(-0.0005, 0.0005), 6),
        "pickup_zone": hotspot_name,
        "is_bot":      True,
        "event_type":  "ride_request",
    }


def main():
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print("🚗 RideGuard Producer started — sending to topic: ride_requests")
    print("   Press Ctrl+C to stop.\n")

    sent = 0
    while True:
        zone, (lat, lng) = random.choice(list(HOTSPOTS.items()))

        # Simulate a Ghost Surge burst every ~50 events
        if sent % 50 == 0 and sent > 0:
            print(f"⚠️  GHOST SURGE BURST at {zone}  —  sending 20 bot requests!")
            for _ in range(20):
                msg = bot_request(zone, lat, lng)
                producer.send("ride_requests", value=msg)
                sent += 1
        else:
            # Normal traffic: 70 % real, 30 % bot
            is_attack = random.random() < 0.30
            msg = bot_request(zone, lat, lng) if is_attack else real_request(zone, lat, lng)
            producer.send("ride_requests", value=msg)
            sent += 1

        if sent % 10 == 0:
            print(f"   Sent {sent} events …")

        time.sleep(random.uniform(0.05, 0.2))   # ~5-20 events / second


if __name__ == "__main__":
    main()
