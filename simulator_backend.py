"""
RideGuard AI — Real Simulator Backend
======================================
Flask API that serves simulator_real.html AND handles all API calls.
Every button click ACTUALLY inserts into Postgres and sends to Kafka.

Run:
    pip install flask flask-cors psycopg2-binary kafka-python
    python simulator_backend.py

Then open browser at: http://localhost:5000
"""

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS
import psycopg2
import psycopg2.extras
import uuid
import random
from datetime import datetime
import os

# ── Try Kafka — optional, works without it too ────────────────────────────
try:
    from kafka import KafkaProducer
    import json
    kafka_producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    KAFKA_OK = True
    print("✅ Kafka connected")
except Exception as e:
    kafka_producer = None
    KAFKA_OK = False
    print(f"⚠️  Kafka unavailable — writing directly to Postgres only")

app = Flask(__name__)
CORS(app)

ZONES = {
    "Koregaon_Park":  (18.5362, 73.8942),
    "Hinjewadi":      (18.5912, 73.7389),
    "Shivajinagar":   (18.5308, 73.8475),
    "Hadapsar":       (18.5018, 73.9260),
    "Kothrud":        (18.5074, 73.8077),
}

# ── Serve simulator HTML directly from Flask ──────────────────────────────
@app.route("/")
def index():
    return send_from_directory(os.path.dirname(os.path.abspath(__file__)), "simulator_real.html")

# ── DB helpers ────────────────────────────────────────────────────────────
def get_conn():
    return psycopg2.connect(
        host="localhost", port=5432,
        user="rideguard", password="rideguard123",
        dbname="rideguard_db"
    )

def send_to_kafka(event):
    if KAFKA_OK and kafka_producer:
        try:
            kafka_producer.send("ride_requests", value=event)
        except Exception:
            pass

def insert_clean(zone, n=1):
    conn = get_conn()
    cur  = conn.cursor()
    lat, lng = ZONES.get(zone, (18.52, 73.86))
    events = []
    for _ in range(n):
        event = {
            "event_id":    str(uuid.uuid4()),
            "timestamp":   datetime.utcnow().isoformat(),
            "device_id":   str(uuid.uuid4()),
            "user_id":     str(uuid.uuid4()),
            "latitude":    round(lat  + random.uniform(-0.01, 0.01), 6),
            "longitude":   round(lng  + random.uniform(-0.01, 0.01), 6),
            "pickup_zone": zone,
            "is_bot":      False,
            "event_type":  "ride_request",
        }
        send_to_kafka(event)
        cur.execute("""
            INSERT INTO bronze.ride_events
            (event_id,timestamp,device_id,user_id,latitude,longitude,
             pickup_zone,is_bot,event_type,ingested_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (event["event_id"], event["timestamp"], event["device_id"],
              event["user_id"], event["latitude"], event["longitude"],
              event["pickup_zone"], event["is_bot"], event["event_type"],
              datetime.utcnow()))
        events.append(event)

    cur.execute("""
        INSERT INTO silver.surge_zones
            (pickup_zone, real_demand, surge_multiplier, snapshot_at)
        SELECT pickup_zone,
               COUNT(*) AS real_demand,
               LEAST(COUNT(*) / 500.0, 4.0) AS surge_multiplier,
               NOW()
        FROM bronze.ride_events
        WHERE pickup_zone = %s
        GROUP BY pickup_zone
    """, (zone,))

    conn.commit()
    cur.close()
    conn.close()
    return events

def insert_bots(zone, n=1):
    conn = get_conn()
    cur  = conn.cursor()
    lat, lng = ZONES.get(zone, (18.52, 73.86))
    events = []
    for _ in range(n):
        event = {
            "event_id":    str(uuid.uuid4()),
            "timestamp":   datetime.utcnow().isoformat(),
            "device_id":   f"bot-device-{random.randint(1,10):02d}",
            "user_id":     str(uuid.uuid4()),
            "latitude":    round(lat  + random.uniform(-0.0005, 0.0005), 6),
            "longitude":   round(lng  + random.uniform(-0.0005, 0.0005), 6),
            "pickup_zone": zone,
            "is_bot":      True,
            "event_type":  "ride_request",
        }
        send_to_kafka(event)
        cur.execute("""
            INSERT INTO bronze.dead_letter_queue
            (event_id,timestamp,device_id,user_id,latitude,longitude,
             pickup_zone,is_bot,event_type,flagged_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (event["event_id"], event["timestamp"], event["device_id"],
              event["user_id"], event["latitude"], event["longitude"],
              event["pickup_zone"], event["is_bot"], event["event_type"],
              datetime.utcnow()))
        events.append(event)

    conn.commit()
    cur.close()
    conn.close()
    return events

# ── API Routes ────────────────────────────────────────────────────────────

@app.route("/api/send_clean", methods=["POST"])
def api_send_clean():
    data = request.json or {}
    zone = data.get("zone") or random.choice(list(ZONES.keys()))
    n    = int(data.get("n", 1))
    insert_clean(zone, n)
    return jsonify({"status": "ok", "inserted": n, "zone": zone,
                    "kafka": KAFKA_OK, "type": "clean"})

@app.route("/api/send_bot", methods=["POST"])
def api_send_bot():
    data = request.json or {}
    zone = data.get("zone") or random.choice(list(ZONES.keys()))
    n    = int(data.get("n", 1))
    insert_bots(zone, n)
    return jsonify({"status": "ok", "inserted": n, "zone": zone,
                    "kafka": KAFKA_OK, "type": "bot"})

@app.route("/api/ghost_surge", methods=["POST"])
def api_ghost_surge():
    data = request.json or {}
    zone = data.get("zone") or random.choice(list(ZONES.keys()))
    n    = int(data.get("n", 50))
    insert_bots(zone, n)
    return jsonify({
        "status":          "ok",
        "blocked":         n,
        "zone":            zone,
        "kafka":           KAFKA_OK,
        "surge_prevented": "4x → 1.2x",
        "revenue_saved":   n * 50,
    })

@app.route("/api/stats", methods=["GET"])
def api_stats():
    try:
        conn  = get_conn()
        cur   = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM bronze.ride_events")
        clean = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM bronze.dead_letter_queue")
        bots  = cur.fetchone()[0]
        cur.execute("""
            SELECT pickup_zone, COUNT(*) AS demand
            FROM bronze.ride_events
            GROUP BY pickup_zone
            ORDER BY demand DESC
        """)
        zones = [{"zone": r[0], "demand": r[1]} for r in cur.fetchall()]
        cur.close()
        conn.close()
        total = clean + bots
        return jsonify({
            "clean":         clean,
            "bots":          bots,
            "total":         total,
            "fraud_rate":    round(bots / total * 100, 1) if total else 0,
            "revenue_saved": bots * 50,
            "zones":         zones,
            "kafka":         KAFKA_OK,
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/recent_events", methods=["GET"])
def api_recent_events():
    try:
        conn = get_conn()
        cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            (SELECT event_id, pickup_zone, latitude, longitude,
                    'clean' AS type, ingested_at AS ts
             FROM bronze.ride_events
             ORDER BY ingested_at DESC LIMIT 10)
            UNION ALL
            (SELECT event_id, pickup_zone, latitude, longitude,
                    'bot' AS type, flagged_at AS ts
             FROM bronze.dead_letter_queue
             ORDER BY flagged_at DESC LIMIT 10)
            ORDER BY ts DESC
        """)
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# ── Start ─────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\n" + "="*50)
    print("  🛡️  RideGuard AI — Simulator Backend")
    print("="*50)
    print(f"  Kafka  : {'✅ connected' if KAFKA_OK else '⚠️  not available'}")
    print(f"  Open   : http://localhost:5000")
    print("="*50 + "\n")
    app.run(host="0.0.0.0", port=5000, debug=False)