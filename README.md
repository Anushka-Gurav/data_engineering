# 🛡️ RideGuard AI — Complete Setup Guide
### Real-Time Fraud Detection & Self-Healing Surge Engine
**Zero Cost · Zero Cloud · Runs 100% on your laptop**

---

## 🗂️ Project Structure

```
rideguard/
├── docker-compose.yml          # Spins up all services
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── producer.py             # Kafka event simulator
│   └── fraud_engine.py         # PySpark + Isolation Forest AI
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                  # Streamlit dashboard
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── silver/surge_latest.sql
│       ├── gold/revenue_saved.sql
│       └── sources.yml
├── scripts/
│   ├── init_db.sql             # Auto-runs on first Postgres start
│   ├── generate_dataset.py     # Creates 50K synthetic ride events
│   └── load_csv_to_postgres.py # Loads CSV → Postgres (offline mode)
└── data/                       # CSVs go here
```

---

## ✅ Prerequisites (All Free)

| Tool | Version | Install |
|------|---------|---------|
| Docker Desktop | Latest | https://www.docker.com/products/docker-desktop |
| Python | 3.10+ | https://www.python.org/downloads/ |
| VS Code | Any | Already installed ✓ |

**Minimum hardware:** 8 GB RAM, 4 GB free disk

---

## 🚀 PART A — Quick Start (Offline / No Kafka, 5 minutes)

> **Perfect for testing the dashboard and dbt models first.**

### Step 1 — Start core services

```bash
cd rideguard
docker compose up -d postgres dashboard
```

Wait ~20 seconds for Postgres to initialise.

### Step 2 — Generate the dataset

```bash
pip install pandas numpy faker
python scripts/generate_dataset.py
```

Output: `data/ride_events_seed.csv` with 50,000 synthetic Pune ride events.
**No external download needed.** Dataset is generated locally.

### Step 3 — Load data into Postgres

```bash
pip install psycopg2-binary scikit-learn
python scripts/load_csv_to_postgres.py
```

This runs the Isolation Forest AI model and splits events into:
- `bronze.ride_events` — clean rides
- `bronze.dead_letter_queue` — blocked ghost requests
- `silver.surge_zones` — surge multipliers per zone

### Step 4 — Open the Dashboard

Open your browser: **http://localhost:8501**

You'll see the live dashboard with KPIs, surge heatmap, and fraud charts. ✅

---

## 🔥 PART B — Full Real-Time Pipeline (Kafka + Spark)

### Step 1 — Start all services

```bash
cd rideguard
docker compose up -d
```

Wait ~60 seconds. All 6 containers start:

| Container | Purpose | Port |
|-----------|---------|------|
| `rideguard_zookeeper` | Kafka coordinator | 2181 |
| `rideguard_kafka` | Message broker | 9092 |
| `rideguard_kafka_ui` | Visual Kafka console | **8080** |
| `rideguard_spark` | AI fraud engine | — |
| `rideguard_postgres` | Medallion warehouse | 5432 |
| `rideguard_dashboard` | Streamlit dashboard | **8501** |

### Step 2 — Create Kafka topic

```bash
docker exec rideguard_kafka \
  kafka-topics --create \
  --topic ride_requests \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Step 3 — Install Python deps for local scripts

```bash
cd spark
pip install -r requirements.txt
```

### Step 4 — Start the Fraud Detection Engine

```bash
# Run INSIDE the spark container
docker exec -it rideguard_spark bash

# Inside container:
python fraud_engine.py
```

Keep this terminal open. You'll see batch logs like:
```
Batch 1: 47 events | ✅ 33 clean | 🚫 14 blocked
```

### Step 5 — Start the Ride Request Producer

Open a **new terminal**:

```bash
cd spark
python producer.py
```

This streams real + bot ride events to Kafka at ~10 events/second.
Every 50 events, a Ghost Surge attack is simulated.

### Step 6 — Watch it all in the browser

| URL | What you see |
|-----|-------------|
| http://localhost:8501 | 🛡️ RideGuard Dashboard |
| http://localhost:8080 | 📨 Kafka UI (messages flowing) |

---

## 🧱 PART C — dbt Medallion Models

Run dbt to transform Bronze → Silver → Gold:

```bash
docker exec -it rideguard_dbt bash

# Inside container:
dbt debug        # confirm connection
dbt run          # build all models
dbt test         # run data quality tests
dbt docs generate && dbt docs serve --port 8090
```

View lineage docs at: **http://localhost:8090**

---

## 🏗️ Architecture Overview

```
[Fake Ride Apps / GPS Spoofers]
          │
          ▼
   ┌─────────────┐
   │ Apache Kafka │  ← Ingestion Gateway (ride_requests topic)
   └──────┬──────┘
          │  Structured Streaming
          ▼
   ┌───────────────────────┐
   │  PySpark Fraud Engine  │
   │  ┌─────────────────┐  │
   │  │ Isolation Forest│  │  ← AI Anomaly Detection
   │  └─────────────────┘  │
   └───────┬───────┬───────┘
           │       │
    Clean  │       │  Fraudulent
           ▼       ▼
   ┌────────────┐ ┌──────────────┐
   │   Bronze   │ │ Dead Letter  │
   │ride_events │ │  Queue (DLQ) │  ← Data Hospital
   └────────────┘ └──────────────┘
          │
          ▼
   ┌────────────┐
   │   Silver   │  ← dbt transforms
   │surge_zones │
   └────────────┘
          │
          ▼
   ┌──────────────┐
   │     Gold     │  ← Revenue Saved, Heatmap views
   │revenue_saved │
   └──────────────┘
          │
          ▼
   ┌────────────────┐
   │  Streamlit     │  ← Executive Dashboard
   │  Dashboard     │    http://localhost:8501
   └────────────────┘
```

---

## 🛑 Stopping Everything

```bash
docker compose down          # stop containers, keep data
docker compose down -v       # stop + delete all data (full reset)
```

---

## ❓ Troubleshooting

| Problem | Fix |
|---------|-----|
| Port 8501 already in use | `docker compose down` then retry |
| Kafka connection refused | Wait 30s after `docker compose up` |
| `psycopg2` install fails | Use `pip install psycopg2-binary` not `psycopg2` |
| Spark OOM error | Increase Docker memory to 6GB in Docker Desktop settings |
| Dashboard shows no data | Run Part A steps 2-3 first |

---

## 📦 Tech Stack (All Free & Open Source)

| Component | Tool | Cost |
|-----------|------|------|
| Streaming | Apache Kafka | ₹0 |
| AI Engine | PySpark + Scikit-Learn | ₹0 |
| Warehouse | PostgreSQL | ₹0 |
| Transform | dbt Core | ₹0 |
| Dashboard | Streamlit + Plotly | ₹0 |
| Container | Docker | ₹0 |
| **Total** | | **₹0** |

---

*RideGuard AI · 2026 Data Engineering Portfolio · Pune, Maharashtra*
