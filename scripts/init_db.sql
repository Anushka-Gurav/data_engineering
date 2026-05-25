-- RideGuard AI — Medallion Warehouse DDL
-- Runs automatically when PostgreSQL container first starts

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ── BRONZE: raw clean events ───────────────────────────────────────────
CREATE TABLE IF NOT EXISTS bronze.ride_events (
    event_id     TEXT,
    timestamp    TEXT,
    device_id    TEXT,
    user_id      TEXT,
    latitude     DOUBLE PRECISION,
    longitude    DOUBLE PRECISION,
    pickup_zone  TEXT,
    is_bot       BOOLEAN,
    event_type   TEXT,
    ingested_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ── BRONZE: Data Hospital (dirty / blocked events) ────────────────────
CREATE TABLE IF NOT EXISTS bronze.dead_letter_queue (
    event_id    TEXT,
    timestamp   TEXT,
    device_id   TEXT,
    user_id     TEXT,
    latitude    DOUBLE PRECISION,
    longitude   DOUBLE PRECISION,
    pickup_zone TEXT,
    is_bot      BOOLEAN,
    event_type  TEXT,
    flagged_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ── SILVER: per-zone surge signal ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS silver.surge_zones (
    pickup_zone       TEXT,
    real_demand       BIGINT,
    surge_multiplier  DOUBLE PRECISION,
    snapshot_at       TIMESTAMPTZ DEFAULT NOW()
);

-- ── GOLD: revenue saved view ──────────────────────────────────────────
CREATE OR REPLACE VIEW gold.revenue_saved AS
SELECT
    DATE_TRUNC('minute', flagged_at)           AS minute,
    COUNT(*)                                   AS ghost_requests_blocked,
    -- Assume each ghost surge costs ₹50 revenue (customer churn)
    COUNT(*) * 50                              AS revenue_saved_inr,
    SUM(COUNT(*)) OVER (ORDER BY DATE_TRUNC('minute', flagged_at))
                                               AS cumulative_blocked
FROM bronze.dead_letter_queue
GROUP BY 1
ORDER BY 1 DESC;

-- ── GOLD: surge heatmap view ──────────────────────────────────────────
CREATE OR REPLACE VIEW gold.surge_heatmap AS
SELECT
    pickup_zone,
    AVG(real_demand)                           AS avg_demand,
    MAX(surge_multiplier)                      AS peak_surge,
    MAX(snapshot_at)                           AS last_seen
FROM silver.surge_zones
GROUP BY pickup_zone;

-- ── GOLD: fraud summary ───────────────────────────────────────────────
CREATE OR REPLACE VIEW gold.fraud_summary AS
SELECT
    DATE_TRUNC('minute', ingested_at)          AS minute,
    pickup_zone,
    COUNT(*)                                   AS clean_requests
FROM bronze.ride_events
GROUP BY 1, 2
ORDER BY 1 DESC;
