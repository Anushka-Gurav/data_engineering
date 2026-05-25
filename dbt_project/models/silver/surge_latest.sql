-- Silver model: latest surge multiplier per zone

{{ config(materialized='table') }}

WITH latest AS (
    SELECT
        pickup_zone,
        real_demand,
        surge_multiplier,
        snapshot_at,
        ROW_NUMBER() OVER (PARTITION BY pickup_zone ORDER BY snapshot_at DESC) AS rn
    FROM {{ source('silver_raw', 'surge_zones') }}
)
SELECT
    pickup_zone,
    real_demand,
    LEAST(surge_multiplier, 4.0)     AS surge_multiplier,  -- cap at 4x
    snapshot_at
FROM latest
WHERE rn = 1
