-- Gold model: revenue_saved
-- Aggregates ghost requests blocked per hour and calculates revenue protected

{{ config(materialized='table') }}

SELECT
    DATE_TRUNC('hour', flagged_at)       AS hour,
    pickup_zone,
    COUNT(*)                             AS ghost_requests_blocked,
    COUNT(*) * 50                        AS revenue_saved_inr,
    SUM(COUNT(*)) OVER (
        ORDER BY DATE_TRUNC('hour', flagged_at)
    )                                    AS cumulative_blocked
FROM {{ source('bronze', 'dead_letter_queue') }}
GROUP BY 1, 2
ORDER BY 1 DESC
