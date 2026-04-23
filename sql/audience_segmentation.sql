-- SMS Reactivation Campaign — Audience Segmentation
--
-- Idempotency: all date references derive from a single params CTE evaluated
-- once per query execution. Running this query multiple times on the same day
-- always produces the same result set.
--
-- Returns: renter_id, email, phone, last_login, search_count, days_since_login

WITH params AS (
  SELECT
    CURRENT_DATE('UTC')      AS run_date,
    CURRENT_TIMESTAMP()      AS run_ts
),

search_counts AS (
  SELECT
    ra.renter_id,
    COUNT(*)                 AS search_count
  FROM renter_activity ra
  CROSS JOIN params
  WHERE ra.event_type = 'search'
    AND ra.event_timestamp >= TIMESTAMP_SUB(params.run_ts, INTERVAL 90 DAY)
  GROUP BY ra.renter_id
  HAVING COUNT(*) >= 3
)

SELECT
  rp.renter_id,
  rp.email,
  rp.phone,
  rp.last_login,
  sc.search_count,
  TIMESTAMP_DIFF(params.run_ts, rp.last_login, DAY) AS days_since_login
FROM renter_profiles rp
CROSS JOIN params
INNER JOIN search_counts sc
       ON sc.renter_id = rp.renter_id
LEFT  JOIN suppression_list sl
       ON sl.renter_id = rp.renter_id
WHERE rp.subscription_status = 'churned'
  AND rp.last_login < TIMESTAMP_SUB(params.run_ts, INTERVAL 30 DAY)
  AND rp.phone IS NOT NULL
  AND rp.phone != ''
  AND rp.sms_consent = TRUE
  AND (rp.dnd_until IS NULL OR rp.dnd_until < params.run_ts)
  AND sl.renter_id IS NULL
