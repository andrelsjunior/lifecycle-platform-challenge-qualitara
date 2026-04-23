-- SMS Reactivation Campaign — Audience Segmentation
--
-- DECLARE/SET evaluated once at script start — stricter idempotency than a
-- CTE (which could re-evaluate per reference) and lets BigQuery prune
-- event_timestamp partitions correctly at parse time.
--
-- Suppression exclusion uses NOT EXISTS (semi-join) rather than LEFT JOIN + IS NULL
-- to avoid fan-out when suppression_list has multiple rows per renter_id, and to
-- remain safe if any suppression_list.renter_id is NULL (NOT IN would silently
-- return zero rows in that case).
--
-- QUALIFY deduplicates renter_profiles on renter_id, keeping the most recent
-- profile row, before any row reaches the output.
--
-- Returns: renter_id, email, phone, last_login, search_count, days_since_login

DECLARE run_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

WITH search_counts AS (
  SELECT
    renter_id,
    COUNT(*) AS search_count
  FROM renter_activity
  WHERE event_type = 'search'
    AND event_timestamp >= TIMESTAMP_SUB(run_ts, INTERVAL 90 DAY)
  GROUP BY renter_id
  HAVING COUNT(*) >= 3
)

SELECT
  rp.renter_id,
  rp.email,
  rp.phone,
  rp.last_login,
  sc.search_count,
  TIMESTAMP_DIFF(run_ts, rp.last_login, DAY) AS days_since_login
FROM renter_profiles rp
INNER JOIN search_counts sc ON sc.renter_id = rp.renter_id
WHERE rp.subscription_status = 'churned'
  AND rp.last_login < TIMESTAMP_SUB(run_ts, INTERVAL 30 DAY)
  AND rp.phone IS NOT NULL
  AND rp.phone != ''
  AND rp.sms_consent = TRUE
  AND (rp.dnd_until IS NULL OR rp.dnd_until < run_ts)
  AND NOT EXISTS (
    SELECT 1 FROM suppression_list sl WHERE sl.renter_id = rp.renter_id
  )
QUALIFY ROW_NUMBER() OVER (PARTITION BY rp.renter_id ORDER BY rp.created_at DESC) = 1
