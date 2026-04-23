# Part 4 — Value Model Integration

## 1. Incorporating Model Scores into the BigQuery Query

The audience query from Part 1 is extended with an `INNER JOIN` against the scoring table. Using `INNER JOIN` (rather than `LEFT JOIN`) means renters who have no score row are silently excluded — the conservative choice when data quality is uncertain.

```sql
-- DECLARE/SET evaluated once at script start — deterministic and enables
-- BigQuery partition pruning on scored_at and event_timestamp.
DECLARE run_ts          TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE score_threshold FLOAT64   DEFAULT 0.3;  -- override per segment at call time

WITH search_counts AS ( ... ),  -- unchanged from Part 1

-- Filter scores to only today's run to ensure freshness
latest_scores AS (
  SELECT renter_id, predicted_conversion_probability
  FROM ml_predictions.renter_send_scores
  WHERE DATE(scored_at) = DATE(run_ts)
)

SELECT
  rp.renter_id,
  rp.email,
  rp.phone,
  rp.last_login,
  sc.search_count,
  TIMESTAMP_DIFF(run_ts, rp.last_login, DAY) AS days_since_login
FROM renter_profiles rp
INNER JOIN search_counts sc    ON sc.renter_id = rp.renter_id
INNER JOIN latest_scores ls    ON ls.renter_id = rp.renter_id  -- excludes unscored renters
LEFT  JOIN suppression_list sl ON sl.renter_id = rp.renter_id
WHERE rp.subscription_status = 'churned'
  AND rp.last_login < TIMESTAMP_SUB(run_ts, INTERVAL 30 DAY)
  AND rp.phone IS NOT NULL AND rp.phone != ''
  AND rp.sms_consent = TRUE
  AND (rp.dnd_until IS NULL OR rp.dnd_until < run_ts)
  AND sl.renter_id IS NULL
  AND ls.predicted_conversion_probability > score_threshold
```

`score_threshold` is a script-level variable — the DAG can override it per segment by passing a `SET score_threshold = 0.5;` prefix before executing, no SQL file change needed.

---

## 2. Multi-Model Architecture (Second Model in 6 Weeks)

Rather than hardcoding model configuration in the DAG or the query, segment config lives in a YAML block that any downstream consumer can parse — BigQuery scripting, Python, Airflow Variables, or a config table populated by a CI/CD pipeline. A single `git push` changes thresholds or adds a segment with no DAG redeploy.

```yaml
# config/segment_models.yaml
segments:
  - id: churned_reactivation
    model_table: ml_predictions.renter_send_scores
    threshold: 0.3
    sms_template: reactivation_v2

  - id: at_risk_retention          # second model, expected in 6 weeks
    model_table: ml_predictions.at_risk_scores
    threshold: 0.5
    sms_template: retention_v1
```

The Airflow DAG reads this config at runtime, loops over segments, and runs the audience query + send for each one. No rearchitecture is needed to onboard the second model — add a YAML entry, deploy config, done.

---

## 3. Adding a Model Freshness Sensor to the DAG

A `BigQuerySensor` polls the scoring table until today's scores are available before `build_audience` runs:

```python
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTablePartitionExistenceSensor

check_scores_fresh = BigQueryTablePartitionExistenceSensor(
    task_id="check_model_scores_fresh",
    project_id=BQ_PROJECT,
    dataset_id="ml_predictions",
    table_id="renter_send_scores",
    partition_id="{{ ds_nodash }}",   # assumes table is date-partitioned
    poke_interval=300,                # poll every 5 minutes
    timeout=7200,                     # wait up to 2 hours before failing
    mode="poke",
)

check_scores_fresh >> build_audience()
```

If the scoring table is not date-partitioned, a `BigQuerySensor` using a SQL check is equivalent:

```python
sql = """
  SELECT COUNT(1) > 0
  FROM ml_predictions.renter_send_scores
  WHERE DATE(scored_at) = '{{ ds }}'
"""
```

---

## 4. Handling a Delayed Model Scoring Job

**Default: fail closed.** If the sensor times out (model job hasn't produced scores within 2 hours of the DAG start, i.e., by 7 AM UTC), the DAG fails and an SLA-miss Slack alert fires. This is the safe default: sending to an unscored audience wastes send volume on low-conversion renters and may harm deliverability metrics.

**Optional fallback: fail open with alert.** For time-sensitive campaigns where missing a run has significant revenue impact, a DAG param `allow_score_fallback` (default `False`) can be set to `True` at trigger time. When the sensor times out with this flag enabled, the pipeline skips the score JOIN and sends to the full baseline audience, with a Slack alert tagging the run as `unscored`. The business tradeoff is explicit: precision is sacrificed for reach.

**Observability hook.** Regardless of which path is taken, the sensor emits a `lifecycle.model.scoring_latency_minutes` metric measuring how long between DAG start and scores becoming available. Alerting on this metric (e.g., P95 > 90 minutes) provides early warning before model delays start causing DAG failures.

```
Business tradeoff summary:
  Fail closed  → 0 sends, 0 revenue, full data quality
  Fail open    → full-volume sends, ~60% wasted on low-probability renters,
                 risk of deliverability degradation from uninterested recipients
```

The right default depends on campaign economics. For most lifecycle channels, fail closed is correct until the team has established a clear fallback SLA with the data science team.
