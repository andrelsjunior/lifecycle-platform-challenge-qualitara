# Extras — Good Ideas Out of Scope

## BigQuery Campaign Audit / Reporting Table

A `campaign_send_log` BQ table would allow querying historical send volumes, failure rates, and dedup ratios across campaign runs without relying on Airflow logs or Datadog.

Schema sketch:
```sql
CREATE TABLE lifecycle.campaign_send_log (
  campaign_id       STRING,
  run_date          DATE,
  total_sent        INT64,
  total_failed      INT64,
  total_skipped     INT64,
  elapsed_seconds   FLOAT64,
  logged_at         TIMESTAMP
);
```

The DAG `notify` task would insert a row here before (or instead of) the Slack notification. Enables trend dashboards in Looker/Data Studio and powers the audience anomaly baseline check without needing to scan staging table history.

Not included in the submission to avoid scope creep, but would be the first addition in a production hardening sprint.

---

## Dry-Run Mode for Manual Re-triggers

A DAG param `dry_run=True` that runs the full pipeline (audience query, validation, dedup check) but skips the actual `esp_client.send_batch` calls. Logs what would have been sent. Useful for:
- Validating audience before a first send to a new segment
- Auditing after an incident without risk of sending

---

## Configurable Batch Size

`BATCH_SIZE` is currently hardcoded at 100 (the ESP's documented maximum). If the ESP API changes or a different provider is used, this should be an environment variable or Airflow Variable rather than a source code constant.
