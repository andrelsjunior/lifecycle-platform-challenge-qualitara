# Extras — Good Ideas Out of Scope

Ideas captured here are production-worthy but excluded from the submission to avoid scope creep.
Each would be a focused follow-up sprint.

---

## Phone Number Validation (E.164 format)

The current SQL filter (`phone IS NOT NULL AND phone != ''`) passes malformed numbers to the
ESP — "+1 (555) 867-5309", "5558675309", "N/A" all clear it. The ESP will either reject the
batch, silently discard those recipients, or attempt delivery to an unparseable string. For SMS,
E.164 is the canonical format (`^\+[1-9]\d{1,14}$`) and should be a hard gate in the query:

```sql
AND REGEXP_CONTAINS(rp.phone, r'^\+[1-9]\d{1,14}$')
```

In practice, a separate normalisation step upstream (ETL or ingestion layer) that stores numbers
in E.164 at write time is cleaner than filtering at query time — it surfaces the data quality
problem at the source rather than silently shrinking the audience on every run.

---

## BQ-Backed Dedup State (replaces file-based sent log)

The current `sent_renters.json` approach breaks under worker migration, manual replays, and DAG
backfills — any scenario where the file is absent or stale. A production hardening would write
send confirmations to a BigQuery table instead, partitioned by `sent_at` so the DAG can
efficiently rebuild dedup state at run start with a single partition scan.

Schema sketch:
```sql
CREATE TABLE lifecycle.campaign_sends (
  campaign_id  STRING    NOT NULL,
  renter_id    STRING    NOT NULL,
  sent_at      TIMESTAMP NOT NULL,
  batch_index  INT64,
  status_code  INT64
)
PARTITION BY DATE(sent_at)
CLUSTER BY campaign_id;
```

DAG task 3 (`send_campaign`) would query:
```sql
SELECT renter_id
FROM lifecycle.campaign_sends
WHERE campaign_id = @campaign_id
  AND DATE(sent_at) = CURRENT_DATE('UTC')
```
to rebuild `sent_ids` before calling `execute_campaign_send`, entirely removing the file
dependency. Replays and backfills work correctly without manual file management.

---

## Dead-Letter Queue for Failed Batches

Failed batches currently surface only in logs. A `campaign_send_failures` BQ table would act
as a structured dead-letter queue — queryable, alertable, and replayable without digging through
Airflow logs.

```sql
CREATE TABLE lifecycle.campaign_send_failures (
  campaign_id   STRING,
  renter_ids    ARRAY<STRING>,
  failure_type  STRING,   -- 'http_error' | '429_exhausted' | 'network_error'
  status_code   INT64,
  failed_at     TIMESTAMP,
  batch_index   INT64
)
PARTITION BY DATE(failed_at);
```

A companion DAG or manual query can then replay specific failed batches without re-running the
full pipeline.

---

## Audit / Reporting Table

A `campaign_run_log` table capturing per-run summaries powers trend dashboards and provides
the historical baseline for the audience anomaly check (replacing the hardcoded `MAX_AUDIENCE_SIZE`).

```sql
CREATE TABLE lifecycle.campaign_run_log (
  campaign_id      STRING,
  run_date         DATE,
  total_sent       INT64,
  total_failed     INT64,
  total_skipped    INT64,
  audience_size    INT64,
  elapsed_seconds  FLOAT64,
  logged_at        TIMESTAMP
)
PARTITION BY run_date;
```

The `validate_audience` task would query the rolling 7-day average from this table instead of
using a static ceiling.

---

## Local Development — Docker Compose + Airflow

A `docker-compose.yaml` with the Airflow stack (scheduler, webserver, postgres metadata DB)
would let engineers run the full DAG locally against BQ dev datasets. Minimal viable setup:

```yaml
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow

  airflow:
    image: apache/airflow:2.9-python3.12
    depends_on: [postgres]
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      GOOGLE_APPLICATION_CREDENTIALS: /opt/airflow/keys/sa.json
    volumes:
      - ./dags:/opt/airflow/dags
      - ./pipeline:/opt/airflow/pipeline
      - ./sql:/opt/airflow/sql
      - ~/.config/gcloud/application_default_credentials.json:/opt/airflow/keys/sa.json:ro
    ports:
      - "8080:8080"
```

---

## Quiet Hours Policy

The schema includes `dnd_until` (an absolute embargo date) but no time-of-day field. A quiet
hours policy would add a `preferred_contact_window` column to `renter_profiles` (e.g.,
`09:00–21:00` in the renter's local timezone) and would require timezone data to be stored
alongside the phone number. The DAG would then schedule sends only within each renter's window,
either by filtering at query time or by bucketing the audience into time-delayed sub-sends.
Without timezone data in the current schema this cannot be implemented correctly — adding it
is a prerequisite.

---

## Phone Recycling Risk

Phone numbers are recycled by carriers. A number that belonged to a churned renter 18 months
ago may now belong to someone who has never consented to receive marketing SMS. Mitigation
strategies:
- Enforce a `phone_verified_at` recency check (e.g., only contact numbers verified within 12 months)
- Cross-reference against a carrier lookup API (e.g., Twilio Lookup) for high-value segments
- Add a `phone_last_verified` column to `renter_profiles` and filter on it in the audience query

---

## Control Groups for Lift Measurement

Without a holdout group, it is impossible to attribute conversion lift to the SMS campaign vs.
organic re-engagement. A simple 90/10 split at audience selection time would suffice:

```sql
-- In the audience query, add a deterministic assignment:
FARM_FINGERPRINT(renter_id) % 10 = 0 AS is_holdout
```

The DAG would filter `is_holdout = FALSE` for the send and log both groups to the audit table.
Lift = conversion rate (treatment) − conversion rate (holdout), measured over a 7-day window.

---

## A/B Testing with variant_id

For message copy or send-time experiments, a `variant_id` column in the audience or the send
log ties each recipient to an experiment arm. The ESP receives `variant_id` as a recipient
attribute and selects the matching template. Results are aggregated per variant in the audit
table and surfaced in the post-send Slack summary.

---

## Dry-Run Mode for Manual Re-triggers

A DAG param `dry_run=True` that runs the full pipeline (audience query, validation, dedup check)
but skips `esp_client.send_batch` calls. Logs what would have been sent. Useful for validating
a new segment before first send or auditing after an incident.

---

## Configurable Batch Size

`BATCH_SIZE = 100` is hardcoded to the ESP's documented maximum. Should be an environment
variable or Airflow Variable if the ESP changes or a different provider is adopted.
