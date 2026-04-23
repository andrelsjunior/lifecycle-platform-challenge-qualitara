# Lifecycle Platform Challenge

Automated SMS reactivation pipeline replacing a manual, analyst-run process that takes ~9 hours per run. Built as a take-home challenge for a Senior Lifecycle Platform Engineer role.

---

## Structure

```
sql/                    Part 1 — BigQuery audience segmentation query
pipeline/               Part 2 — Python send pipeline (ESPClient + execute_campaign_send)
dags/                   Part 3 — Airflow DAG skeleton
design/
  part4_value_model_integration.md   Part 4 — ML score integration design
  part5_observability_design.md      Part 5 — Observability design
  extras.md                          Out-of-scope ideas worth capturing
tests/                  Unit tests for the Python pipeline
.env.sample             Required environment variables (copy to .env, never commit)
```

---

## How to Run Locally

### Prerequisites

- Python 3.12+
- A Google Cloud project with BigQuery enabled (for the SQL and DAG)
- An Airflow 2.x environment (optional — DAG can be syntax-checked without one)

### Setup

```bash
git clone https://github.com/<your-handle>/lifecycle-platform-challenge
cd lifecycle-platform-challenge

python -m venv .venv && source .venv/bin/activate
pip install pytest requests google-cloud-bigquery apache-airflow apache-airflow-providers-google apache-airflow-providers-slack
```

Copy and fill in secrets:

```bash
cp .env.sample .env
# Edit .env with your GCP project, BQ dataset, and Slack webhook token
```

### Run the tests

```bash
pytest
```

All 15 tests cover deduplication, batching, retry behaviour, atomic log writes, failure isolation, and the return dict contract.

### Check the DAG loads

```bash
python dags/sms_reactivation_dag.py
```

### Run the SQL

The query is a BigQuery multi-statement script (`DECLARE`/`SET` + `SELECT`). Run it in the BigQuery console or via the SDK:

```python
from google.cloud import bigquery
client = bigquery.Client(project="your-project")
client.query(open("sql/audience_segmentation.sql").read()).result()
```

---

## Assumptions

1. **BigQuery is the data warehouse.** The SQL uses BQ-specific syntax (`TIMESTAMP_SUB`, `TIMESTAMP_DIFF`, `DECLARE/SET` scripting). Adapting to another warehouse would require minor dialect changes.

2. **The ESP accepts dicts with at least a `renter_id` field.** The pipeline passes the full audience row dict (all columns from the SQL result) as each recipient entry. The ESP is expected to ignore unknown fields.

3. **The sent log path is caller-scoped.** The default `sent_renters.json` is fine for single-campaign use. The Airflow DAG passes `sent_{campaign_id}.json` to scope dedup per campaign and prevent bleed between runs.

4. **The schema stores no timezone data.** The `dnd_until` column is treated as a UTC absolute timestamp. A quiet hours policy (restricting sends to e.g. 9 AM–9 PM in the renter's local timezone) cannot be implemented correctly without storing timezone or inferred region data alongside the phone number.

5. **The Slack connection is configured as an Airflow connection** named `slack_lifecycle`. See `.env.sample` for the URI format.

6. **Phone numbers are assumed current.** Phone recycling (a number assigned to a different person after the original renter churned) is a known risk not addressed in this implementation. See `design/extras.md`.

---

## Design Decisions and Tradeoffs

### SQL — `DECLARE/SET` over a `params` CTE

Variables declared at script start are evaluated exactly once, which is stricter idempotency than a CTE (which could in principle be re-evaluated per reference). More importantly, `DECLARE/SET` gives the BigQuery query planner a literal value at parse time, enabling partition pruning on `event_timestamp` columns. A CTE-based scalar subquery does not always achieve this.

### At-most-once delivery for all non-429 failures

The brief asks for exponential backoff on 429s. For every other failure (5xx, network errors, timeouts), the pipeline treats the batch as failed without retrying. The reason: a network timeout or a 503 may mean the ESP received and queued the request before returning an error. Retrying would risk a double-send. The tradeoff is accepting a higher failed count in exchange for a guaranteed no-duplicate policy.

### Per-batch atomic sent-log writes

The sent log is updated on disk after every successful batch (not at the end of the run) using `tmp + os.replace()`. If the process crashes mid-run, the next execution picks up from the last confirmed batch — no renter who was successfully sent to will be contacted again.

### File-based dedup (instead of a database)

Simple, dependency-free, and sufficient for a single-worker setup. The main failure modes (worker migration, manual replays across machines) are documented in `design/extras.md` alongside a BigQuery-backed alternative. The file approach is the right starting point before introducing infrastructure dependencies.

### Airflow validation before send

The `validate_audience` task raises `AirflowSkipException` (not a failure) when the audience is empty or anomalously large. This means Airflow marks the run as skipped rather than failed, which avoids triggering the retry policy and paging on-call for a legitimate "nothing to do" scenario. The anomaly check uses a hardcoded ceiling (`MAX_AUDIENCE_SIZE`) for now; an audit table would enable a rolling-average baseline (see extras).

### Design docs over implementation for Parts 4 and 5

Parts 4 and 5 ask for written design, not code. The SQL snippet in Part 4 is illustrative — it shows the JOIN pattern and the `DECLARE score_threshold` variable approach. The multi-model YAML config demonstrates that the design extends to a second model with a single config change and no rearchitecture.

---

## What I Would Do Differently With More Time

The most impactful additions, in priority order:

1. **BQ-backed dedup state** — Replace `sent_{campaign_id}.json` with a `campaign_sends` table partitioned by `sent_at`. Eliminates the file-loss and worker-migration failure modes entirely. DAG rebuilds dedup state from BQ at run start.

2. **Dead-letter queue for failed batches** — A `campaign_send_failures` BQ table makes failed batches queryable and replayable without log diving. Acts as a structured DLQ without introducing PubSub.

3. **Docker Compose local Airflow stack** — A `docker-compose.yaml` with scheduler, webserver, and Postgres so the full DAG can be run and debugged locally against dev BQ datasets.

4. **Quiet hours policy** — `dnd_until` prevents sending during a suppression window, but there is no time-of-day enforcement. Adding a `preferred_contact_window` + timezone field and bucketing sends by window would significantly improve deliverability and compliance posture.

5. **Control groups + `variant_id`** — A 90/10 holdout via `FARM_FINGERPRINT(renter_id) % 10 = 0` enables lift measurement. A `variant_id` field on the recipient enables A/B copy testing at the ESP level.

6. **Phone recycling mitigation** — A `phone_last_verified` recency gate (e.g. verified within 12 months) or a carrier lookup step for high-value segments reduces compliance risk from recycled numbers.

Full details on all of these are in [`design/extras.md`](design/extras.md).
