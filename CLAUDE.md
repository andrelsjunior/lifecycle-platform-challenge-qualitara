# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Install dependencies
python -m venv .venv && source .venv/bin/activate
pip install pytest requests google-cloud-bigquery apache-airflow apache-airflow-providers-google apache-airflow-providers-slack

# Run all tests
pytest

# Run a single test
pytest tests/test_campaign_send.py::test_circuit_opens_after_threshold_hard_failures

# Check the DAG loads (no Airflow runtime needed)
python dags/sms_reactivation_dag.py
```

## Hard Invariants — Never Drift From These

Two interfaces are explicitly locked by the challenge brief:

```python
# pipeline/esp_client.py — body must stay exactly as-is
class ESPClient:
    def send_batch(self, campaign_id: str, recipients: list[dict]) -> Response: ...

# pipeline/campaign_send.py — signature and return shape are fixed
def execute_campaign_send(
    campaign_id: str,
    audience: list[dict],
    esp_client: ESPClient,
    sent_log_path: str = "sent_renters.json",
) -> dict:
    # return must have exactly these 4 keys:
    # {'total_sent': int, 'total_failed': int, 'total_skipped': int, 'elapsed_seconds': float}
```

The SQL must return columns in this order: `renter_id, email, phone, last_login, search_count, days_since_login`.

## Architecture

Four-layer pipeline: SQL audience segmentation → Python send pipeline → Airflow orchestration → design docs.

### `sql/audience_segmentation.sql`

BigQuery multi-statement script (not a plain query). `DECLARE run_ts` at the top is evaluated once — intentional for idempotency and partition pruning. Key patterns:
- `NOT EXISTS (SELECT 1 FROM suppression_list ...)` — semi-join, no fan-out, NULL-safe. Do not replace with `NOT IN` (breaks on NULL renter_ids) or `LEFT JOIN + IS NULL` (can fan-out on duplicate suppression rows).
- `QUALIFY ROW_NUMBER() OVER (PARTITION BY rp.renter_id ORDER BY rp.created_at DESC) = 1` — deduplicates `renter_profiles` before any row reaches the output.

### `pipeline/campaign_send.py`

The core send loop. Key design decisions:

**At-most-once delivery:** only 429 is retried (`_send_batch_with_retry`). All other non-200 responses — including 5xx and network errors — fail immediately without retry. The reason: the outcome is ambiguous (the ESP may have processed the request before returning an error). Do not add retries for these.

**In-memory circuit breaker:** `consecutive_seals` counts `http_error` and `network_error` outcomes only — `429_exhausted` does not seal (the ESP explicitly rejected the request, so we know it wasn't processed). When `consecutive_seals >= CIRCUIT_BREAKER_THRESHOLD (5)`, remaining batches are skipped via `continue` and counted as `total_failed`. The function does not raise; Airflow handles escalation.

**Per-batch atomic writes:** `_persist_sent()` uses `tmp + os.replace()` after every successful batch. If the process crashes, the next run resumes from the last confirmed batch. The sent log is scoped by caller (`sent_{campaign_id}.json`) — the function itself is path-agnostic.

### `dags/sms_reactivation_dag.py`

Airflow 2.x TaskFlow API (`@dag`, `@task`). Four tasks in a linear chain: `build_audience → validate_audience → send_campaign → notify`.

- SLA is set via `dagrun_timeout=timedelta(hours=3)` on the `@dag` decorator — not per-task `sla=`. Per-task SLA measures from `execution_date`, not task start, which is semantically wrong for a sequential pipeline.
- `validate_audience` raises `AirflowFailException` (hard red DAG) for oversized audiences, and `AirflowSkipException` (quiet skip) for empty ones. These are intentionally different: an empty audience is a no-op; an anomalously large one requires human review.
- The staging table is named `sms_{ds_nodash}_staging` — date-scoped so reruns on the same logical date are idempotent.
- Slack webhook uses Airflow connection ID `slack_lifecycle`.

### `design/`

Written deliverables (Parts 4 and 5 of the challenge). Not gitignored — they are submitted artifacts. `extras.md` captures production-worthy ideas intentionally excluded from scope (BQ-backed dedup, Docker Compose, phone E.164 validation, quiet hours, control groups).
