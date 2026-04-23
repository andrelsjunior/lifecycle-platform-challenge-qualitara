# Part 5 — Observability Design

## 1. Datadog Metrics and Alerts

### Metrics to instrument

| Metric | Type | Tags | Purpose |
|--------|------|------|---------|
| `lifecycle.dag.duration_seconds` | gauge | `dag_id`, `status` | Track end-to-end pipeline latency per run |
| `lifecycle.audience.size` | gauge | `campaign_id`, `ds` | Track audience volume per execution |
| `lifecycle.esp.batch_error_rate` | gauge | `campaign_id`, `failure_type` | Ratio of failed batches to total batches in a run |
| `lifecycle.send.total_sent` | count | `campaign_id` | Cumulative SMS sent per run |
| `lifecycle.send.total_failed` | count | `campaign_id`, `failure_type` | Failed sends, broken down by error type |
| `lifecycle.send.skipped_ratio` | gauge | `campaign_id` | Fraction of audience skipped by dedup |
| `lifecycle.model.scoring_latency_minutes` | gauge | `segment_id` | Time between DAG start and model scores becoming available |
| `lifecycle.esp.retry_count` | count | `campaign_id` | 429 retries per run — signals ESP rate limit pressure |

### Alerts

**DAG latency:** Alert if `lifecycle.dag.duration_seconds` exceeds 10,800s (3 hours). The SLA is 8 AM UTC and the DAG starts at 5 AM UTC — this gives a 15-minute buffer over the 3-hour Airflow SLA already configured.

**Audience size anomaly:** Two-level alert:
- Warning if `lifecycle.audience.size` < 100 (likely a pipeline or data quality issue upstream)
- Critical if `lifecycle.audience.size` > `MAX_AUDIENCE_SIZE` (already handled by the validation task, but Datadog provides an independent safety net if the validation is bypassed)

**ESP error rate:** Alert if `lifecycle.esp.batch_error_rate` > 5% in any 15-minute window. At 100 recipients per batch, 5% failure means roughly 1 in 20 batches is failing — a signal worth investigating immediately.

**High skipped ratio:** Alert if `lifecycle.send.skipped_ratio` > 90%. A near-total skip rate on a non-first run suggests the `sent_log_path` is accumulating across campaigns (misconfigured caller) or the campaign_id is being reused.

**Model scoring latency:** Alert if `lifecycle.model.scoring_latency_minutes` P95 > 90 minutes. This gives the data science team early warning before model delays cascade into missed send windows.

---

## 2. Detecting and Preventing Double-Sends

Double-sends can occur when Airflow retries a failed task, when a DAG is manually triggered a second time for the same logical date, or when a bug causes two concurrent runs.

**Primary defense — file-based dedup in `execute_campaign_send`:**
The `sent_log_path` (scoped to `campaign_id` by convention: `sent_sms_reactivation_{ds}.json`) is checked before batching. Any `renter_id` already in the file is skipped and counted as `total_skipped`. The file is written atomically per successful batch using `tmp + os.replace()`, so a mid-run crash cannot leave a partial or corrupted log.

**Airflow-level isolation — date-scoped staging table:**
The staging table is named `sms_{ds_nodash}_staging`. Two Airflow runs for the same logical date write to the same staging table (via `WRITE_TRUNCATE`) and share the same `sent_log_path`. This means a manual re-trigger of the same execution date reads the same audience and the dedup log prevents any re-send.

**Detecting silent double-sends:**
The `lifecycle.send.skipped_ratio` metric reveals if a re-run is happening — a skipped_ratio approaching 1.0 on a campaign that just ran is a reliable signal. An alert on this, paired with Airflow's task logs showing a second execution for the same `ds`, is sufficient to detect and investigate any incident.

**Operational safeguard:**
For manual re-triggers intended as genuine resends (e.g., after a confirmed ESP outage that resulted in zero actual deliveries), operators should delete or archive the relevant `sent_{campaign_id}.json` file before triggering. This is the intentional escape hatch — the dedup mechanism protects against accidental re-sends, not deliberate ones.

---

## 3. Circuit Breaker and Recovery When the ESP Goes Down Mid-Send

**Implemented in `pipeline/campaign_send.py` as an in-memory circuit breaker.**

**Seal semantics (what counts toward the circuit):**
Each batch result is classified by failure type. Only `http_error` and `network_error` are treated as seals — ambiguous outcomes where it is unknown whether the ESP received and processed the request. `429_exhausted` does NOT seal: the ESP explicitly rejected every attempt, so we know the request was not processed. A successful 200 resets the consecutive seal counter to zero.

| Outcome | Action | Seals circuit? |
|---------|--------|----------------|
| 200 OK | mark sent, persist log, reset counter | resets to 0 |
| 429 | retry with exponential backoff (max 5) | no |
| 429 exhausted | count as failed, move on | no |
| 5xx / http error | count as failed, increment counter | yes |
| network / connection error | count as failed, increment counter | yes |

**Circuit breaker logic (`CIRCUIT_BREAKER_THRESHOLD = 5`):**
When `consecutive_seals` reaches 5, remaining batches are skipped without calling the ESP. They are counted as `total_failed` and logged as `circuit_open_skip`. The function returns normally — it does not raise. This keeps at-most-once intact: we stop sending rather than risk ambiguous duplicate sends.

**At-most-once recovery guarantee:**
The sent log is written atomically after every successful batch. If the circuit opens mid-run, the next Airflow retry reads the log and skips all already-confirmed recipients. Only the unconfirmed remainder is attempted again — no duplicates.

**Escalation:**
The `send_campaign` task returns the full metrics dict (including a high `total_failed` count) via XCom. The Slack notification surfaces it. If the on-call team determines the ESP was down and no sends were processed during the failed batches, they can clear the task in Airflow and re-trigger — the dedup log prevents double-sends to the recipients who did go through successfully.
