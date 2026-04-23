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

**Failure detection:**
Each batch is wrapped in a `try/except` and its result classified by failure type (`http_error`, `network_error`, `429_exhausted`). The caller (`execute_campaign_send`) tracks consecutive non-429 failures — errors that suggest the ESP is unavailable rather than simply rate-limiting.

**Circuit breaker logic:**
After 5 consecutive hard failures (any `failure_type` other than `429_exhausted`), `execute_campaign_send` raises a `RuntimeError("ESP circuit open — aborting run after N consecutive failures")`. This bubbles up to the Airflow task, which marks it as failed. Airflow then retries the task up to 2 times (per `default_args`), with a 5-minute wait between attempts. Each retry starts a fresh run of `execute_campaign_send`, which reads the updated `sent_log_path` and resumes from the last successfully-persisted batch.

**At-most-once recovery guarantee:**
Because the sent log is written atomically after every successful batch, the recovery path on retry is precise: only unconfirmed batches are retried. Recipients in already-persisted batches are skipped. There is no risk of double-sending to confirmed recipients.

**Half-open probe on recovery:**
When the task retries after the 5-minute Airflow delay, `execute_campaign_send` sends the first pending batch as a probe. If it succeeds, the circuit resets and the run continues normally. If it fails again, the circuit opens after the same threshold and the task fails again — eventually exhausting Airflow retries and triggering an SLA miss alert.

**Escalation:**
If all 2 Airflow retries are exhausted, the DAG fails and the on-call team receives both the Airflow failure notification and the SLA-miss Datadog alert. The `total_sent` / `total_failed` XCom from the last attempt is preserved in Airflow logs, giving the team exact context on how many recipients were reached before the failure. The remaining audience can be re-sent by clearing the task in Airflow and re-triggering once the ESP recovers, relying on the dedup log to prevent double-sends.
