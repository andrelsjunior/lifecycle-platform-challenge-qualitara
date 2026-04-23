from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator

log = logging.getLogger(__name__)

# Configurable via Airflow Variables or environment — no redeploy needed to adjust
BQ_PROJECT = os.getenv("BQ_PROJECT", "my-project")
BQ_DATASET = os.getenv("BQ_DATASET", "lifecycle")
MAX_AUDIENCE_SIZE = int(os.getenv("MAX_AUDIENCE_SIZE", "50000"))
SLACK_CONN_ID = "slack_lifecycle"
SQL_PATH = os.path.join(os.path.dirname(__file__), "..", "sql", "audience_segmentation.sql")

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="sms_reactivation",
    schedule_interval="0 5 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["lifecycle", "sms"],
    sla_miss_callback=lambda *args, **kwargs: log.error("sla_missed", extra={"dag": "sms_reactivation"}),
)
def sms_reactivation() -> None:

    @task(sla=timedelta(hours=3))
    def build_audience() -> str:
        """Runs the BQ audience query and writes results to a date-scoped staging table."""
        from google.cloud import bigquery

        context = get_current_context()
        ds = context["ds"]
        staging_table = f"{BQ_PROJECT}.{BQ_DATASET}.sms_{ds.replace('-', '')}_staging"

        with open(SQL_PATH) as f:
            query = f.read()

        client = bigquery.Client(project=BQ_PROJECT)
        job_config = bigquery.QueryJobConfig(
            destination=staging_table,
            write_disposition="WRITE_TRUNCATE",
            create_disposition="CREATE_IF_NEEDED",
        )
        job = client.query(query, job_config=job_config)
        job.result()

        row_count = client.get_table(staging_table).num_rows
        log.info("audience_built", extra={"staging_table": staging_table, "row_count": row_count})
        return staging_table

    @task(sla=timedelta(hours=3))
    def validate_audience(staging_table: str) -> str:
        """Checks that the audience is non-empty and within expected size bounds."""
        from google.cloud import bigquery

        client = bigquery.Client(project=BQ_PROJECT)
        row_count = client.get_table(staging_table).num_rows

        if row_count == 0:
            log.warning("audience_empty", extra={"staging_table": staging_table})
            raise AirflowSkipException("Audience is empty — skipping send.")

        if row_count > MAX_AUDIENCE_SIZE:
            log.error(
                "audience_anomaly",
                extra={"row_count": row_count, "max_audience_size": MAX_AUDIENCE_SIZE},
            )
            raise AirflowSkipException(
                f"Audience size {row_count} exceeds threshold {MAX_AUDIENCE_SIZE} — "
                "manual review required before sending."
            )

        log.info("audience_valid", extra={"staging_table": staging_table, "row_count": row_count})
        return staging_table

    @task(sla=timedelta(hours=3))
    def send_campaign(staging_table: str) -> dict:
        """Reads the validated audience from BQ and dispatches SMS batches via the ESP."""
        from google.cloud import bigquery

        from pipeline.campaign_send import execute_campaign_send
        from pipeline.esp_client import ESPClient

        context = get_current_context()
        ds = context["ds"]
        campaign_id = f"sms_reactivation_{ds}"

        client = bigquery.Client(project=BQ_PROJECT)
        rows = list(client.list_rows(staging_table))
        audience = [dict(row) for row in rows]

        metrics = execute_campaign_send(
            campaign_id=campaign_id,
            audience=audience,
            esp_client=ESPClient(),
            sent_log_path=f"sent_{campaign_id}.json",
        )

        log.info("campaign_dispatched", extra={"campaign_id": campaign_id, **metrics})
        return metrics

    @task(sla=timedelta(hours=3))
    def notify(metrics: dict) -> None:
        """Sends a Slack summary of the send results."""
        context = get_current_context()
        ds = context["ds"]

        message = (
            f":mega: *SMS Reactivation — {ds}*\n"
            f"• Sent:            {metrics['total_sent']:,}\n"
            f"• Failed:          {metrics['total_failed']:,}\n"
            f"• Skipped (dedup): {metrics['total_skipped']:,}\n"
            f"• Duration:        {metrics['elapsed_seconds']:.1f}s"
        )

        SlackWebhookOperator(
            task_id="_slack_send",
            slack_webhook_conn_id=SLACK_CONN_ID,
            message=message,
        ).execute(context={})

    staging = build_audience()
    validated = validate_audience(staging)
    metrics = send_campaign(validated)
    notify(metrics)


sms_reactivation()
