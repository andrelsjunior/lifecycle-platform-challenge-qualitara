from __future__ import annotations

import json
import logging
import os
import random
import time
from pathlib import Path

from pipeline.esp_client import ESPClient

log = logging.getLogger(__name__)

BATCH_SIZE = 100
MAX_RETRIES = 5
CIRCUIT_BREAKER_THRESHOLD = 5


def _persist_sent(sent_ids: set[str], path: Path) -> None:
    """Atomically update the sent-log by writing to a tmp file then replacing."""
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(sorted(sent_ids)))
    os.replace(tmp, path)


def _send_batch_with_retry(
    esp_client: ESPClient,
    campaign_id: str,
    batch: list[dict],
) -> dict:
    """
    Returns:
        {status, renter_ids, failure_type, status_code}

    At-most-once guarantee:
        - 429 → retry with exponential backoff + jitter (max MAX_RETRIES attempts)
        - All other non-200 codes and network errors → fail immediately without retry;
          we cannot confirm whether the ESP received and processed the request.
    """
    renter_ids = [r["renter_id"] for r in batch]

    for attempt in range(MAX_RETRIES):
        try:
            resp = esp_client.send_batch(campaign_id, batch)
        except Exception as exc:
            log.error(
                "batch_network_error",
                extra={"campaign_id": campaign_id, "renter_ids": renter_ids, "error": str(exc)},
            )
            return {
                "status": "failed",
                "renter_ids": renter_ids,
                "failure_type": "network_error",
                "status_code": None,
            }

        if resp.status_code == 200:
            return {
                "status": "sent",
                "renter_ids": renter_ids,
                "failure_type": None,
                "status_code": 200,
            }

        if resp.status_code == 429:
            delay = 2**attempt + random.uniform(0, 1)
            log.warning(
                "batch_rate_limited",
                extra={
                    "campaign_id": campaign_id,
                    "attempt": attempt + 1,
                    "retry_in_seconds": round(delay, 2),
                },
            )
            time.sleep(delay)
            continue

        # Non-429, non-200: ambiguous outcome — do not retry (at-most-once)
        log.error(
            "batch_http_error",
            extra={
                "campaign_id": campaign_id,
                "renter_ids": renter_ids,
                "status_code": resp.status_code,
            },
        )
        return {
            "status": "failed",
            "renter_ids": renter_ids,
            "failure_type": "http_error",
            "status_code": resp.status_code,
        }

    log.error(
        "batch_429_exhausted",
        extra={
            "campaign_id": campaign_id,
            "renter_ids": renter_ids,
            "attempts": MAX_RETRIES,
        },
    )
    return {
        "status": "failed",
        "renter_ids": renter_ids,
        "failure_type": "429_exhausted",
        "status_code": 429,
    }


def execute_campaign_send(
    campaign_id: str,
    audience: list[dict],
    esp_client: ESPClient,
    sent_log_path: str = "sent_renters.json",
) -> dict:
    """Returns {'total_sent': int, 'total_failed': int, 'total_skipped': int, 'elapsed_seconds': float}"""
    start = time.monotonic()
    path = Path(sent_log_path)

    sent_ids: set[str] = set(json.loads(path.read_text())) if path.exists() else set()

    to_send = [r for r in audience if r["renter_id"] not in sent_ids]
    total_skipped = len(audience) - len(to_send)
    total_sent = 0
    total_failed = 0

    batches = [to_send[i : i + BATCH_SIZE] for i in range(0, len(to_send), BATCH_SIZE)]
    consecutive_seals = 0

    for idx, batch in enumerate(batches):
        if consecutive_seals >= CIRCUIT_BREAKER_THRESHOLD:
            log.error(
                "circuit_open_skip",
                extra={
                    "campaign_id": campaign_id,
                    "batch_index": idx + 1,
                    "total_batches": len(batches),
                    "consecutive_seals": consecutive_seals,
                },
            )
            total_failed += len(batch)
            continue

        result = _send_batch_with_retry(esp_client, campaign_id, batch)

        if result["status"] == "sent":
            consecutive_seals = 0
            sent_ids |= set(result["renter_ids"])
            _persist_sent(sent_ids, path)
            total_sent += len(batch)
            log.info(
                "batch_sent",
                extra={
                    "campaign_id": campaign_id,
                    "batch_index": idx + 1,
                    "total_batches": len(batches),
                    "count": len(batch),
                },
            )
        else:
            if result["failure_type"] in ("http_error", "network_error"):
                consecutive_seals += 1
            total_failed += len(batch)
            log.error(
                "batch_failed",
                extra={
                    "campaign_id": campaign_id,
                    "batch_index": idx + 1,
                    "failure_type": result["failure_type"],
                    "status_code": result["status_code"],
                    "consecutive_seals": consecutive_seals,
                    "renter_ids": result["renter_ids"],
                },
            )

    return {
        "total_sent": total_sent,
        "total_failed": total_failed,
        "total_skipped": total_skipped,
        "elapsed_seconds": time.monotonic() - start,
    }
