"""
Tests for pipeline.campaign_send.

Mocks ESPClient.send_batch and the filesystem (via tmp_path) so no real
HTTP calls or permanent files are created during tests.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest

from pipeline.campaign_send import BATCH_SIZE, execute_campaign_send


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _audience(n: int, prefix: str = "r") -> list[dict]:
    return [{"renter_id": f"{prefix}{i}", "phone": f"+1{i:010d}"} for i in range(n)]


def _resp(status_code: int) -> MagicMock:
    r = MagicMock()
    r.status_code = status_code
    r.json.return_value = {}
    return r


def _mock_esp(*status_codes: int) -> MagicMock:
    """ESP client whose send_batch returns responses in sequence."""
    esp = MagicMock()
    esp.send_batch.side_effect = [_resp(c) for c in status_codes]
    return esp


# ---------------------------------------------------------------------------
# Return dict contract
# ---------------------------------------------------------------------------

def test_return_dict_has_exactly_four_keys(tmp_path: Path) -> None:
    esp = _mock_esp(200)
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))
    assert set(result.keys()) == {"total_sent", "total_failed", "total_skipped", "elapsed_seconds"}


def test_return_dict_types(tmp_path: Path) -> None:
    esp = _mock_esp(200)
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))
    assert isinstance(result["total_sent"], int)
    assert isinstance(result["total_failed"], int)
    assert isinstance(result["total_skipped"], int)
    assert isinstance(result["elapsed_seconds"], float)
    assert result["elapsed_seconds"] >= 0.0


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------

def test_already_sent_renter_ids_are_skipped(tmp_path: Path) -> None:
    log = tmp_path / "sent.json"
    log.write_text(json.dumps(["r0", "r1"]))

    esp = _mock_esp(200)  # only called for r2, r3, r4
    audience = _audience(5)
    result = execute_campaign_send("camp1", audience, esp, str(log))

    assert result["total_skipped"] == 2
    assert result["total_sent"] == 3


def test_empty_audience_returns_all_zeros(tmp_path: Path) -> None:
    esp = MagicMock()
    result = execute_campaign_send("camp1", [], esp, str(tmp_path / "sent.json"))
    assert result == {"total_sent": 0, "total_failed": 0, "total_skipped": 0,
                      "elapsed_seconds": result["elapsed_seconds"]}
    esp.send_batch.assert_not_called()


def test_all_already_sent_makes_no_esp_calls(tmp_path: Path) -> None:
    log = tmp_path / "sent.json"
    audience = _audience(5)
    log.write_text(json.dumps([r["renter_id"] for r in audience]))

    esp = MagicMock()
    result = execute_campaign_send("camp1", audience, esp, str(log))

    esp.send_batch.assert_not_called()
    assert result["total_skipped"] == 5
    assert result["total_sent"] == 0


# ---------------------------------------------------------------------------
# Batching
# ---------------------------------------------------------------------------

def test_250_recipients_produces_three_batches(tmp_path: Path) -> None:
    esp = _mock_esp(*[200] * 3)
    execute_campaign_send("camp1", _audience(250), esp, str(tmp_path / "sent.json"))

    assert esp.send_batch.call_count == 3
    batch_sizes = [len(c.kwargs["recipients"]) if c.kwargs else len(c.args[1])
                   for c in esp.send_batch.call_args_list]
    assert batch_sizes == [100, 100, 50]


def test_exact_multiple_of_batch_size(tmp_path: Path) -> None:
    esp = _mock_esp(*[200] * 2)
    execute_campaign_send("camp1", _audience(200), esp, str(tmp_path / "sent.json"))
    assert esp.send_batch.call_count == 2


# ---------------------------------------------------------------------------
# Atomic sent-log writes
# ---------------------------------------------------------------------------

def test_sent_log_updated_per_batch(tmp_path: Path) -> None:
    log_path = tmp_path / "sent.json"
    esp = _mock_esp(200, 200, 200)

    execute_campaign_send("camp1", _audience(250), esp, str(log_path))

    assert log_path.exists()
    saved = set(json.loads(log_path.read_text()))
    assert saved == {f"r{i}" for i in range(250)}


def test_tmp_file_absent_after_successful_run(tmp_path: Path) -> None:
    log_path = tmp_path / "sent.json"
    esp = _mock_esp(200)
    execute_campaign_send("camp1", _audience(1), esp, str(log_path))
    assert not log_path.with_suffix(".tmp").exists()


# ---------------------------------------------------------------------------
# 429 retry with exponential backoff
# ---------------------------------------------------------------------------

@patch("pipeline.campaign_send.time.sleep")
def test_429_retries_then_succeeds(mock_sleep: MagicMock, tmp_path: Path) -> None:
    esp = _mock_esp(429, 429, 200)
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))

    assert mock_sleep.call_count == 2
    assert result["total_sent"] == 1
    assert result["total_failed"] == 0


@patch("pipeline.campaign_send.time.sleep")
def test_429_exhausted_after_max_retries(mock_sleep: MagicMock, tmp_path: Path) -> None:
    from pipeline.campaign_send import MAX_RETRIES
    esp = _mock_esp(*[429] * MAX_RETRIES)
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))

    assert mock_sleep.call_count == MAX_RETRIES
    assert result["total_sent"] == 0
    assert result["total_failed"] == 1


# ---------------------------------------------------------------------------
# Non-429 failures — at-most-once, no retry
# ---------------------------------------------------------------------------

def test_5xx_is_not_retried(tmp_path: Path) -> None:
    esp = _mock_esp(500)
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))

    assert esp.send_batch.call_count == 1  # no retry
    assert result["total_failed"] == 1
    assert result["total_sent"] == 0


def test_failed_batch_does_not_abort_remaining_batches(tmp_path: Path) -> None:
    # batch 1 fails (500), batch 2 and 3 succeed
    esp = _mock_esp(500, 200, 200)
    result = execute_campaign_send("camp1", _audience(250), esp, str(tmp_path / "sent.json"))

    assert esp.send_batch.call_count == 3
    assert result["total_failed"] == 100
    assert result["total_sent"] == 150


def test_network_error_is_not_retried(tmp_path: Path) -> None:
    esp = MagicMock()
    esp.send_batch.side_effect = ConnectionError("ESP unreachable")
    result = execute_campaign_send("camp1", _audience(1), esp, str(tmp_path / "sent.json"))

    assert esp.send_batch.call_count == 1
    assert result["total_failed"] == 1
    assert result["total_sent"] == 0


def test_network_error_does_not_abort_remaining_batches(tmp_path: Path) -> None:
    esp = MagicMock()
    esp.send_batch.side_effect = [ConnectionError("down"), _resp(200), _resp(200)]
    result = execute_campaign_send("camp1", _audience(250), esp, str(tmp_path / "sent.json"))

    assert result["total_failed"] == 100
    assert result["total_sent"] == 150
