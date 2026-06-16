"""
Unit tests for the DQ runner — no GX context or DB connection required.
"""

import json
from dataclasses import asdict
from unittest.mock import MagicMock, patch

import pytest

from pipelines.dq_runner import DQResult, send_teams_alert, write_result_to_synapse


# ── Fixtures ───────────────────────────────────────────────────────────────────

@pytest.fixture
def passing_result():
    return DQResult(
        run_id="dq-20240315-120000",
        dataset="products_checkpoint",
        suite_name="products_suite",
        run_time="2024-03-15T12:00:00+00:00",
        success=True,
        evaluated_expectations=12,
        successful_expectations=12,
        failed_expectations=0,
        success_pct=100.0,
        failed_checks=[],
    )


@pytest.fixture
def failing_result():
    return DQResult(
        run_id="dq-20240315-120000",
        dataset="orders_checkpoint",
        suite_name="orders_suite",
        run_time="2024-03-15T12:00:00+00:00",
        success=False,
        evaluated_expectations=8,
        successful_expectations=6,
        failed_expectations=2,
        success_pct=75.0,
        failed_checks=[
            {
                "expectation_type": "expect_column_values_to_be_between",
                "kwargs": {"column": "line_total", "min_value": 0.01},
                "observed_value": "-5.00",
            },
            {
                "expectation_type": "expect_column_values_to_not_be_null",
                "kwargs": {"column": "user_id"},
                "observed_value": "None",
            },
        ],
    )


# ── DQResult tests ─────────────────────────────────────────────────────────────

class TestDQResult:
    def test_passing_result_has_no_failures(self, passing_result):
        assert passing_result.success is True
        assert passing_result.failed_expectations == 0
        assert passing_result.failed_checks == []

    def test_failure_details_truncates_to_5(self):
        result = DQResult(
            run_id="r1", dataset="d", suite_name="s", run_time="t",
            success=False, evaluated_expectations=10,
            successful_expectations=4, failed_expectations=6,
            success_pct=40.0,
            failed_checks=[
                {"expectation_type": f"expect_type_{i}", "kwargs": {"column": f"col_{i}"}, "observed_value": "x"}
                for i in range(6)
            ],
        )
        details = result.failure_details
        assert "… and 1 more" in details
        assert details.count("•") == 5

    def test_failure_details_empty_on_pass(self, passing_result):
        assert passing_result.failure_details == "No failures"

    def test_success_pct_is_float(self, passing_result):
        assert isinstance(passing_result.success_pct, float)


# ── Teams alert tests ──────────────────────────────────────────────────────────

class TestSendTeamsAlert:
    @patch("pipelines.dq_runner.TEAMS_WEBHOOK_URL", "https://fake-teams-webhook.example.com")
    @patch("pipelines.dq_runner.requests")
    def test_posts_to_webhook_on_failure(self, mock_requests, failing_result):
        mock_requests.post.return_value.raise_for_status = MagicMock()
        send_teams_alert(failing_result)
        mock_requests.post.assert_called_once()
        call_args = mock_requests.post.call_args
        payload = call_args[1]["json"]
        assert payload["themeColor"] == "FF0000"
        assert "FAILED" in payload["summary"]

    @patch("pipelines.dq_runner.TEAMS_WEBHOOK_URL", "https://fake-teams-webhook.example.com")
    @patch("pipelines.dq_runner.requests")
    def test_posts_green_card_on_pass(self, mock_requests, passing_result):
        mock_requests.post.return_value.raise_for_status = MagicMock()
        send_teams_alert(passing_result)
        payload = mock_requests.post.call_args[1]["json"]
        assert payload["themeColor"] == "00AA00"

    @patch("pipelines.dq_runner.TEAMS_WEBHOOK_URL", None)
    def test_skips_alert_when_no_webhook_configured(self, passing_result, caplog):
        import logging
        with caplog.at_level(logging.WARNING):
            send_teams_alert(passing_result)
        assert "TEAMS_WEBHOOK_URL not set" in caplog.text

    @patch("pipelines.dq_runner.TEAMS_WEBHOOK_URL", "https://fake-teams-webhook.example.com")
    @patch("pipelines.dq_runner.requests")
    def test_does_not_raise_on_webhook_error(self, mock_requests, passing_result):
        mock_requests.post.side_effect = Exception("network error")
        # Should log but not raise
        send_teams_alert(passing_result)


# ── Synapse writer tests ───────────────────────────────────────────────────────

class TestWriteResultToSynapse:
    @patch("pipelines.dq_runner.pyodbc.connect")
    def test_executes_insert_with_correct_values(self, mock_connect, passing_result):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor

        write_result_to_synapse(passing_result)

        mock_cursor.execute.assert_called_once()
        args = mock_cursor.execute.call_args[0]
        assert args[1][0] == passing_result.run_id
        assert args[1][1] == passing_result.dataset
        assert args[1][4] == 1  # success=True → int 1

    @patch("pipelines.dq_runner.pyodbc.connect")
    def test_closes_connection_on_error(self, mock_connect, passing_result):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            write_result_to_synapse(passing_result)

        mock_conn.close.assert_called_once()
