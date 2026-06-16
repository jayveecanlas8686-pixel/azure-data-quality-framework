"""
Data Quality Runner: executes Great Expectations checkpoints against
Azure Synapse tables and publishes results to Azure Monitor + Teams.

Architecture:
  - Expectations defined per dataset in expectations/suites/
  - Checkpoints configured in expectations/checkpoints/
  - Results written to dbo.dq_results (Synapse) for trending
  - Failed validations trigger immediate Teams alert
  - Airflow DAG runs this daily after every ETL pipeline completes

Design principles:
  - Expectations are code, not config: version-controlled alongside pipelines
  - Every table has a minimum expectation suite (null checks, PK uniqueness, range bounds)
  - Results are queryable: analysts can see DQ trend over time
  - Failure is loud: blocked pipelines + alerts, not silent skips
"""

import json
import logging
import os
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any

import great_expectations as gx
import pyodbc
import pandas as pd

logger = logging.getLogger(__name__)

SYNAPSE_CONN_STR = os.environ["SYNAPSE_CONN_STR"]
TEAMS_WEBHOOK_URL = os.environ.get("TEAMS_WEBHOOK_URL")
GX_ROOT = os.environ.get("GX_ROOT", "/opt/gx")


# ── Result model ───────────────────────────────────────────────────────────────

@dataclass
class DQResult:
    run_id: str
    dataset: str
    suite_name: str
    run_time: str
    success: bool
    evaluated_expectations: int
    successful_expectations: int
    failed_expectations: int
    success_pct: float
    failed_checks: list[dict] = field(default_factory=list)
    metadata: dict = field(default_factory=dict)

    @property
    def failure_details(self) -> str:
        """Human-readable summary of failures for alerts."""
        if not self.failed_checks:
            return "No failures"
        lines = []
        for fc in self.failed_checks[:5]:  # cap at 5 for readability
            exp_type = fc.get("expectation_type", "unknown")
            column = fc.get("kwargs", {}).get("column", "N/A")
            lines.append(f"  • {exp_type} on column `{column}`")
        if len(self.failed_checks) > 5:
            lines.append(f"  … and {len(self.failed_checks) - 5} more")
        return "\n".join(lines)


# ── Great Expectations runner ──────────────────────────────────────────────────

class GXRunner:
    """Thin wrapper around the Great Expectations Python API."""

    def __init__(self, gx_root: str = GX_ROOT):
        self.context = gx.get_context(context_root_dir=gx_root)

    def run_checkpoint(self, checkpoint_name: str, run_id: str) -> DQResult:
        """
        Execute a named checkpoint and parse the ValidationResult into a DQResult.
        Raises RuntimeError on unexpected GX errors (not on validation failures).
        """
        logger.info("Running checkpoint: %s (run_id=%s)", checkpoint_name, run_id)

        result = self.context.run_checkpoint(
            checkpoint_name=checkpoint_name,
            run_id=run_id,
        )

        # Parse GX result structure
        validation_results = result.list_validation_results()
        if not validation_results:
            raise RuntimeError(f"No validation results returned for checkpoint={checkpoint_name}")

        vr = validation_results[0]
        stats = vr.statistics

        failed_checks = [
            {
                "expectation_type": er.expectation_config.expectation_type,
                "kwargs": er.expectation_config.kwargs,
                "observed_value": str(er.result.get("observed_value", "N/A")),
            }
            for er in vr.results
            if not er.success
        ]

        return DQResult(
            run_id=run_id,
            dataset=checkpoint_name,
            suite_name=checkpoint_name,
            run_time=datetime.now(timezone.utc).isoformat(),
            success=result.success,
            evaluated_expectations=stats.get("evaluated_expectations", 0),
            successful_expectations=stats.get("successful_expectations", 0),
            failed_expectations=stats.get("unsuccessful_expectations", 0),
            success_pct=round(stats.get("success_percent", 0.0), 2),
            failed_checks=failed_checks,
        )


# ── Synapse result writer ──────────────────────────────────────────────────────

INSERT_SQL = """
INSERT INTO dbo.dq_results
    (run_id, dataset, suite_name, run_time, success, evaluated_expectations,
     successful_expectations, failed_expectations, success_pct, failed_checks_json)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def write_result_to_synapse(result: DQResult) -> None:
    conn = pyodbc.connect(SYNAPSE_CONN_STR, autocommit=True)
    try:
        cursor = conn.cursor()
        cursor.execute(INSERT_SQL, (
            result.run_id,
            result.dataset,
            result.suite_name,
            result.run_time,
            int(result.success),
            result.evaluated_expectations,
            result.successful_expectations,
            result.failed_expectations,
            result.success_pct,
            json.dumps(result.failed_checks),
        ))
        logger.info("DQ result written to Synapse: dataset=%s success=%s", result.dataset, result.success)
    finally:
        conn.close()


# ── Alerting ───────────────────────────────────────────────────────────────────

def send_teams_alert(result: DQResult) -> None:
    """Post a rich Teams card on DQ failure."""
    import requests

    if not TEAMS_WEBHOOK_URL:
        logger.warning("TEAMS_WEBHOOK_URL not set — skipping alert for %s", result.dataset)
        return

    color = "00AA00" if result.success else "FF0000"
    status_emoji = "✅" if result.success else "🚨"

    payload = {
        "@type": "MessageCard",
        "@context": "https://schema.org/extensions",
        "themeColor": color,
        "summary": f"Data Quality {'PASSED' if result.success else 'FAILED'}: {result.dataset}",
        "sections": [
            {
                "activityTitle": f"{status_emoji} DQ Check: `{result.dataset}`",
                "activitySubtitle": f"Run ID: {result.run_id}",
                "facts": [
                    {"name": "Status", "value": "PASSED" if result.success else "FAILED"},
                    {"name": "Expectations Evaluated", "value": str(result.evaluated_expectations)},
                    {"name": "Passed", "value": str(result.successful_expectations)},
                    {"name": "Failed", "value": str(result.failed_expectations)},
                    {"name": "Success Rate", "value": f"{result.success_pct}%"},
                    {"name": "Run Time", "value": result.run_time},
                ],
            },
            *(
                [{
                    "title": "Failed Checks",
                    "text": result.failure_details,
                }] if not result.success else []
            ),
        ],
    }

    try:
        resp = requests.post(TEAMS_WEBHOOK_URL, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info("Teams alert sent for dataset=%s", result.dataset)
    except Exception as e:
        logger.error("Failed to send Teams alert: %s", e)


# ── Main entry point ───────────────────────────────────────────────────────────

CHECKPOINTS = [
    "products_checkpoint",
    "orders_checkpoint",
    "customers_checkpoint",
    "stock_ohlcv_checkpoint",
]


def run_all_checks(run_id: str | None = None) -> list[DQResult]:
    """
    Run all registered checkpoints, persist results, and alert on failures.
    Returns list of DQResult; raises ValueError if any critical dataset failed.
    """
    run_id = run_id or f"dq-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    runner = GXRunner()
    results = []
    failures = []

    for checkpoint_name in CHECKPOINTS:
        try:
            result = runner.run_checkpoint(checkpoint_name, run_id)
            write_result_to_synapse(result)
            send_teams_alert(result)
            results.append(result)

            if not result.success:
                failures.append(result.dataset)
                logger.error(
                    "DQ FAILED: dataset=%s success_pct=%.1f%% failed=%d",
                    result.dataset, result.success_pct, result.failed_expectations
                )
            else:
                logger.info(
                    "DQ PASSED: dataset=%s success_pct=%.1f%%",
                    result.dataset, result.success_pct
                )

        except Exception as e:
            logger.error("Checkpoint %s raised an error: %s", checkpoint_name, e, exc_info=True)
            raise

    if failures:
        raise ValueError(f"Data quality checks failed for datasets: {failures}. "
                         f"Check dbo.dq_results or Teams for details.")

    logger.info("All DQ checks passed. Run ID: %s", run_id)
    return results
