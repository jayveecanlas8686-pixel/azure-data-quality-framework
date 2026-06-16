"""
DQ Reporting: queries dbo.dq_results and generates trend reports.

Outputs:
  1. Console summary table (for Airflow logs)
  2. HTML report written to ADLS (served via Azure Static Website)
  3. JSON metrics endpoint (for Prometheus scraping)

Called daily by Airflow after all DQ checks complete.
"""

import json
import logging
import os
from datetime import datetime, timezone
from io import StringIO

import pandas as pd
import pyodbc

logger = logging.getLogger(__name__)
SYNAPSE_CONN_STR = os.environ["SYNAPSE_CONN_STR"]


TREND_SQL = """
SELECT
    dataset,
    CAST(run_time AS DATE)          AS check_date,
    COUNT(*)                         AS total_runs,
    SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END)  AS passed_runs,
    AVG(success_pct)                 AS avg_success_pct,
    AVG(failed_expectations)         AS avg_failed_expectations,
    MIN(success_pct)                 AS worst_success_pct,
    MAX(failed_expectations)         AS max_failed_expectations
FROM dbo.dq_results
WHERE run_time >= DATEADD(DAY, -30, GETDATE())
GROUP BY dataset, CAST(run_time AS DATE)
ORDER BY dataset, check_date DESC
"""

LATEST_SQL = """
SELECT TOP 1 WITH TIES
    dataset,
    run_time,
    success,
    evaluated_expectations,
    successful_expectations,
    failed_expectations,
    success_pct,
    failed_checks_json
FROM dbo.dq_results
ORDER BY ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY run_time DESC)
"""


def fetch_trends(conn: pyodbc.Connection) -> pd.DataFrame:
    return pd.read_sql(TREND_SQL, conn)


def fetch_latest(conn: pyodbc.Connection) -> pd.DataFrame:
    return pd.read_sql(LATEST_SQL, conn)


def build_summary_table(latest: pd.DataFrame) -> str:
    """Returns a formatted text table for Airflow logs."""
    cols = ["dataset", "success", "success_pct", "failed_expectations", "run_time"]
    table = latest[cols].copy()
    table["success"] = table["success"].map({1: "✅ PASS", 0: "❌ FAIL"})
    table["success_pct"] = table["success_pct"].map(lambda x: f"{x:.1f}%")
    return table.to_string(index=False)


def build_html_report(latest: pd.DataFrame, trends: pd.DataFrame, generated_at: str) -> str:
    """Build a self-contained HTML DQ report."""
    rows = ""
    for _, row in latest.iterrows():
        status_class = "pass" if row["success"] else "fail"
        status_label = "PASS" if row["success"] else "FAIL"
        failed_checks = json.loads(row.get("failed_checks_json") or "[]")
        failed_detail = "; ".join(
            f"{fc['expectation_type']} ({fc['kwargs'].get('column', 'table')})"
            for fc in failed_checks[:3]
        ) or "—"
        rows += f"""
        <tr class="{status_class}">
            <td>{row['dataset']}</td>
            <td><span class="badge {status_class}">{status_label}</span></td>
            <td>{row['success_pct']:.1f}%</td>
            <td>{int(row['evaluated_expectations'])}</td>
            <td>{int(row['failed_expectations'])}</td>
            <td class="detail">{failed_detail}</td>
            <td>{str(row['run_time'])[:19]}</td>
        </tr>"""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Data Quality Report</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
          max-width: 1200px; margin: 2rem auto; padding: 0 1rem; color: #1a1a2e; }}
  h1 {{ font-size: 1.5rem; font-weight: 600; margin-bottom: 0.25rem; }}
  .subtitle {{ color: #666; font-size: 0.875rem; margin-bottom: 2rem; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.875rem; }}
  th {{ background: #1a1a2e; color: white; padding: 10px 12px; text-align: left; font-weight: 500; }}
  td {{ padding: 10px 12px; border-bottom: 1px solid #eee; }}
  tr.pass {{ background: #f0fdf4; }}
  tr.fail {{ background: #fff0f0; }}
  .badge {{ display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 0.75rem; font-weight: 600; }}
  .badge.pass {{ background: #dcfce7; color: #166534; }}
  .badge.fail {{ background: #fee2e2; color: #991b1b; }}
  .detail {{ color: #666; font-size: 0.8rem; max-width: 300px; }}
  .generated {{ color: #999; font-size: 0.75rem; margin-top: 1rem; }}
</style>
</head>
<body>
<h1>Data Quality Report</h1>
<p class="subtitle">Latest check results across all registered datasets</p>
<table>
  <thead>
    <tr>
      <th>Dataset</th><th>Status</th><th>Success Rate</th>
      <th>Evaluated</th><th>Failed</th><th>Failed Checks</th><th>Run Time</th>
    </tr>
  </thead>
  <tbody>{rows}</tbody>
</table>
<p class="generated">Generated: {generated_at}</p>
</body>
</html>"""


def build_prometheus_metrics(latest: pd.DataFrame) -> str:
    """Output Prometheus exposition format for scraping."""
    lines = [
        "# HELP dq_success_pct Data quality success percentage per dataset",
        "# TYPE dq_success_pct gauge",
    ]
    for _, row in latest.iterrows():
        dataset = row["dataset"].replace("-", "_")
        lines.append(f'dq_success_pct{{dataset="{dataset}"}} {row["success_pct"]}')

    lines += [
        "# HELP dq_failed_expectations Failed expectation count per dataset",
        "# TYPE dq_failed_expectations gauge",
    ]
    for _, row in latest.iterrows():
        dataset = row["dataset"].replace("-", "_")
        lines.append(f'dq_failed_expectations{{dataset="{dataset}"}} {row["failed_expectations"]}')

    return "\n".join(lines)


def run_reporting() -> dict:
    conn = pyodbc.connect(SYNAPSE_CONN_STR, autocommit=True)
    try:
        latest = fetch_latest(conn)
        trends = fetch_trends(conn)
    finally:
        conn.close()

    if latest.empty:
        logger.warning("No DQ results found in dbo.dq_results")
        return {"status": "no_data"}

    generated_at = datetime.now(timezone.utc).isoformat()

    summary = build_summary_table(latest)
    logger.info("DQ Summary:\n%s", summary)

    html = build_html_report(latest, trends, generated_at)
    metrics = build_prometheus_metrics(latest)

    # Write outputs locally (Airflow task picks them up for upload)
    with open("/tmp/dq_report.html", "w") as f:
        f.write(html)
    with open("/tmp/dq_metrics.txt", "w") as f:
        f.write(metrics)

    overall_pass = latest["success"].all()
    return {
        "status": "success",
        "overall_pass": bool(overall_pass),
        "datasets_checked": len(latest),
        "generated_at": generated_at,
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run_reporting(), indent=2))
