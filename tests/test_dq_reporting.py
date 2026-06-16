"""Unit tests for DQ reporting / dashboard generation."""

import json
import pandas as pd
import pytest

from reporting.dq_dashboard import (
    build_summary_table,
    build_html_report,
    build_prometheus_metrics,
)


@pytest.fixture
def sample_latest():
    return pd.DataFrame([
        {
            "dataset": "products_checkpoint",
            "run_time": "2024-03-15 12:00:00",
            "success": 1,
            "evaluated_expectations": 12,
            "successful_expectations": 12,
            "failed_expectations": 0,
            "success_pct": 100.0,
            "failed_checks_json": "[]",
        },
        {
            "dataset": "orders_checkpoint",
            "run_time": "2024-03-15 12:01:00",
            "success": 0,
            "evaluated_expectations": 8,
            "successful_expectations": 6,
            "failed_expectations": 2,
            "success_pct": 75.0,
            "failed_checks_json": json.dumps([
                {"expectation_type": "expect_column_values_to_be_between",
                 "kwargs": {"column": "line_total"}, "observed_value": "-1.00"}
            ]),
        },
    ])


@pytest.fixture
def sample_trends():
    return pd.DataFrame([
        {
            "dataset": "products_checkpoint",
            "check_date": "2024-03-15",
            "total_runs": 1,
            "passed_runs": 1,
            "avg_success_pct": 100.0,
            "avg_failed_expectations": 0,
            "worst_success_pct": 100.0,
            "max_failed_expectations": 0,
        }
    ])


class TestBuildSummaryTable:
    def test_returns_string(self, sample_latest):
        result = build_summary_table(sample_latest)
        assert isinstance(result, str)

    def test_contains_pass_and_fail(self, sample_latest):
        result = build_summary_table(sample_latest)
        assert "PASS" in result
        assert "FAIL" in result

    def test_contains_dataset_names(self, sample_latest):
        result = build_summary_table(sample_latest)
        assert "products_checkpoint" in result
        assert "orders_checkpoint" in result


class TestBuildHtmlReport:
    def test_returns_valid_html(self, sample_latest, sample_trends):
        html = build_html_report(sample_latest, sample_trends, "2024-03-15T12:00:00Z")
        assert "<!DOCTYPE html>" in html
        assert "<table>" in html

    def test_contains_both_datasets(self, sample_latest, sample_trends):
        html = build_html_report(sample_latest, sample_trends, "2024-03-15T12:00:00Z")
        assert "products_checkpoint" in html
        assert "orders_checkpoint" in html

    def test_failure_row_has_fail_badge(self, sample_latest, sample_trends):
        html = build_html_report(sample_latest, sample_trends, "2024-03-15T12:00:00Z")
        assert 'badge fail' in html

    def test_pass_row_has_pass_badge(self, sample_latest, sample_trends):
        html = build_html_report(sample_latest, sample_trends, "2024-03-15T12:00:00Z")
        assert 'badge pass' in html


class TestBuildPrometheusMetrics:
    def test_contains_metric_names(self, sample_latest):
        metrics = build_prometheus_metrics(sample_latest)
        assert "dq_success_pct" in metrics
        assert "dq_failed_expectations" in metrics

    def test_contains_dataset_labels(self, sample_latest):
        metrics = build_prometheus_metrics(sample_latest)
        assert "products_checkpoint" in metrics
        assert "orders_checkpoint" in metrics

    def test_values_are_numeric(self, sample_latest):
        metrics = build_prometheus_metrics(sample_latest)
        for line in metrics.split("\n"):
            if line and not line.startswith("#"):
                value = line.split("} ")[-1]
                float(value)  # should not raise

    def test_hyphens_replaced_with_underscores(self):
        df = pd.DataFrame([{
            "dataset": "my-dataset",
            "success_pct": 90.0,
            "failed_expectations": 1,
        }])
        metrics = build_prometheus_metrics(df)
        assert "my_dataset" in metrics
        assert "my-dataset" not in metrics
