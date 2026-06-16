"""
Expectation suite: products dataset.

Defines the data contract for dbo.products / silver products layer.
Run `python expectations/suites/products_suite.py` to regenerate the suite JSON.

Expectations philosophy:
  - Be specific: vague expectations (e.g. not_null on every column) catch nothing useful.
  - Be measurable: use mostly_=0.99 for columns with acceptable null rates,
    not mostly_=0.5 which would pass broken data.
  - Test business rules, not just types: price > 0 is a business rule; it's not
    enough to check price is a float.
"""

import great_expectations as gx

context = gx.get_context()

suite = context.add_expectation_suite(expectation_suite_name="products_suite")

# ── Primary key ────────────────────────────────────────────────────────────────
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_unique",
    kwargs={"column": "product_id"},
    meta={"rationale": "product_id is the PK; duplicates corrupt joins downstream"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "product_id"},
))

# ── Business rules ─────────────────────────────────────────────────────────────
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "unit_price", "min_value": 0.01, "max_value": 100_000.00},
    meta={"rationale": "Negative or zero prices indicate ETL parsing failure"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "unit_price"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_in_set",
    kwargs={
        "column": "product_category",
        "value_set": ["electronics", "jewelery", "men's clothing", "women's clothing"],
    },
    meta={"rationale": "Unexpected categories indicate a new upstream category or a mapping bug"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "avg_rating", "min_value": 0.0, "max_value": 5.0, "mostly": 0.99},
    meta={"rationale": "Ratings outside 0–5 are invalid; 1% tolerance for missing/null"},
))

# ── Freshness ──────────────────────────────────────────────────────────────────
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "ingestion_date", "mostly": 1.0},
))

# ── Row count guard ────────────────────────────────────────────────────────────
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_table_row_count_to_be_between",
    kwargs={"min_value": 10, "max_value": 1_000_000},
    meta={"rationale": "Fewer than 10 rows suggests a failed or partial ingestion"},
))

context.save_expectation_suite(suite)
print("products_suite saved.")
