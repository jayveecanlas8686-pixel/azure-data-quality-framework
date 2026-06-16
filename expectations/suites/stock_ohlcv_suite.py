"""Expectation suite: real-time stock OHLCV dataset."""

import great_expectations as gx

context = gx.get_context()
suite = context.add_expectation_suite(expectation_suite_name="stock_ohlcv_suite")

suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_compound_columns_to_be_unique",
    kwargs={"column_list": ["ticker", "window_start"]},
    meta={"rationale": "PK — one row per ticker per time window"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_in_set",
    kwargs={"column": "ticker", "value_set": ["MSFT", "AAPL", "GOOGL", "AMZN", "META"]},
))

# OHLCV sanity checks
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_pair_values_a_to_be_greater_than_b",
    kwargs={"column_A": "high_price", "column_B": "low_price"},
    meta={"rationale": "High must always be >= Low"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "total_volume", "min_value": 0},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "vwap", "min_value": 0.01},
))

# Freshness: latest window should be within last 24h
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_max_to_be_between",
    kwargs={
        "column": "window_start",
        "min_value": {"$PARAMETER": "now - 86400"},
    },
    meta={"rationale": "Stale data means producer or consumer has stopped"},
))

context.save_expectation_suite(suite)
print("stock_ohlcv_suite saved.")
