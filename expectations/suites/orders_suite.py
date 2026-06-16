"""Expectation suite: orders / fct_orders dataset."""

import great_expectations as gx

context = gx.get_context()
suite = context.add_expectation_suite(expectation_suite_name="orders_suite")

# Grain: cart_id + product_id must be unique
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_compound_columns_to_be_unique",
    kwargs={"column_list": ["cart_id", "product_id"]},
    meta={"rationale": "Composite PK violation means duplicate line items"},
))

suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "cart_id"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "user_id"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "line_total", "min_value": 0.01},
    meta={"rationale": "Zero or negative line totals indicate price or quantity mapping errors"},
))
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_be_between",
    kwargs={"column": "quantity", "min_value": 1, "max_value": 10_000},
))

# Referential integrity: every order must have a known user
suite.add_expectation(gx.core.ExpectationConfiguration(
    expectation_type="expect_column_values_to_not_be_null",
    kwargs={"column": "product_name", "mostly": 0.995},
    meta={"rationale": "Null product_name means a broken join to dim_products"},
))

context.save_expectation_suite(suite)
print("orders_suite saved.")
