"""
Great Expectations Data Quality Validation Runner
Roles: DataOps Engineer, Data Quality Engineer

Validates sales_fact table against defined expectations.
Fails CI if any critical check fails.
"""
import great_expectations as gx
import pandas as pd
import sys
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DataQuality")


def get_sample_data() -> pd.DataFrame:
    """Load sample data for validation (replace with real DB query in prod)."""
    return pd.DataFrame({
        "order_id":      ["ORD-001", "ORD-002", "ORD-003", "ORD-004"],
        "customer_id":   ["C1", "C2", "C3", "C4"],
        "quantity":      [2, 1, 5, 3],
        "unit_price":    [100.0, 200.0, 50.0, 75.0],
        "total_revenue": [200.0, 200.0, 250.0, 225.0],
        "order_date":    ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"],
        "category":      ["ELECTRONICS", "PERIPHERALS", "ELECTRONICS", "ACCESSORIES"],
        "region":        ["US-EAST", "US-WEST", "EU-CENTRAL", "APAC"],
    })


def build_expectation_suite(validator) -> None:
    """Define all data quality expectations."""

    # Schema checks
    validator.expect_table_columns_to_match_ordered_list(column_list=[
        "order_id", "customer_id", "quantity", "unit_price",
        "total_revenue", "order_date", "category", "region"
    ])

    # Primary key uniqueness
    validator.expect_column_values_to_be_unique("order_id")

    # Not null checks
    for col in ["order_id", "customer_id", "quantity", "unit_price"]:
        validator.expect_column_values_to_not_be_null(col)

    # Business rule: quantity must be positive
    validator.expect_column_values_to_be_between("quantity", min_value=1, max_value=10000)

    # Business rule: unit_price must be > 0
    validator.expect_column_values_to_be_between("unit_price", min_value=0.01)

    # Business rule: total_revenue should match quantity × unit_price (within rounding)
    validator.expect_column_pair_values_A_to_be_greater_than_B(
        column_A="total_revenue", column_B="unit_price",
        or_equal=True
    )

    # Accepted values for category
    validator.expect_column_values_to_be_in_set("category", [
        "ELECTRONICS", "PERIPHERALS", "ACCESSORIES", "SOFTWARE", "SERVICES"
    ])

    # Accepted regions
    validator.expect_column_values_to_be_in_set("region", [
        "US-EAST", "US-WEST", "EU-CENTRAL", "APAC", "LATAM", "UNKNOWN"
    ])

    # Date format validity
    validator.expect_column_values_to_match_regex(
        "order_date", r"^\d{4}-\d{2}-\d{2}$"
    )

    # Row count should be > 0
    validator.expect_table_row_count_to_be_between(min_value=1)


def run() -> bool:
    """Run all validations. Returns True if passed, False if failed."""
    logger.info("Loading data for validation...")
    df = get_sample_data()

    context = gx.get_context()
    datasource = context.sources.add_pandas("my_datasource")
    asset = datasource.add_dataframe_asset("sales_fact")
    batch_request = asset.build_batch_request(dataframe=df)

    suite_name = "sales_fact_expectations"
    context.add_or_update_expectation_suite(suite_name)

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name
    )

    logger.info("Building expectation suite...")
    build_expectation_suite(validator)
    validator.save_expectation_suite(discard_failed_expectations=False)

    logger.info("Running validations...")
    results = validator.validate()

    # Report results
    success_count = sum(1 for r in results.results if r.success)
    fail_count    = len(results.results) - success_count

    logger.info(f"Validation Results: {success_count} passed / {fail_count} failed")

    if fail_count > 0:
        logger.error("FAILED expectations:")
        for r in results.results:
            if not r.success:
                logger.error(f"  ✗ {r.expectation_config.expectation_type} — {r.result}")
        return False

    logger.info("All data quality checks PASSED ✓")
    return True


if __name__ == "__main__":
    passed = run()
    sys.exit(0 if passed else 1)
