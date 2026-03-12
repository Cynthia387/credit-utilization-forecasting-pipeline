"""
Smoke tests for schema / path configuration used in the DE pipeline.

These tests are intentionally lightweight and safe to run locally.
"""

from src.common.schema import TABLE_PATHS


def test_table_paths_have_expected_attributes() -> None:
    assert hasattr(TABLE_PATHS, "bronze_customer_snapshot")
    assert hasattr(TABLE_PATHS, "silver_customer_month_base")
    assert hasattr(TABLE_PATHS, "gold_customer_month_base")
    assert hasattr(TABLE_PATHS, "gold_customer_month_features")
    assert hasattr(TABLE_PATHS, "gold_customer_month_labels")
    assert hasattr(TABLE_PATHS, "training_customer_month_utilization")

