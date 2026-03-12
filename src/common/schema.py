"""
Lightweight schema / table-name declarations for the customer-month pipeline.

This module centralizes dataset names so DE and ML code stay consistent.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class TablePaths:
    bronze_customer_snapshot: str = "data/bronze/bronze_customer_snapshot"
    silver_customer_month_base: str = "data/silver/silver_customer_month_base"
    gold_customer_month_base: str = "data/gold/gold_customer_month_base"
    gold_customer_month_features: str = "data/gold/gold_customer_month_features"
    gold_customer_month_labels: str = "data/gold/gold_customer_month_labels"
    training_customer_month_utilization: str = (
        "data/marts/training_customer_month_utilization"
    )


TABLE_PATHS = TablePaths()

