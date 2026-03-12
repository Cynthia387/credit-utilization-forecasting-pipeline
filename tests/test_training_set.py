"""
Basic tests for the training_customer_month_utilization mart.

These tests only validate high-level expectations (columns, non-empty),
not business correctness.
"""

from pathlib import Path

import pandas as pd


def test_training_mart_optional_smoke() -> None:
    """
    If the Parquet mart exists, verify required columns and non-empty shape.

    The test is lenient: if the mart is missing, it simply skips.
    """
    path = Path("data/marts/training_customer_month_utilization")
    if not path.exists():
        # Allow running tests before the DE pipeline has been executed.
        return

    df = pd.read_parquet(path.as_posix())
    assert not df.empty
    for col in ["customer_id", "month", "y_util_3m_avg", "dataset_split"]:
        assert col in df.columns

