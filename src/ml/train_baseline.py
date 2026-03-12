"""
Train a simple baseline model for utilization forecasting.

Baseline idea:
- Predict y_util_3m_avg using the previous month's utilization (util_lag1).

This script is intentionally minimal and delegates data access to the mart.
"""

from __future__ import annotations

import pandas as pd

from src.common.logging_utils import get_logger


def main() -> None:
    logger = get_logger(__name__)

    # For now, read from the DS-generated CSV modeling table for convenience.
    # TODO: switch to reading from the Parquet mart (training_customer_month_utilization).
    path = "data/ds_pipeline/customer_month_model_df.csv"
    logger.info("Loading modeling data from %s", path)
    df = pd.read_csv(path)

    target_col = "y_util_3m_avg"
    baseline_col = "util_lag1"

    mask = df[[target_col, baseline_col]].notna().all(axis=1)
    df = df[mask].copy()

    # Simple baseline prediction
    df["y_pred_baseline"] = df[baseline_col]

    logger.info("Baseline training complete (no parameters to fit).")
    logger.info("Rows used: %d", len(df))

    # TODO: compute and persist simple metrics to artifacts/metrics.


if __name__ == "__main__":
    main()

