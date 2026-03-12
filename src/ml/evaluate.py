"""
Evaluation utilities for baseline and XGBoost models.

This script is a simple entry point to:
- Load predictions and ground truth
- Compute regression metrics
- Persist them to artifacts/metrics

TODO: standardize on a metrics schema and reuse across models.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

from src.common.logging_utils import get_logger


def evaluate_regression(y_true: pd.Series, y_pred: pd.Series) -> dict:
    mae = mean_absolute_error(y_true, y_pred)
    mse = mean_squared_error(y_true, y_pred)
    rmse = float(np.sqrt(mse))
    r2 = r2_score(y_true, y_pred)
    return {"MAE": mae, "RMSE": rmse, "R2": r2}


def main() -> None:
    logger = get_logger(__name__)

    # Placeholder: in a full implementation, we would:
    # - read predictions from artifacts or a scoring table
    # - compute metrics for each model run
    logger.info("Evaluation script placeholder - no-op for now.")
    logger.info(
        "TODO: wire this to data/ds_pipeline/model_results_baseline_xgb.csv "
        "or new prediction artifacts."
    )


if __name__ == "__main__":
    main()

