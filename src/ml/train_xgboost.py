"""
Train an XGBoost regression model on the customer-month training mart.

This mirrors the DS notebook but uses the Parquet mart as the main data source.

TODO: wire this to configs/ml_training.yaml for hyperparameters and features.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
from xgboost import XGBRegressor

from src.common.logging_utils import get_logger


def main() -> None:
    logger = get_logger(__name__)

    # For now, re-use the DS-generated CSV modeling table to avoid duplicating feature logic.
    # TODO: migrate to the Parquet mart at data/marts/training_customer_month_utilization.
    path = "data/ds_pipeline/customer_month_model_df.csv"
    logger.info("Loading modeling data from %s", path)
    df = pd.read_csv(path)

    target_col = "y_util_3m_avg"
    exclude_cols = {
        "customer_id",
        "month",
        "util_lead1",
        "util_lead2",
        "util_lead3",
        target_col,
    }

    feature_cols = [c for c in df.columns if c not in exclude_cols]
    logger.info("Number of features: %d", len(feature_cols))

    X = df[feature_cols].copy()
    y = df[target_col].copy()

    # Simple train/valid split by index; TODO: time-based split aligned with mart.
    split_idx = int(len(df) * 0.8)
    X_train, X_valid = X.iloc[:split_idx], X.iloc[split_idx:]
    y_train, y_valid = y.iloc[:split_idx], y.iloc[split_idx:]

    model = XGBRegressor(
        n_estimators=300,
        max_depth=6,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        objective="reg:squarederror",
        random_state=42,
        n_jobs=-1,
    )

    logger.info("Fitting XGBoost model...")
    model.fit(
        X_train,
        y_train,
        eval_set=[(X_train, y_train), (X_valid, y_valid)],
        verbose=False,
    )

    artifacts_dir = Path("artifacts/models")
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    model_path = artifacts_dir / "xgb_customer_month_utilization.json"
    model.save_model(model_path.as_posix())
    logger.info("Saved XGBoost model to %s", model_path)

    # TODO: write metrics to artifacts/metrics.


if __name__ == "__main__":
    main()

