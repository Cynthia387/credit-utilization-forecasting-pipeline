"""
Training Mart: assemble training_customer_month_utilization
from gold_customer_month_features and gold_customer_month_labels.

This layer joins reusable features + labels and filters to rows that are
fully usable for supervised forecasting.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from src.common.io_utils import ensure_dir, read_parquet, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


def assemble_training_mart() -> None:
    logger = get_logger(__name__)
    spark = get_spark("training_customer_month_utilization")

    logger.info("Reading gold features from %s", TABLE_PATHS.gold_customer_month_features)
    features = read_parquet(spark, TABLE_PATHS.gold_customer_month_features)

    logger.info("Reading gold labels from %s", TABLE_PATHS.gold_customer_month_labels)
    labels = read_parquet(spark, TABLE_PATHS.gold_customer_month_labels)

    joined = features.join(labels, on=["customer_id", "month"], how="inner")

    # Keep only rows with sufficient history + available future labels
    training = (
        joined
        .filter(F.col("util_lag1").isNotNull())
        .filter(F.col("util_lag2").isNotNull())
        .filter(F.col("util_lag3").isNotNull())
        .filter(F.col("spend_lag1").isNotNull())
        .filter(F.col("spend_lag2").isNotNull())
        .filter(F.col("spend_lag3").isNotNull())
        .filter(F.col("util_roll3_mean").isNotNull())
        .filter(F.col("spend_roll3_mean").isNotNull())
        .filter(F.col("y_util_3m_avg").isNotNull())
    )

        # Dynamic time-based split aligned with the DS notebook:
    # first 70% of months -> train
    # next 15% -> valid
    # last 15% -> test
    month_rows = (
        training.select("month")
        .distinct()
        .orderBy("month")
        .collect()
    )
    unique_months = [row["month"] for row in month_rows]

    n_months = len(unique_months)

    if n_months < 3:
        raise ValueError(f"Need at least 3 unique months for train/valid/test split, got {n_months}")

    train_end = max(1, int(n_months * 0.70))
    valid_end = max(train_end + 1, int(n_months * 0.85))

    if valid_end >= n_months:
        valid_end = n_months - 1

    train_months = unique_months[:train_end]
    valid_months = unique_months[train_end:valid_end]
    test_months = unique_months[valid_end:]

    logger.info("Unique months: %s", unique_months)
    logger.info("Train months: %s", train_months)
    logger.info("Valid months: %s", valid_months)
    logger.info("Test months: %s", test_months)

    training = (
        training
        .withColumn(
            "dataset_split",
            F.when(F.col("month").isin(train_months), F.lit("train"))
             .when(F.col("month").isin(valid_months), F.lit("valid"))
             .otherwise(F.lit("test"))
        )
    )
    
    output_path = TABLE_PATHS.training_customer_month_utilization
    ensure_dir("data/marts")

    logger.info("Writing training_customer_month_utilization to %s partitioned by year", output_path)
    write_parquet(training, output_path, partition_by=["year"])

    logger.info("Training mart build completed.")
    logger.info("Training mart row count: %s", training.count())

    spark.stop()


def main() -> None:
    assemble_training_mart()


if __name__ == "__main__":
    main()