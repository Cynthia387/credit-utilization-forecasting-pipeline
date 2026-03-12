"""
Gold Features: build gold_customer_month_features from gold_customer_month_base.

This layer creates reusable time-series features for forecasting:
- utilization
- utilization_capped
- lag features
- rolling features
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.io_utils import ensure_dir, read_parquet, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


def build_gold_customer_month_features() -> None:
    logger = get_logger(__name__)
    spark = get_spark("gold_customer_month_features")

    logger.info("Reading gold_customer_month_base from %s", TABLE_PATHS.gold_customer_month_base)
    gold_base = read_parquet(spark, TABLE_PATHS.gold_customer_month_base)

    # Window by customer ordered by month
    w = Window.partitionBy("customer_id").orderBy("month")
    w3 = w.rowsBetween(-2, 0)

    # Safe utilization calculation
    features = (
        gold_base
        .withColumn(
            "utilization",
            F.when(
                F.col("credit_limit_proxy") > 0,
                F.col("monthly_spend") / F.col("credit_limit_proxy")
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "utilization_capped",
            F.least(F.col("utilization"), F.lit(1.2))
        )
        # Lag features
        .withColumn("util_lag1", F.lag("utilization", 1).over(w))
        .withColumn("util_lag2", F.lag("utilization", 2).over(w))
        .withColumn("util_lag3", F.lag("utilization", 3).over(w))
        .withColumn("spend_lag1", F.lag("monthly_spend", 1).over(w))
        .withColumn("spend_lag2", F.lag("monthly_spend", 2).over(w))
        .withColumn("spend_lag3", F.lag("monthly_spend", 3).over(w))
        # Rolling features (current month + previous 2 months)
        .withColumn("util_roll3_mean", F.avg("utilization").over(w3))
        .withColumn("util_roll3_std", F.stddev_samp("utilization").over(w3))
        .withColumn("spend_roll3_mean", F.avg("monthly_spend").over(w3))
        .select(
            "customer_id",
            "month",
            "year",
            "month_num",
            "monthly_spend",
            "cu_crd_line",
            "cu_cur_balance",
            "ca_current_utilz",
            "cluster_id",
            "cluster_limit_multiplier",
            "credit_limit_proxy",
            "utilization",
            "utilization_capped",
            "util_lag1",
            "util_lag2",
            "util_lag3",
            "spend_lag1",
            "spend_lag2",
            "spend_lag3",
            "util_roll3_mean",
            "util_roll3_std",
            "spend_roll3_mean",
        )
    )

    output_path = TABLE_PATHS.gold_customer_month_features
    ensure_dir("data/gold")

    logger.info("Writing gold_customer_month_features to %s partitioned by year", output_path)
    write_parquet(features, output_path, partition_by=["year"])

    logger.info("Gold feature table build completed.")
    logger.info("Gold feature row count: %s", features.count())

    spark.stop()


def main() -> None:
    build_gold_customer_month_features()


if __name__ == "__main__":
    main()