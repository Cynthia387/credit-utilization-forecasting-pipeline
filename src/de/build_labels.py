"""
Gold Labels: build gold_customer_month_labels from gold_customer_month_base.

This layer creates reusable forecasting labels:
- util_lead1
- util_lead2
- util_lead3
- y_util_3m_avg
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.io_utils import ensure_dir, read_parquet, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


def build_gold_customer_month_labels() -> None:
    logger = get_logger(__name__)
    spark = get_spark("gold_customer_month_labels")

    logger.info("Reading gold_customer_month_base from %s", TABLE_PATHS.gold_customer_month_base)
    gold_base = read_parquet(spark, TABLE_PATHS.gold_customer_month_base)

    w = Window.partitionBy("customer_id").orderBy("month")

    labels = (
        gold_base
        .withColumn(
            "utilization",
            F.when(
                F.col("credit_limit_proxy") > 0,
                F.col("monthly_spend") / F.col("credit_limit_proxy")
            ).otherwise(F.lit(0.0))
        )
        .withColumn("util_lead1", F.lead("utilization", 1).over(w))
        .withColumn("util_lead2", F.lead("utilization", 2).over(w))
        .withColumn("util_lead3", F.lead("utilization", 3).over(w))
        .withColumn(
            "y_util_3m_avg",
            (F.col("util_lead1") + F.col("util_lead2") + F.col("util_lead3")) / F.lit(3.0)
        )
        .select(
            "customer_id",
            "month",
            "util_lead1",
            "util_lead2",
            "util_lead3",
            "y_util_3m_avg",
        )
    )

    output_path = TABLE_PATHS.gold_customer_month_labels
    ensure_dir("data/gold")

    logger.info("Writing gold_customer_month_labels to %s", output_path)
    write_parquet(labels, output_path)

    logger.info("Gold labels table build completed.")
    logger.info("Gold labels row count: %s", labels.count())

    spark.stop()


def main() -> None:
    build_gold_customer_month_labels()


if __name__ == "__main__":
    main()