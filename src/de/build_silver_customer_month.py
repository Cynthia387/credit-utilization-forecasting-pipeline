"""
Silver: build silver_customer_month_base from bronze_customer_snapshot.

Output grain:
- one row per customer_id per month

This step expands the 6-month sales snapshot into a long customer-month table.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.io_utils import ensure_dir, read_parquet, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


REQUIRED_COLUMNS = [
    "cu_account_nbr",
    "cu_processing_date",
    "cu_crd_line",
    "cu_cur_balance",
    "ca_current_utilz",
    "mo_tot_sales_array_1",
    "mo_tot_sales_array_2",
    "mo_tot_sales_array_3",
    "mo_tot_sales_array_4",
    "mo_tot_sales_array_5",
    "mo_tot_sales_array_6",
]


def validate_required_columns(df: DataFrame) -> None:
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns in bronze snapshot: {missing}")


def build_silver_customer_month_base() -> None:
    logger = get_logger(__name__)
    spark = get_spark("silver_customer_month_base")

    logger.info("Reading bronze snapshot from %s", TABLE_PATHS.bronze_customer_snapshot)
    bronze = read_parquet(spark, TABLE_PATHS.bronze_customer_snapshot)

    validate_required_columns(bronze)

    # Standardize base fields
    base_df = (
        bronze.select(
            F.col("cu_account_nbr").cast("string").alias("customer_id"),
            F.to_date("cu_processing_date").alias("processing_date"),
            F.col("cu_crd_line").cast("double").alias("cu_crd_line"),
            F.col("cu_cur_balance").cast("double").alias("cu_cur_balance"),
            F.col("ca_current_utilz").cast("double").alias("ca_current_utilz"),
            F.col("mo_tot_sales_array_1").cast("double").alias("mo_tot_sales_array_1"),
            F.col("mo_tot_sales_array_2").cast("double").alias("mo_tot_sales_array_2"),
            F.col("mo_tot_sales_array_3").cast("double").alias("mo_tot_sales_array_3"),
            F.col("mo_tot_sales_array_4").cast("double").alias("mo_tot_sales_array_4"),
            F.col("mo_tot_sales_array_5").cast("double").alias("mo_tot_sales_array_5"),
            F.col("mo_tot_sales_array_6").cast("double").alias("mo_tot_sales_array_6"),
        )
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("processing_date").isNotNull())
    )

    # Expand wide snapshot to long monthly rows.
    # Assumption aligned with the DS notebook design:
    # - mo_tot_sales_array_6 is the most recent month
    # - mo_tot_sales_array_1 is the oldest month
    long_df = base_df.selectExpr(
        "customer_id",
        "processing_date",
        "cu_crd_line",
        "cu_cur_balance",
        "ca_current_utilz",
        """
        stack(
            6,
            1, mo_tot_sales_array_1,
            2, mo_tot_sales_array_2,
            3, mo_tot_sales_array_3,
            4, mo_tot_sales_array_4,
            5, mo_tot_sales_array_5,
            6, mo_tot_sales_array_6
        ) as (sales_month_idx, monthly_spend)
        """
    )

    # Map sales_month_idx to actual month:
    # idx=6 -> processing month
    # idx=5 -> processing month - 1
    # ...
    # idx=1 -> processing month - 5
    silver = (
        long_df.withColumn(
            "month",
            F.add_months(
                F.trunc(F.col("processing_date"), "month"),
                F.col("sales_month_idx") - F.lit(6),
            ),
        )
        .withColumn("year", F.year("month"))
        .withColumn("month_num", F.month("month"))
        .withColumn("monthly_spend", F.coalesce(F.col("monthly_spend"), F.lit(0.0)))
        .select(
            "customer_id",
            "month",
            "year",
            "month_num",
            "monthly_spend",
            "cu_crd_line",
            "cu_cur_balance",
            "ca_current_utilz",
        )
        .dropDuplicates(["customer_id", "month"])
    )

    output_path = TABLE_PATHS.silver_customer_month_base
    ensure_dir("data/silver")

    logger.info("Writing silver_customer_month_base to %s partitioned by year", output_path)
    write_parquet(silver, output_path, partition_by=["year"])

    logger.info("Silver customer-month base build completed.")
    logger.info("Silver row count: %s", silver.count())

    spark.stop()


def main() -> None:
    build_silver_customer_month_base()


if __name__ == "__main__":
    main()