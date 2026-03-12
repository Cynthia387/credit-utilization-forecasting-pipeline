"""
Gold: build gold_customer_month_base from silver_customer_month_base.

This version implements a spend-based customer profile using fields currently
available in the DE pipeline.

Customer-level outputs:
- cluster_id
- cluster_limit_multiplier
- credit_limit_proxy

These are then joined back to the customer-month base table.
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import functions as F
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

from src.common.io_utils import ensure_dir, read_parquet, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


def build_gold_customer_month_base() -> None:
    logger = get_logger(__name__)
    spark = get_spark("gold_customer_month_base")

    logger.info("Reading silver_customer_month_base from %s", TABLE_PATHS.silver_customer_month_base)
    silver = read_parquet(spark, TABLE_PATHS.silver_customer_month_base)

    # --------------------------------------------------
    # Step 1: Build customer-level spend profile
    # --------------------------------------------------
    customer_profile_spark = (
        silver.groupBy("customer_id")
        .agg(
            F.avg("monthly_spend").alias("avg_monthly_spend"),
            F.stddev_samp("monthly_spend").alias("std_monthly_spend"),
            F.expr("percentile_approx(monthly_spend, 0.95)").alias("p95_monthly_spend"),
            F.countDistinct("month").alias("n_months"),
        )
        .withColumn(
            "std_monthly_spend",
            F.coalesce(F.col("std_monthly_spend"), F.lit(0.0))
        )
    )

    logger.info("Converting customer profile to pandas for local clustering")
    customer_profile_pd = customer_profile_spark.toPandas()

    if customer_profile_pd.empty:
        raise ValueError("Customer profile is empty; cannot build gold customer base.")

    # --------------------------------------------------
    # Step 2: Fit customer-level clusters
    # V1 uses spend-only clustering because current Silver does not yet include
    # txn_count / category / night usage features from the notebook.
    # --------------------------------------------------
    cluster_features = [
        "avg_monthly_spend",
        "std_monthly_spend",
    ]

    X = customer_profile_pd[cluster_features].copy()

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    kmeans = KMeans(n_clusters=3, random_state=42, n_init=10)
    customer_profile_pd["cluster_id"] = kmeans.fit_predict(X_scaled)

    # --------------------------------------------------
    # Step 3: Rank clusters by average spend and assign multipliers
    # lowest-spend cluster -> 1.2
    # middle-spend cluster -> 1.5
    # highest-spend cluster -> 1.8
    # --------------------------------------------------
    cluster_order = (
        customer_profile_pd.groupby("cluster_id")["avg_monthly_spend"]
        .mean()
        .sort_values()
        .index
        .tolist()
    )

    if len(cluster_order) != 3:
        raise ValueError(f"Expected 3 clusters, got {len(cluster_order)}")

    multiplier_map = {
        cluster_order[0]: 1.2,
        cluster_order[1]: 1.5,
        cluster_order[2]: 1.8,
    }

    customer_profile_pd["cluster_limit_multiplier"] = customer_profile_pd["cluster_id"].map(multiplier_map)

    # --------------------------------------------------
    # Step 4: Create customer-level credit_limit_proxy
    # --------------------------------------------------
    customer_profile_pd["credit_limit_proxy"] = (
        customer_profile_pd["p95_monthly_spend"] * customer_profile_pd["cluster_limit_multiplier"]
    )

    # Safety fallback: avoid divide-by-zero downstream
    customer_profile_pd["credit_limit_proxy"] = customer_profile_pd["credit_limit_proxy"].fillna(0.0)

    # Keep only needed join-back columns
    customer_profile_pd = customer_profile_pd[
        [
            "customer_id",
            "cluster_id",
            "cluster_limit_multiplier",
            "credit_limit_proxy",
        ]
    ]

    logger.info("Converting clustered customer profile back to Spark")
    customer_profile_enriched = spark.createDataFrame(customer_profile_pd)

    # --------------------------------------------------
    # Step 5: Join back to month-level Silver table
    # --------------------------------------------------
    gold_base = (
        silver.join(customer_profile_enriched, on="customer_id", how="left")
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
        )
    )

    output_path = TABLE_PATHS.gold_customer_month_base
    ensure_dir("data/gold")

    logger.info("Writing gold_customer_month_base to %s partitioned by year", output_path)
    write_parquet(gold_base, output_path, partition_by=["year"])

    logger.info("Gold customer-month base build completed.")
    logger.info("Gold row count: %s", gold_base.count())

    spark.stop()


def main() -> None:
    build_gold_customer_month_base()


if __name__ == "__main__":
    main()