from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "customer-month-pipeline") -> SparkSession:
    """
    Create or get a local SparkSession with a small set of sensible defaults.

    This keeps DE and ML scripts consistent in how they initialize Spark.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

