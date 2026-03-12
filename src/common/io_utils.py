from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    """
    Read a Parquet dataset from the given path.

    The path is treated as relative to the project root unless absolute.
    """
    return spark.read.parquet(path)


def read_csv(
    spark: SparkSession,
    path: str,
    header: bool = True,
    infer_schema: bool = True,
) -> DataFrame:
    """
    Convenience helper to read CSV files with common options.

    Intended for local raw-ingestion scenarios.
    """
    return (
        spark.read.option("header", str(header).lower())
        .option("inferSchema", str(infer_schema).lower())
        .csv(path)
    )


def write_parquet(
    df: DataFrame,
    path: str,
    partition_by: Optional[list[str]] = None,
    mode: str = "overwrite",
) -> None:
    """
    Write a DataFrame to Parquet, optionally partitioned.

    This is the main sink utility for bronze/silver/gold/mart layers.
    """
    writer = df.write.mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def ensure_dir(path: str) -> None:
    """Create a directory (and parents) if it does not exist."""
    Path(path).mkdir(parents=True, exist_ok=True)

