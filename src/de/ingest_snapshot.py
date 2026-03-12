"""
Bronze ingestion: load raw customer snapshot and write bronze_customer_snapshot.

This script is intentionally minimal:
- Reads the upstream CSV or Parquet snapshot
- Applies only lightweight type normalization
- Writes partitioned Parquet to the bronze layer

TODO: implement real ingestion logic once the final raw feed is defined.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from src.common.io_utils import ensure_dir, read_csv, write_parquet
from src.common.logging_utils import get_logger
from src.common.schema import TABLE_PATHS
from src.common.spark_session import get_spark


def main() -> None:
    logger = get_logger(__name__)
    spark = get_spark("bronze_ingest_snapshot")

    # TODO: replace with real raw source config (e.g., configs/de_pipeline.yaml)
    # Canonical raw path is under data/raw; keep CSV at repo root for now.
    raw_path = "data/raw/rams_batch_cur_20250325.csv"
    logger.info("Reading raw snapshot from %s", raw_path)

    df_raw = read_csv(spark, raw_path, header=True, infer_schema=True)

    # Minimal normalization: parse processing date if present.
    if "cu_processing_date" in df_raw.columns:
        df_raw = df_raw.withColumn(
            "processing_date",
            F.to_date("cu_processing_date"),
        )
    else:
        # TODO: define processing_date when upstream feed lacks an explicit date.
        df_raw = df_raw.withColumn("processing_date", F.current_date())

    output_path = TABLE_PATHS.bronze_customer_snapshot
    ensure_dir("data/bronze")
    logger.info("Writing bronze snapshot to %s (partitioned by processing_date)", output_path)

    write_parquet(df_raw, output_path, partition_by=["processing_date"])

    logger.info("Bronze ingestion completed.")


if __name__ == "__main__":
    main()

