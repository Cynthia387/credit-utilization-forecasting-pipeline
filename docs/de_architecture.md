### Data Engineering Architecture (Customer-Month Utilization)

This document sketches the **high-level DE architecture** that sits alongside the
existing data science notebook workflow. The goal is to provide a clear, modular,
PySpark-based batch pipeline that can be run locally first and evolved later.

#### Layers and Tables

- **Bronze**
  - `bronze_customer_snapshot` (Parquet, partitioned by `processing_date`)
  - Ingested from the raw snapshot feed (current CSV `rams_batch_cur_20250325.csv`).

- **Silver**
  - `silver_customer_month_base` (Parquet, partitioned by `year`)
  - Grain: `customer_id × month`
  - Contains: monthly spend and core credit-line fields.

- **Gold**
  - `gold_customer_month_base`
  - `gold_customer_month_features`
  - `gold_customer_month_labels`
  - All stored as Parquet and partitioned by `year`.

- **Mart**
  - `training_customer_month_utilization` (Parquet, partitioned by `dataset_split`)
  - Used as the primary training dataset for ML models.

#### Execution Model

- **Engine**: PySpark (local `SparkSession`), no external orchestration yet.
- **Storage**: local filesystem, Parquet files organized by layer and partition.
- **Ownership**:
  - DE pipeline modules live under `src/de/`.
  - Shared utilities (Spark session, IO, logging, table paths) live under `src/common/`.

