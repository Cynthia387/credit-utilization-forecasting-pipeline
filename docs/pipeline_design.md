### Customer-Month Pipeline Design (DE View)

This document describes the **batch pipeline** that mirrors the existing DS work
in `customer_month_panel_mvp.ipynb`, but expressed as PySpark ETL steps.

#### Target Tables

- **Bronze**
  - `bronze_customer_snapshot`
    - Source: raw snapshot feed (currently `rams_batch_cur_20250325.csv`).
    - Storage: Parquet under `data/bronze/bronze_customer_snapshot`, partitioned by `processing_date`.

- **Silver**
  - `silver_customer_month_base`
    - Grain: `customer_id × month`.
    - Core columns: `customer_id`, `month`, `year`, `month_num`, `monthly_spend`,
      `cu_crd_line`, `cu_cur_balance`, `ca_current_utilz`.

- **Gold**
  - `gold_customer_month_base`: adds clustering / credit limit proxy.
  - `gold_customer_month_features`: adds time-series features (lags, rolling).
  - `gold_customer_month_labels`: adds label columns (future utilization, `y_util_3m_avg`).

- **Mart**
  - `training_customer_month_utilization`:
    - Join of gold features + labels.
    - Filtered to rows with complete history and labels.
    - Includes `dataset_split` ∈ {`train`, `valid`, `test`}.

#### Storage Conventions

- **Format**: Parquet for all DE-managed tables.
- **Partitions**:
  - Bronze: `processing_date`.
  - Silver / Gold: `year`.
  - Mart: `dataset_split`.

#### Module Mapping (src/de/)

- `ingest_snapshot.py` → bronze ingestion.
- `build_silver_customer_month.py` → silver base.
- `build_gold_customer_base.py` → gold base.
- `build_feature_table.py` → gold features.
- `build_labels.py` → gold labels.
- `assemble_training_set.py` → mart assembly.
- `run_de_pipeline.py` → orchestration for local batch runs.

Each module currently contains **TODO comments** where the detailed business logic
from the DS notebook will be ported and hardened.

