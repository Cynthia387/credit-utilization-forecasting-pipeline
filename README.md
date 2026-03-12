# Customer Credit Utilization Forecasting Pipeline (PySpark)

A production-style PySpark pipeline that transforms raw banking transaction snapshots into a modeling-ready **customer-month dataset for credit utilization forecasting**.

The project demonstrates a scalable data engineering workflow with **PySpark data processing, time-series feature engineering, and modular ETL design**.

🚀 In addition to the DE pipeline, the repository includes a **data science exploration notebook** used for feature experimentation and modeling prototyping. The DE pipeline produces modeling-ready Parquet datasets, while the DS notebook (`customer_month_panel_mvp.ipynb`) is used to prototype transformations, validate features, and compare baseline / XGBoost models.

---

## Key Engineering Highlights

- Built a **modular PySpark data pipeline** using layered medallion architecture  
- Implemented **customer-level time-series feature engineering** with Spark window functions  
- Designed a **reproducible ETL workflow** producing modeling-ready datasets  
- Constructed a **customer-month panel dataset** for utilization forecasting  
- Generated lag and rolling features for behavioral trend modeling  

---

## Technologies

**Engineering Stack**

- Modular ETL pipeline design
- Medallion (Bronze/Silver/Gold) architecture
- Reproducible data workflows

**Data Processing**

- PySpark
- Spark SQL
- Parquet storage format

**Feature Engineering**

- Spark window functions
- Time-series lag and rolling statistics

**Modeling**

- K-Means clustering
- Utilization forecasting feature pipeline

---

## Project Architecture

The pipeline follows a **Medallion Architecture** implemented with PySpark.


                +----------------------+
                |   Raw Transaction    |
                |      Snapshot        |
                +----------+-----------+
                           |
                           v
                +----------------------+
                |       Bronze         |
                | Raw Snapshot Parquet |
                +----------+-----------+
                           |
                           v
                +----------------------+
                |       Silver         |
                | Customer-Month Panel |
                +----------+-----------+
                           |
                           v
                +----------------------+
                |       Gold Base      |
                | Customer Segmentation|
                +----------+-----------+
                           |
                           v
                +----------------------+
                |     Gold Features    |
                | Lag + Rolling Stats  |
                +----------+-----------+
                           |
                           v
                +----------------------+
                |      Gold Labels     |
                | Future Utilization   |
                +----------+-----------+
                           |
                           v
                +----------------------+
                |    Training Mart     |
                | Final Modeling Table |
                +----------------------+

---

## Repository Structure

```text
project-root
│
├── data
│   ├── raw/            # Raw CSV snapshot
│   ├── bronze/         # Bronze tables (snapshot parquet)
│   ├── silver/         # Silver customer-month base table
│   ├── gold/           # Gold base, features, labels
│   └── marts/          # Final training dataset
│
├── customer_month_panel_mvp.ipynb   # Data science experimentation notebook
│
├── src
│   ├── common
│   │   ├── spark_session.py
│   │   ├── io_utils.py
│   │   ├── logging_utils.py
│   │   └── schema.py
│   │
│   └── de
│       ├── ingest_snapshot.py
│       ├── build_silver_customer_month.py
│       ├── build_gold_customer_base.py
│       ├── build_feature_table.py
│       ├── build_labels.py
│       ├── assemble_training_set.py
│       └── run_de_pipeline.py
│
└── README.md
```

---

## Data Layers

### Bronze Layer

**Grain**: snapshot-level, one row per raw input record.  
**Purpose**: store raw banking snapshots in a reproducible, versioned Parquet format.  
**Output**: `data/bronze/bronze_customer_snapshot` (partitioned by `processing_date`).  
Applies only minimal normalization (e.g. date parsing) and preserves all source columns.

### Silver Layer – Customer Month Panel

Transforms raw data with 6‑month sales arrays into a normalized **customer–month panel**.  
**Grain**: `customer_id × month`.  
Core fields include `customer_id`, `month`, `year`, `month_num`, `monthly_spend`, `cu_crd_line`,
`cu_cur_balance`, and `ca_current_utilz`.  
This table is the base panel for all downstream segmentation and time-series features.

### Gold Base – Customer Segmentation

Adds **customer-level segmentation and limit proxies** on top of the silver panel.  
In the DS design, K-Means clusters on features like `avg_monthly_spend` / `std_monthly_spend` define
`cluster_id`, and clusters are ranked by spend level and mapped to multipliers (e.g. 1.2 / 1.5 / 1.8).  
The credit-limit proxy is defined as:

```text
credit_limit_proxy = P95(monthly_spend) × cluster_limit_multiplier
```

This yields a stable, customer-level denominator for utilization.

### Gold Features – Time-Series Features

Creates **time-series features per customer–month** using Spark window functions.  
Utilization is derived as:

```text
utilization = monthly_spend / credit_limit_proxy
utilization_capped = min(utilization, 1.2)
```

Lag features (`util_lag1..3`, `spend_lag1..3`) and rolling statistics
(`util_roll3_mean`, `util_roll3_std`, `spend_roll3_mean`) summarize recent behavior.

### Gold Labels – Forecast Targets

Defines **future-looking labels** based on forward utilization.  
Lead variables (`util_lead1..3`) capture utilization 1–3 months ahead.  
The main regression target is:

```text
y_util_3m_avg = (util_lead1 + util_lead2 + util_lead3) / 3
```

which represents the average utilization over the next three months.

### Training Mart

Combines features and labels into a **modeling-ready table**.  
Rows are filtered to ensure sufficient lags, valid rolling statistics, and non-null labels.  
The dataset is chronologically split into train / validation / test sets and saved as
`data/marts/training_customer_month_utilization` partitioned by `dataset_split`.

---

## Running the Pipeline

1. **Install dependencies**

   ```bash
   pip install -r requirements.txt
   ```

2. **Place raw data**

   Put `rams_batch_cur_20250325.csv` under:

   ```text
   data/raw/rams_batch_cur_20250325.csv
   ```

3. **Run the full pipeline**

   ```bash
   python -m src.de.run_de_pipeline
   ```

Pipeline execution order:

```text
ingest_snapshot
→ build_silver_customer_month
→ build_gold_customer_base
→ build_feature_table
→ build_labels
→ assemble_training_set
```

---

## Technologies

**Engineering Stack**

- Modular ETL pipeline design
- Medallion (Bronze/Silver/Gold) architecture
- Reproducible data workflows

**Data Processing**

- PySpark
- Spark SQL
- Parquet storage format

**Feature Engineering**

- Spark window functions
- Time-series lag and rolling statistics

**Modeling**

- K-Means clustering
- Utilization forecasting feature pipeline

---

## Future Improvements

Possible extensions:

- integrate MLflow for experiment tracking  
- add Airflow orchestration  
- deploy pipeline on a Spark cluster  
- implement automated data validation  
- add model training and evaluation stage  

---

## Author

Xiuping (Cynthia) Shen  
University of Illinois Urbana-Champaign  
Information Sciences + Data Science
