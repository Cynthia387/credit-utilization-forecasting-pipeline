# Customer Credit Utilization Forecasting Pipeline (PySpark)

This project implements a **production-style data engineering and feature pipeline** for forecasting **customer-level credit utilization** using monthly transaction behavior.

The pipeline transforms raw transaction snapshots into a modeling-ready dataset through a structured **Bronze → Silver → Gold → Training Mart** architecture. It demonstrates scalable **PySpark data processing, time-series feature engineering, and modular ETL design**.

---

## Project Architecture

Raw Data  
↓  
Bronze Layer (snapshot ingestion)  
↓  
Silver Layer (customer-month panel)  
↓  
Gold Base (customer segmentation + credit proxy)  
↓  
Gold Features (lags + rolling statistics)  
↓  
Gold Labels (future utilization targets)  
↓  
Training Mart (final modeling dataset)

The entire pipeline can be executed with a single command:

```bash
python -m src.de.run_de_pipeline
```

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

**Purpose**

- Store raw snapshots in a reproducible, versioned format.

**Output**

- `data/bronze/bronze_customer_snapshot`

**Key characteristics**

- Raw transaction snapshot  
- Minimal transformation  
- Stored as Parquet for efficient downstream processing  

### Silver Layer – Customer Month Panel

Transforms raw transaction data into a customer-month level table.

**Grain**

- `customer_id × month`

**Core columns**

| column          | description                    |
| -------------- | ------------------------------ |
| customer_id    | unique customer identifier     |
| month          | month of observation           |
| monthly_spend  | aggregated monthly spend       |
| cu_crd_line    | credit line                    |
| cu_cur_balance | current balance                |
| ca_current_utilz | reported utilization         |

This layer standardizes the dataset into a panel format suitable for time-series modeling.

### Gold Base – Customer Segmentation

Creates customer-level attributes used for modeling.

**Customer Clustering**

Customers are grouped using K-Means clustering based on spend behavior.

**Features used (per customer):**

- `avg_monthly_spend`
- `std_monthly_spend`
- (in DS notebook: also tx count, category diversity, etc.)

**Cluster multipliers**

| cluster    | multiplier |
|-----------|------------|
| low spend | 1.2        |
| mid spend | 1.5        |
| high spend| 1.8        |

**Credit Limit Proxy**

An estimated credit capacity is created:

```text
credit_limit_proxy = P95(monthly_spend) × cluster_limit_multiplier
```

This provides a stable denominator for utilization modeling.

### Gold Features – Time-Series Features

Feature engineering is performed using Spark window functions.

**Utilization**

```text
utilization = monthly_spend / credit_limit_proxy
utilization_capped = min(utilization, 1.2)
```

**Lag Features**

Past behavior indicators:

- `util_lag1`, `util_lag2`, `util_lag3`
- `spend_lag1`, `spend_lag2`, `spend_lag3`

**Rolling Features**

Three-month rolling statistics:

- `util_roll3_mean`
- `util_roll3_std`
- `spend_roll3_mean`

### Gold Labels – Forecast Targets

Forecast targets are generated using future values:

- `util_lead1`
- `util_lead2`
- `util_lead3`

Final modeling target:

```text
y_util_3m_avg = (util_lead1 + util_lead2 + util_lead3) / 3
```

This represents the average utilization over the next 3 months.

### Training Mart

Final modeling dataset combining features and labels.

Rows are filtered to ensure:

- sufficient historical lags  
- valid rolling statistics  
- available future labels  

Dataset is split into:

- train  
- validation  
- test  

based on chronological month ordering.

**Final output**

- `data/marts/training_customer_month_utilization`

**Example feature record**

```text
customer_id  month      util_lag1  util_roll3_mean  y_util_3m_avg
A123         2024-09    0.31       0.29             0.34
```

This row represents:

- historical utilization behavior  
- rolling statistics  
- future utilization target  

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

## Technologies Used

- PySpark  
- Parquet data storage  
- Window functions  
- K-Means clustering  
- Modular Python ETL design  
- Feature engineering for time-series forecasting  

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

Xiuping Shen  
University of Illinois Urbana-Champaign  
Information Sciences + Data Science
