# Customer Credit Utilization Forecasting — End-to-End Data Pipeline

An end-to-end project covering both **data engineering** and **data science**: a production-style PySpark pipeline transforms raw banking transaction snapshots into a modeling-ready customer-month dataset, which is then used to train and evaluate a credit utilization forecasting model.

---

## SHAP Feature Importance

![SHAP Beeswarm](outputs/eda/shap_beeswarm.png)

*Utilization lags and month are the dominant drivers of future credit usage — raw credit line has near-zero impact.*

---

## Model Performance (Test Set: Jan–Mar 2025)

![Monthly Error Comparison](outputs/eda/monthly_error_comparison.png)

| Model | MAE | RMSE |
|---|---|---|
| Lag-1 Baseline | 0.1500 | 0.2386 |
| Ridge Regression | 0.1281 | 0.1522 |
| XGBoost (default) | 0.1252 | 0.2304 |
| **XGBoost (tuned)** | **0.1189** | **0.1750** |

XGBoost (tuned) outperforms the lag-1 baseline by **20.7%** on MAE. XGBoost achieves lower MAE in 2/3 test months; Ridge's RMSE advantage is concentrated in Jan 2025, likely driven by extreme spending events.

---

## Data Engineering Highlights

- Built a **modular PySpark data pipeline** using layered Medallion architecture (Bronze → Silver → Gold → Mart)
- Implemented **customer-level time-series feature engineering** with Spark window functions (lag and rolling statistics)
- Designed a **reproducible ETL workflow** producing modeling-ready Parquet datasets partitioned by date

## Data Science Highlights

- Applied **80/20 calendar-month train/test split** to prevent data leakage on time-series data
- Trained **XGBoost regressor** with manual Grid Search tuning across `max_depth`, `learning_rate`, `n_estimators` — achieving MAE = 0.119 on an out-of-time test set
- Benchmarked against lag-1 baseline and Ridge regression; conducted **SHAP interpretability analysis** with `TreeExplainer` to identify key predictors
- Performed **EDA on customer behavioral panel**: spending distribution, utilization risk segmentation, seasonal trends, and correlation heatmap — surfacing seasonal spikes in high-risk utilization

---

## Technologies

| Category | Tools |
|---|---|
| Data Processing | PySpark, Spark SQL, Parquet |
| Feature Engineering | Spark window functions, time-series lags & rolling stats |
| Modeling | XGBoost, scikit-learn (Ridge, GridSearch) |
| Interpretability | SHAP (TreeExplainer) |
| Architecture | Medallion (Bronze / Silver / Gold) |

---

## Project Architecture

```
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
           |
           v
+----------------------+
|    DS Notebook       |
| XGBoost + SHAP + EDA |
+----------------------+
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
├── customer_month_panel_mvp.ipynb   # DS notebook: EDA, modeling, SHAP
├── outputs/eda/                     # Saved visualizations
│
├── src
│   ├── common/         # Spark session, I/O utils, logging, schema
│   └── de/             # ETL pipeline steps + run_de_pipeline.py
│
└── README.md
```

---

## Running the Pipeline

1. **Install dependencies**

   ```bash
   pip install -r requirements.txt
   ```

2. **Place raw data**

   ```text
   data/raw/rams_batch_cur_20250325.csv
   ```

3. **Run the full DE pipeline**

   ```bash
   python -m src.de.run_de_pipeline
   ```

4. **Run the DS notebook**

   Open `customer_month_panel_mvp.ipynb` and run all cells.

---

## Author

Xiuping (Cynthia) Shen  
University of Illinois Urbana-Champaign  
Information Sciences + Data Science
