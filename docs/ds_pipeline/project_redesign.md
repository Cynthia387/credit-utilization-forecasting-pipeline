# Transaction-Based Credit Utilization Forecasting
Project Redesign Plan

## 1. Project Background

This project is an upgraded version of the Synchrony Financial Datathon modeling project.

The original datathon task focused on predicting customer credit balance using tabular features derived from transaction history.

To strengthen the project for a Data Science portfolio, the project is redesigned into a **time-series forecasting problem**:

Goal:
Predict **future 3-month credit utilization** using transaction behavior.

Core idea:

Transaction logs  
→ Customer-month behavioral panel  
→ Time-series feature engineering  
→ Multi-horizon forecasting  
→ Credit utilization prediction

---

# 2. Dataset

Primary dataset:

Credit Card Transactions Dataset  
~1.85M transaction records  
~1000 customers  
Time span: 2019–2020

Key fields:

- cc_num (customer identifier)
- trans_date_trans_time (transaction timestamp)
- amt (transaction amount)
- merchant
- category
- location attributes

Transactions will be aggregated into a **customer-month panel** for modeling.

---

# 3. Target Variable

The target variable is **future credit utilization**.

Because the dataset does not contain real credit limits, a proxy limit will be constructed.

Credit limit proxy:

limit_i = P95(monthly_spend_i) × cluster_multiplier

Where:

- P95(monthly_spend_i) = customer's historical 95th percentile monthly spend
- cluster_multiplier depends on the behavioral cluster of the customer

Utilization definition:

utilization_t = monthly_spend_t / credit_limit_proxy_i

Prediction target:

y_util_3m_avg = mean(util_{t+1}, util_{t+2}, util_{t+3})

This represents the **average credit utilization in the next three months**.

---

# 4. Customer-Month Panel

The modeling dataset will be structured as:

customer_month_panel

Each row represents:

customer_id × month

The panel includes:

- monthly behavioral metrics
- clustering information
- credit utilization
- lag features
- rolling statistics
- prediction targets

See `customer_month_schema.md` for full schema.

---

# 5. Modeling Framework

Three model families will be compared:

### 1. Naive baseline

Use recent utilization values as predictions.

Examples:

util_hat = util_{t-1}  
or rolling mean of past months.

Purpose:

Provide baseline performance.

---

### 2. Prophet model

Used as an interpretable time-series baseline.

Prophet will be applied to:

- aggregated utilization
- customer segments

Captures:

- trend
- seasonality

---

### 3. XGBoost model

Main predictive model.

Features:

- lag features
- rolling statistics
- behavioral features
- cluster indicators

XGBoost converts time-series forecasting into a supervised learning problem.

---

# 6. Evaluation Strategy

Random splits will NOT be used.

Instead, time-based validation is applied.

Example:

Train: 2019  
Validation: 2020 H1  
Test: 2020 H2

Evaluation metrics:

- RMSE
- MAE
- R²

Business metrics:

- utilization prediction error
- high-utilization customer error
- proxy "dollar-at-risk"

---

# 7. Feature Interpretation

Model interpretability will be performed using SHAP.

Goals:

Identify key behavioral drivers of future credit utilization.

Examples:

- recent spending intensity
- spending volatility
- transaction frequency
- category concentration
- night/weekend transaction patterns

---

# 8. Project Outputs

Minimum deliverables:

1. Customer-month behavioral panel dataset

2. Forecasting models
   - naive
   - Prophet
   - XGBoost

3. Time-based backtesting results

4. SHAP feature importance analysis

5. Forecasts of next 3-month utilization

---

# 9. Future Extensions

Possible future improvements:

- LSTM / Transformer models
- dynamic credit limit modeling
- risk segmentation
- Spark pipeline implementation
- feature store integration